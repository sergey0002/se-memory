//! Hybrid semantic retrieval layer (task 24, spec §14).
//!
//! Pure normalization + reciprocal-rank fusion (RRF) are always compiled and
//! have no extra dependencies. Message embeddings are an optional layer:
//! with the `semantic` cargo feature (which pulls `vectorizer`) a
//! [`SemanticRetriever`] can be backed by [`crate::vectorizer::Vectorizer`];
//! without it (or when the provider/index fails) the same API degrades to
//! FTS-only results with an explicit `mode = "fts_fallback"` marker.
//!
//! Pipeline: `normalize` (lowercase, ё→е, optional stop words) →
//! lexical FTS/BM25 candidates via [`crate::repo::SearchProvider`] + vector
//! kNN candidates via [`SemanticRetriever`] → RRF fusion `1/(k + rank)` with
//! dedup by `event_id` → compact ranked hits. Cross-encoder reranking is a
//! documented stretch item and is not implemented in v1.

use std::collections::HashMap;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::db::{DbPool, Dialect};
use crate::repo::{RepoError, SearchFilters, SearchProvider};

/// Default RRF constant (standard `1/(60 + rank)`).
pub const DEFAULT_RRF_K: f64 = 60.0;
/// Default and maximum number of `semantic_search` hits.
pub const DEFAULT_SEMANTIC_K: usize = 10;
pub const MAX_SEMANTIC_K: usize = 20;
/// Maximum characters in a semantic-search snippet.
pub const MAX_SEMANTIC_SNIPPET_CHARS: usize = 240;

const RUSSIAN_STOP_WORDS: &[&str] = &[
    "а",
    "без",
    "более",
    "больше",
    "будет",
    "будто",
    "бы",
    "был",
    "была",
    "были",
    "было",
    "быть",
    "в",
    "вам",
    "вас",
    "ведь",
    "весь",
    "вдруг",
    "вместо",
    "вне",
    "во",
    "вот",
    "впрочем",
    "все",
    "всего",
    "всех",
    "всю",
    "вы",
    "где",
    "да",
    "даже",
    "два",
    "для",
    "до",
    "другой",
    "его",
    "ее",
    "ей",
    "ему",
    "если",
    "есть",
    "еще",
    "ж",
    "же",
    "за",
    "зачем",
    "здесь",
    "и",
    "из",
    "или",
    "им",
    "иногда",
    "их",
    "к",
    "как",
    "какая",
    "какой",
    "когда",
    "конечно",
    "кто",
    "куда",
    "ли",
    "лучше",
    "между",
    "меня",
    "мне",
    "много",
    "может",
    "можно",
    "мой",
    "моя",
    "мы",
    "на",
    "над",
    "надо",
    "наконец",
    "нас",
    "не",
    "него",
    "нее",
    "ней",
    "нельзя",
    "нет",
    "ни",
    "нибудь",
    "ним",
    "них",
    "ничего",
    "но",
    "ну",
    "о",
    "об",
    "один",
    "он",
    "она",
    "они",
    "опять",
    "от",
    "перед",
    "по",
    "под",
    "после",
    "потом",
    "потому",
    "про",
    "раз",
    "разве",
    "с",
    "сам",
    "свою",
    "себе",
    "себя",
    "сейчас",
    "со",
    "совсем",
    "так",
    "такой",
    "там",
    "тебя",
    "тем",
    "теперь",
    "то",
    "тогда",
    "того",
    "тоже",
    "только",
    "том",
    "тот",
    "три",
    "тут",
    "ты",
    "у",
    "уж",
    "уже",
    "хорошо",
    "хоть",
    "чего",
    "чем",
    "через",
    "что",
    "чтоб",
    "чтобы",
    "чуть",
    "эта",
    "эти",
    "этого",
    "этой",
    "этом",
    "этот",
    "эту",
    "я",
];

const ENGLISH_STOP_WORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "from", "her", "his", "i", "in",
    "is", "it", "me", "my", "not", "of", "on", "or", "our", "she", "that", "the", "their", "them",
    "they", "this", "to", "was", "we", "were", "with", "you", "your",
];

#[derive(Debug, thiserror::Error)]
pub enum SemanticError {
    #[error("invalid semantic search parameters: {0}")]
    InvalidParams(String),
    #[error("semantic search database error: {0}")]
    Repo(#[from] RepoError),
    #[error("semantic search database error: {0}")]
    Sqlx(#[from] sqlx::Error),
}

impl SemanticError {
    fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidParams(message.into())
    }
}

/// Normalize text: lowercase (Unicode-aware), `ё → е`, collapse whitespace.
pub fn normalize_text(text: &str) -> String {
    let folded: String = text.chars().flat_map(char::to_lowercase).collect();
    let folded = folded.replace('ё', "е");
    folded.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Split normalized text into word tokens; punctuation is a separator, `_` is
/// kept inside identifiers (matching the repository token convention).
pub fn tokenize_normalized(text: &str) -> Vec<String> {
    let normalized = normalize_text(text);
    let mut tokens = Vec::new();
    let mut current = String::new();
    for character in normalized.chars() {
        if character.is_alphanumeric() || character == '_' {
            current.push(character);
        } else if !current.is_empty() {
            tokens.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

/// True when `token` is in the optional Russian/English stop-word list. The
/// token is expected to be already normalized (lowercase, `ё → е`).
pub fn is_stop_word(token: &str) -> bool {
    RUSSIAN_STOP_WORDS.contains(&token) || ENGLISH_STOP_WORDS.contains(&token)
}

/// Normalize a query for retrieval: lowercase, `ё → е`, drop stop words.
/// If every token is a stop word, the unfiltered normalized tokens are kept so
/// a valid query never becomes empty.
pub fn normalize_query(text: &str) -> Vec<String> {
    let tokens = tokenize_normalized(text);
    let filtered: Vec<String> = tokens
        .iter()
        .filter(|token| !is_stop_word(token))
        .cloned()
        .collect();
    if filtered.is_empty() {
        tokens
    } else {
        filtered
    }
}

/// Space-joined normalized query string used for FTS/embeddings.
pub fn normalize_query_text(text: &str) -> String {
    normalize_query(text).join(" ")
}

/// Optional vector filter passed to a [`SemanticRetriever`]. `chat_id` is a
/// single-chat pushdown; `chat_ids` is a bounded scope allow-list (project /
/// subtree) applied before result truncation so foreign vectors cannot crowd
/// out in-scope candidates. `project_id` is only a store-level hint when no
/// chat list is available (messages.project_id can be NULL for multi-project
/// chats; SQL scope filtering remains authoritative).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SemanticVectorFilter {
    pub chat_id: Option<String>,
    pub chat_ids: Option<Vec<String>>,
    pub project_id: Option<String>,
}

/// One vector kNN candidate (ordered best first by the retriever).
#[derive(Debug, Clone, PartialEq)]
pub struct SemanticVectorHit {
    pub event_id: String,
    pub score: f64,
}

/// Optional semantic vector retriever. The FTS-only semantic layer compiles
/// without the vectorizer feature; a retriever backed by
/// [`crate::vectorizer::Vectorizer`] is implemented under `feature = "semantic"`.
#[async_trait]
pub trait SemanticRetriever: Send + Sync {
    fn model(&self) -> &str;
    async fn retrieve(
        &self,
        normalized_query: &str,
        k: usize,
        filter: SemanticVectorFilter,
    ) -> Result<Vec<SemanticVectorHit>, String>;

    /// True when the active vector index has no rows at all (e.g. indexing has
    /// not run yet). Callers use this to mark `fts_fallback` with
    /// `empty_index` instead of claiming a zero-contribution hybrid result.
    async fn index_is_empty(&self) -> bool {
        false
    }
}

#[cfg(feature = "semantic")]
#[async_trait]
impl SemanticRetriever for crate::vectorizer::Vectorizer {
    fn model(&self) -> &str {
        crate::vectorizer::Vectorizer::model(self)
    }

    async fn index_is_empty(&self) -> bool {
        self.store()
            .count()
            .await
            .map(|count| count == 0)
            .unwrap_or(false)
    }

    async fn retrieve(
        &self,
        normalized_query: &str,
        k: usize,
        filter: SemanticVectorFilter,
    ) -> Result<Vec<SemanticVectorHit>, String> {
        if filter.chat_ids.as_ref().is_some_and(|ids| ids.is_empty()) {
            return Ok(Vec::new());
        }
        let embedding = self
            .embed_query(normalized_query)
            .await
            .map_err(|error| error.to_string())?;
        let mut vector_filter =
            crate::vectorizer::VectorFilter::new().with_embedding_model(self.model());
        vector_filter.entity_type = Some("message".to_string());
        let single_chat = filter.chat_id.clone().or_else(|| {
            filter
                .chat_ids
                .as_ref()
                .filter(|ids| ids.len() == 1)
                .map(|ids| ids[0].clone())
        });
        if let Some(chat_id) = single_chat {
            vector_filter = vector_filter.with_chat_id(chat_id);
        } else if filter.chat_ids.is_none()
            && let Some(project_id) = &filter.project_id
        {
            vector_filter = vector_filter.with_project_id(project_id.clone());
        }
        let has_chat_scope = filter.chat_id.is_some() || filter.chat_ids.is_some();
        let allowed = |hit: &crate::vectorizer::VectorHit| -> bool {
            let meta_chat = hit.meta.get("chat_id").and_then(Value::as_str);
            if let Some(chat_id) = &filter.chat_id {
                return meta_chat == Some(chat_id.as_str());
            }
            if let Some(chat_ids) = &filter.chat_ids {
                let Some(meta_chat) = meta_chat else {
                    return false;
                };
                return chat_ids.iter().any(|id| id == meta_chat);
            }
            true
        };
        let k = k.max(1);
        let total = self.store().count().await.ok().map(|count| count as usize);
        let mut window = k;
        let mut matched: Vec<crate::vectorizer::VectorHit>;
        loop {
            let mut hits = self
                .search(&embedding, window, vector_filter.clone())
                .await
                .map_err(|error| error.to_string())?;
            if has_chat_scope {
                hits.retain(&allowed);
            }
            // Deterministic tie-break for equal cosine scores.
            hits.sort_by(|left, right| {
                right
                    .score
                    .partial_cmp(&left.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| left.id.cmp(&right.id))
            });
            if hits.len() >= k {
                matched = hits;
                break;
            }
            matched = hits;
            let Some(total) = total else {
                break;
            };
            if total == 0 || window >= total {
                break;
            }
            let next = window.saturating_mul(4).max(window + 1);
            if next == window {
                break;
            }
            window = next.min(total);
        }
        matched.truncate(k);
        Ok(matched
            .into_iter()
            .map(|hit| SemanticVectorHit {
                event_id: hit.id,
                score: hit.score,
            })
            .collect())
    }
}

/// Request for [`semantic_search`]. `use_vectors = None` means "use vectors
/// when a retriever is available"; `Some(false)` forces FTS-only.
#[derive(Debug, Clone, Default)]
pub struct SemanticSearchRequest {
    pub query: String,
    pub project_id: Option<String>,
    pub chat_id: Option<String>,
    pub k: Option<usize>,
    pub use_vectors: Option<bool>,
    pub rrf_k: Option<f64>,
}

/// One fused result after RRF over lexical and vector ranks.
#[derive(Debug, Clone, PartialEq)]
pub struct FusedHit {
    pub event_id: String,
    pub fts_rank: Option<usize>,
    pub vector_rank: Option<usize>,
    pub vector_score: Option<f64>,
    pub score: f64,
    pub source: &'static str,
}

/// Reciprocal-rank fusion `score = Σ 1/(k + rank)` (1-based ranks). Duplicate
/// ids inside a list are collapsed to their first (best) rank. Output is sorted
/// deterministically: score desc, best rank asc, then `event_id`.
pub fn rrf_fuse(
    fts_ids: &[String],
    vector_hits: &[SemanticVectorHit],
    rrf_k: f64,
) -> Vec<FusedHit> {
    let rrf_k = if rrf_k.is_finite() && rrf_k > 0.0 {
        rrf_k
    } else {
        DEFAULT_RRF_K
    };
    let mut fts_ranks: HashMap<&str, usize> = HashMap::new();
    for (index, id) in fts_ids.iter().enumerate() {
        fts_ranks.entry(id.as_str()).or_insert(index + 1);
    }
    let mut vector_ranks: HashMap<&str, (usize, f64)> = HashMap::new();
    let mut vector_len = 0usize;
    for hit in vector_hits {
        if vector_ranks.contains_key(hit.event_id.as_str()) {
            continue;
        }
        vector_len += 1;
        vector_ranks.insert(hit.event_id.as_str(), (vector_len, hit.score));
    }
    let mut ids: Vec<&str> = Vec::with_capacity(fts_ranks.len() + vector_ranks.len());
    let mut seen = std::collections::HashSet::new();
    for id in fts_ids {
        if seen.insert(id.as_str()) {
            ids.push(id.as_str());
        }
    }
    for hit in vector_hits {
        if seen.insert(hit.event_id.as_str()) {
            ids.push(hit.event_id.as_str());
        }
    }
    let mut fused: Vec<FusedHit> = ids
        .into_iter()
        .map(|id| {
            let fts_rank = fts_ranks.get(id).copied();
            let vector = vector_ranks.get(id).copied();
            let mut score = 0.0;
            if let Some(rank) = fts_rank {
                score += 1.0 / (rrf_k + rank as f64);
            }
            if let Some((rank, _)) = vector {
                score += 1.0 / (rrf_k + rank as f64);
            }
            let source = match (fts_rank.is_some(), vector.is_some()) {
                (true, true) => "both",
                (true, false) => "fts",
                (false, true) => "vector",
                (false, false) => "fts",
            };
            FusedHit {
                event_id: id.to_string(),
                fts_rank,
                vector_rank: vector.map(|(rank, _)| rank),
                vector_score: vector.map(|(_, score)| score),
                score,
                source,
            }
        })
        .collect();
    fused.sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| {
                let left_rank = left
                    .fts_rank
                    .into_iter()
                    .chain(left.vector_rank)
                    .min()
                    .unwrap_or(usize::MAX);
                let right_rank = right
                    .fts_rank
                    .into_iter()
                    .chain(right.vector_rank)
                    .min()
                    .unwrap_or(usize::MAX);
                left_rank.cmp(&right_rank)
            })
            .then_with(|| left.event_id.cmp(&right.event_id))
    });
    fused
}

fn sort_matches(dialect: Dialect, matches: &mut [crate::repo::SearchMatch]) {
    match dialect {
        Dialect::Sqlite => matches.sort_by(|a, b| {
            a.score
                .partial_cmp(&b.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        }),
        _ => matches.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        }),
    }
}

async fn fts_candidates(
    pool: &DbPool,
    query: &str,
    project_id: Option<&str>,
    chat_id: Option<&str>,
    limit: usize,
) -> Result<(Vec<String>, bool), SemanticError> {
    if query.trim().is_empty() {
        return Ok((Vec::new(), false));
    }
    let outcome = pool
        .search_scored(
            query,
            &SearchFilters {
                chat_id: chat_id.map(str::to_string),
                project_id: project_id.map(str::to_string),
                from_ts: None,
                to_ts: None,
                limit: Some(limit as i64),
            },
        )
        .await?;
    let fallback = outcome.fallback;
    let mut matches = outcome.matches;
    sort_matches(pool.dialect(), &mut matches);
    let mut seen = std::collections::HashSet::new();
    let mut ids = Vec::new();
    for item in matches {
        if seen.insert(item.event_id.clone()) {
            ids.push(item.event_id);
            if ids.len() >= limit {
                break;
            }
        }
    }
    Ok((ids, fallback))
}

/// Generate bounded `е↔ё` query variants (cartesian over normalized tokens,
/// capped at 32). Used only as an FTS fallback when the primary normalized and
/// original queries returned no results, so stored `normalized_body` with the
/// other yo/e spelling (e.g. stored `ёлка`, query `елка`) is still found.
fn yo_query_variants(text: &str) -> Vec<String> {
    let tokens = normalize_query(text);
    if tokens.is_empty() {
        return Vec::new();
    }
    let mut variants = vec![String::new()];
    for token in &tokens {
        let mut token_variants = vec![token.clone()];
        if token.contains('е') {
            let alternate = token.replace('е', "ё");
            if !token_variants.contains(&alternate) {
                token_variants.push(alternate);
            }
        }
        if token.contains('ё') {
            let alternate = token.replace('ё', "е");
            if !token_variants.contains(&alternate) {
                token_variants.push(alternate);
            }
        }
        let mut next: Vec<String> = Vec::new();
        'outer: for prefix in &variants {
            for alternate in &token_variants {
                let candidate = if prefix.is_empty() {
                    alternate.clone()
                } else {
                    format!("{prefix} {alternate}")
                };
                if !next.contains(&candidate) {
                    next.push(candidate);
                }
                if next.len() >= 32 {
                    break 'outer;
                }
            }
        }
        variants = next;
    }
    variants
}

async fn project_chat_ids(pool: &DbPool, project_id: &str) -> Result<Vec<String>, SemanticError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT chat_id FROM project_chats WHERE project_id = {} ORDER BY chat_id",
        dialect.placeholder(1)
    );
    type Row = (String,);
    let rows: Vec<Row> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_as(&sql)
                .bind(project_id)
                .fetch_all(sqlite)
                .await?
        }
        DbPool::Postgres(pg) => sqlx::query_as(&sql).bind(project_id).fetch_all(pg).await?,
        DbPool::MySql(mysql) => {
            sqlx::query_as(&sql)
                .bind(project_id)
                .fetch_all(mysql)
                .await?
        }
    };
    Ok(rows.into_iter().map(|row| row.0).collect())
}

#[derive(Debug, Clone)]
struct SemanticRow {
    event_id: String,
    chat_id: String,
    project_id: Option<String>,
    ts: i64,
    body: String,
}

async fn load_semantic_rows(
    pool: &DbPool,
    ids: &[String],
    project_id: Option<&str>,
    chat_id: Option<&str>,
) -> Result<HashMap<String, SemanticRow>, SemanticError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let dialect = pool.dialect();
    let mut index = 0usize;
    let mut next_ph = || {
        index += 1;
        dialect.placeholder(index)
    };
    let id_phs = ids.iter().map(|_| next_ph()).collect::<Vec<_>>().join(", ");
    let chat_null = next_ph();
    let chat_eq = next_ph();
    let project_null = next_ph();
    let project_eq = next_ph();
    let sql = format!(
        "SELECT m.event_id, m.chat_id, m.project_id, m.origin_server_ts, COALESCE(NULLIF(m.normalized_body, ''), m.text_body, '') \
         FROM messages m WHERE m.event_id IN ({id_phs}) AND NOT m.is_deleted \
         AND ({chat_null} IS NULL OR m.chat_id = {chat_eq}) \
         AND ({project_null} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = {project_eq}))"
    );
    type Row = (String, String, Option<String>, i64, String);
    let rows: Vec<Row> = match pool {
        DbPool::Sqlite(sqlite) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for id in ids {
                query = query.bind(id);
            }
            query
                .bind(chat_id)
                .bind(chat_id)
                .bind(project_id)
                .bind(project_id)
                .fetch_all(sqlite)
                .await?
        }
        DbPool::Postgres(pg) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for id in ids {
                query = query.bind(id);
            }
            query
                .bind(chat_id)
                .bind(chat_id)
                .bind(project_id)
                .bind(project_id)
                .fetch_all(pg)
                .await?
        }
        DbPool::MySql(mysql) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for id in ids {
                query = query.bind(id);
            }
            query
                .bind(chat_id)
                .bind(chat_id)
                .bind(project_id)
                .bind(project_id)
                .fetch_all(mysql)
                .await?
        }
    };
    Ok(rows
        .into_iter()
        .map(|(event_id, chat_id, project_id, ts, body)| {
            (
                event_id.clone(),
                SemanticRow {
                    event_id,
                    chat_id,
                    project_id,
                    ts,
                    body,
                },
            )
        })
        .collect())
}

fn truncate_chars(value: &str, max: usize) -> String {
    let count = value.chars().count();
    if count <= max {
        return value.to_string();
    }
    let mut out: String = value.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn clean_line(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Hybrid/FTS semantic search implementation shared by the MCP tool and
/// tests. Never fails because vectors are disabled, unavailable or the
/// embedding provider errors: in those cases it returns FTS-only hits with
/// `mode = "fts_fallback"` and a `fallback_reason`.
pub async fn semantic_search(
    pool: &DbPool,
    req: &SemanticSearchRequest,
    retriever: Option<&dyn SemanticRetriever>,
) -> Result<Value, SemanticError> {
    let original_query = req.query.trim();
    if original_query.is_empty() {
        return Err(SemanticError::invalid("query must not be empty"));
    }
    let project_id = req
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if req.project_id.is_some() && project_id.is_none() {
        return Err(SemanticError::invalid("project_id must not be empty"));
    }
    let chat_id = req
        .chat_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if req.chat_id.is_some() && chat_id.is_none() {
        return Err(SemanticError::invalid("chat_id must not be empty"));
    }
    let k = req.k.unwrap_or(DEFAULT_SEMANTIC_K).clamp(1, MAX_SEMANTIC_K);
    let rrf_k = match req.rrf_k {
        Some(value) if value.is_finite() && value > 0.0 => value,
        Some(_) => return Err(SemanticError::invalid("rrf_k must be a finite number > 0")),
        None => DEFAULT_RRF_K,
    };
    let normalized = normalize_query_text(original_query);
    if normalized.is_empty() {
        return Err(SemanticError::invalid(
            "query must contain at least one word character",
        ));
    }
    let candidate_limit = (k * 8).clamp(50, 200);

    let vectors_requested = req.use_vectors.unwrap_or(true);
    let mut vector_hits: Vec<SemanticVectorHit> = Vec::new();
    let mut mode = "fts_fallback";
    let mut fallback_reason: Option<String> = None;
    if vectors_requested {
        match retriever {
            Some(retriever) => {
                if retriever.index_is_empty().await {
                    fallback_reason = Some("empty_index".to_string());
                } else {
                    // Prefer chat-scope pushdown; for project scope resolve
                    // the chat allow-list so foreign nearest vectors cannot
                    // crowd out in-scope candidates (messages.project_id may
                    // be NULL for multi-project chats; SQL remains authoritative).
                    let chat_ids = if chat_id.is_none() {
                        match project_id {
                            Some(project_id) => Some(project_chat_ids(pool, project_id).await?),
                            None => None,
                        }
                    } else {
                        None
                    };
                    let filter = SemanticVectorFilter {
                        chat_id: chat_id.map(str::to_string),
                        chat_ids,
                        project_id: None,
                    };
                    match retriever
                        .retrieve(&normalized, candidate_limit, filter)
                        .await
                    {
                        Ok(hits) if hits.is_empty() => {
                            fallback_reason = Some("no_vector_hits".to_string());
                        }
                        Ok(hits) => {
                            vector_hits = hits;
                            mode = "hybrid";
                        }
                        Err(error) => {
                            fallback_reason = Some(format!(
                                "provider_error: {}",
                                truncate_chars(&clean_line(&error), 160)
                            ));
                        }
                    }
                }
            }
            None => {
                fallback_reason = Some("vector_unavailable".to_string());
            }
        }
    } else {
        fallback_reason = Some("vector_disabled".to_string());
    }

    let (mut fts_ids, mut fts_fallback) =
        fts_candidates(pool, &normalized, project_id, chat_id, candidate_limit).await?;
    if fts_ids.is_empty() && original_query != normalized {
        let (fallback_ids, fallback_flag) =
            fts_candidates(pool, original_query, project_id, chat_id, candidate_limit).await?;
        fts_ids = fallback_ids;
        fts_fallback |= fallback_flag;
    }
    if fts_ids.is_empty() {
        for variant in yo_query_variants(&normalized) {
            if variant == normalized || variant == original_query {
                continue;
            }
            let (variant_ids, variant_flag) =
                fts_candidates(pool, &variant, project_id, chat_id, candidate_limit).await?;
            fts_fallback |= variant_flag;
            if !variant_ids.is_empty() {
                fts_ids = variant_ids;
                break;
            }
        }
    }

    let mut all_ids: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in fts_ids
        .iter()
        .cloned()
        .chain(vector_hits.iter().map(|hit| hit.event_id.clone()))
    {
        if seen.insert(id.clone()) {
            all_ids.push(id);
        }
    }
    let rows = load_semantic_rows(pool, &all_ids, project_id, chat_id).await?;
    let fts_filtered: Vec<String> = fts_ids
        .into_iter()
        .filter(|id| rows.contains_key(id))
        .collect();
    let vector_filtered: Vec<SemanticVectorHit> = vector_hits
        .into_iter()
        .filter(|hit| rows.contains_key(&hit.event_id))
        .collect();
    let fused = rrf_fuse(&fts_filtered, &vector_filtered, rrf_k);

    let mut hits = Vec::new();
    for hit in fused.into_iter().take(k) {
        let Some(row) = rows.get(&hit.event_id) else {
            continue;
        };
        let raw_snippet = crate::repo::snippet(&row.body, original_query);
        let snippet = truncate_chars(
            &clean_line(if raw_snippet.trim().is_empty() {
                &row.body
            } else {
                &raw_snippet
            }),
            MAX_SEMANTIC_SNIPPET_CHARS,
        );
        hits.push(json!({
            "event_id": row.event_id,
            "chat_id": row.chat_id,
            "project_id": row.project_id,
            "ts": row.ts,
            "score": hit.score,
            "source": hit.source,
            "fts_rank": hit.fts_rank,
            "vector_rank": hit.vector_rank,
            "vector_score": hit.vector_score,
            "snippet": snippet,
        }));
    }
    let mut response = json!({
        "query": original_query,
        "normalized_query": normalized,
        "mode": mode,
        "vector_fallback": mode != "hybrid",
        "k": k,
        "rrf_k": rrf_k,
        "fts_fallback": fts_fallback,
        "hits": hits,
    });
    if let Some(reason) = fallback_reason
        && let Some(object) = response.as_object_mut()
    {
        object.insert("fallback_reason".into(), Value::String(reason));
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_handles_case_yo_stopwords_and_unicode() {
        assert_eq!(normalize_text("  ЁЛКА   В  ЛЕСУ! "), "елка в лесу!");
        assert_eq!(
            tokenize_normalized("Ёжик, ПРИВЕТ_мир! ёлка-палка"),
            vec!["ежик", "привет_мир", "елка", "палка"]
        );
        assert_eq!(
            normalize_query("Как найти ЁЛКУ в лесу?"),
            vec!["найти", "елку", "лесу"]
        );
        // All-stopword query falls back to raw normalized tokens.
        assert_eq!(normalize_query("и в на"), vec!["и", "в", "на"]);
        assert_eq!(normalize_query_text("  ...  "), "");
    }

    #[test]
    fn rrf_fuse_scores_dedups_and_orders_deterministically() {
        let fts = vec!["a".to_string(), "b".to_string(), "a".to_string()];
        let vector = vec![
            SemanticVectorHit {
                event_id: "b".into(),
                score: 0.9,
            },
            SemanticVectorHit {
                event_id: "c".into(),
                score: 0.8,
            },
            SemanticVectorHit {
                event_id: "b".into(),
                score: 0.7,
            },
        ];
        let fused = rrf_fuse(&fts, &vector, 60.0);
        assert_eq!(fused.len(), 3);
        // b participates in both lists (rank 2 + rank 1) and ranks first.
        assert_eq!(fused[0].event_id, "b");
        assert_eq!(fused[0].source, "both");
        assert_eq!(fused[0].fts_rank, Some(2));
        assert_eq!(fused[0].vector_rank, Some(1));
        assert!((fused[0].score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
        assert_eq!(fused[1].event_id, "a");
        assert_eq!(fused[1].fts_rank, Some(1));
        assert_eq!(fused[1].source, "fts");
        assert_eq!(fused[2].event_id, "c");
        assert_eq!(fused[2].source, "vector");
        // Real tie at equal score AND best rank: both events are rank 1/2 in
        // opposite lists, so score and min-rank are equal and the final
        // tie-break is event_id ascending regardless of input order.
        let tied_a = rrf_fuse(
            &["z".to_string(), "a".to_string()],
            &[
                SemanticVectorHit {
                    event_id: "a".into(),
                    score: 1.0,
                },
                SemanticVectorHit {
                    event_id: "z".into(),
                    score: 1.0,
                },
            ],
            DEFAULT_RRF_K,
        );
        let tied_b = rrf_fuse(
            &["a".to_string(), "z".to_string()],
            &[
                SemanticVectorHit {
                    event_id: "z".into(),
                    score: 1.0,
                },
                SemanticVectorHit {
                    event_id: "a".into(),
                    score: 1.0,
                },
            ],
            DEFAULT_RRF_K,
        );
        assert_eq!(tied_a[0].score, tied_a[1].score);
        assert_eq!(tied_b[0].score, tied_b[1].score);
        assert_eq!(tied_a[0].event_id, "a");
        assert_eq!(tied_a[1].event_id, "z");
        assert_eq!(tied_b[0].event_id, "a");
        assert_eq!(tied_b[1].event_id, "z");
        // Invalid rrf_k falls back to the default.
        let fallback = rrf_fuse(&["a".to_string()], &[], 0.0);
        assert!((fallback[0].score - 1.0 / 61.0).abs() < 1e-12);
    }
}
