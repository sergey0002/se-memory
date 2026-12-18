//! Session memory MCP tools / retrieval engine (task 20).
//!
//! Deterministic brief builder, pinned notes, checkpoints, status, budgeted
//! session recall/timeline/expand, project brief/recall, hierarchical summary
//! nodes and deterministic background rebuilds. All functions are
//! server-scope driven: callers pass a [`SessionScope`] resolved from a binding
//! token (task 18); `session_id` tool arguments are never consulted. SQL is
//! portable over SQLite/PostgreSQL/MySQL via [`DbPool`] and dialect
//! placeholders.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::SessionToolsConfig;
use crate::db::{DbError, DbPool, Dialect};
use crate::repo::{self, RepoError, SearchFilters, SearchProvider};
use crate::semantic::{self, SemanticRetriever, SemanticVectorFilter};
use crate::sessions::{AgentSession, SessionError, SessionRegistry, SessionScope};
use crate::tokens::{HeuristicTokenEstimator, TokenEstimator};

pub const TOOL_NAMES: &[&str] = &[
    "session_whoami",
    "session_brief",
    "session_recall",
    "session_timeline",
    "session_expand",
    "session_note",
    "session_checkpoint",
    "session_resume",
    "session_status",
    "project_recall",
    "project_brief",
];

pub const MIN_BUDGET_TOKENS: u32 = 32;

#[derive(Debug, thiserror::Error)]
pub enum SessionMcpError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Repo(#[from] RepoError),
    #[error("invalid parameters: {0}")]
    InvalidParams(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
}

impl SessionMcpError {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidParams(message.into())
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::NotFound(message.into())
    }
}

macro_rules! fetch_all_tup {
    ($pool:expr, $sql:expr, $ty:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
        }
    }};
}

macro_rules! fetch_optional_tup {
    ($pool:expr, $sql:expr, $ty:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
        }
    }};
}

macro_rules! execute_tup {
    ($pool:expr, $sql:expr, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
            DbPool::Postgres(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
            DbPool::MySql(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
        }
    }};
}

macro_rules! fetch_scalar_tup {
    ($pool:expr, $sql:expr, $ty:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
        }
    }};
}

static BRIEF_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

fn ph(dialect: Dialect, index: usize) -> String {
    dialect.placeholder(index)
}

fn phs(dialect: Dialect, count: usize) -> String {
    (1..=count)
        .map(|index| dialect.placeholder(index))
        .collect::<Vec<_>>()
        .join(", ")
}

fn now_iso() -> String {
    Utc::now().to_rfc3339()
}

fn parse_iso(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .ok()
}

fn is_newer(candidate: &str, baseline: &str) -> bool {
    match (parse_iso(candidate), parse_iso(baseline)) {
        (Some(a), Some(b)) => a > b,
        _ => candidate > baseline,
    }
}

fn truncate_chars(value: &str, max: usize) -> String {
    let count = value.chars().count();
    if count <= max {
        return value.to_string();
    }
    let mut out: String = value.chars().take(max).collect();
    out.push('…');
    out
}

fn clean_line(value: &str) -> String {
    let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.trim().to_string()
}

fn parse_json_array(value: Option<&str>) -> Vec<String> {
    let Some(raw) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Vec::new();
    };
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Array(items)) => items
            .into_iter()
            .filter_map(|item| match item {
                Value::String(text) => Some(text),
                other if !other.is_null() => Some(other.to_string()),
                _ => None,
            })
            .filter(|text| !text.trim().is_empty())
            .collect(),
        Ok(Value::String(text)) => vec![text],
        _ => vec![raw.to_string()],
    }
}

fn push_unique(target: &mut Vec<String>, value: String) {
    let trimmed = value.trim();
    if !trimmed.is_empty() && !target.iter().any(|existing| existing == trimmed) {
        target.push(trimmed.to_string());
    }
}

#[derive(Debug, Clone)]
pub struct MessageRow {
    pub event_id: String,
    pub chat_id: String,
    pub sender_id: Option<String>,
    pub ts: i64,
    pub text_body: Option<String>,
    pub body: String,
    pub metadata: Option<String>,
    pub salience: Option<f64>,
    pub token_count: Option<i64>,
    pub is_deleted: bool,
    pub role: String,
    pub kind: String,
    pub duplicate_of: Option<String>,
    pub noise_class: Option<String>,
}

fn metadata_fields(
    metadata: Option<&str>,
    sender: Option<&str>,
) -> (String, String, Option<String>, Option<String>) {
    let mut role = sender.map(str::to_string);
    let mut kind = None;
    let mut duplicate_of = None;
    let mut noise_class = None;
    if let Some(raw) = metadata
        && let Ok(Value::Object(object)) = serde_json::from_str::<Value>(raw)
    {
        if let Some(value) = object.get("role").and_then(Value::as_str) {
            role = Some(value.to_string());
        }
        if let Some(value) = object.get("kind").and_then(Value::as_str) {
            kind = Some(value.to_string());
        }
        if let Some(value) = object.get("duplicate_of").and_then(Value::as_str) {
            duplicate_of = Some(value.to_string());
        }
        if let Some(value) = object.get("noise_class").and_then(Value::as_str) {
            noise_class = Some(value.to_string());
        }
        if kind.is_none()
            && let Some(value) = object
                .get("content")
                .and_then(|value| value.pointer("/transcript/kind"))
                .and_then(Value::as_str)
        {
            kind = Some(value.to_string());
        }
        if role.is_none()
            && let Some(value) = object
                .get("content")
                .and_then(|value| value.pointer("/transcript/role"))
                .and_then(Value::as_str)
        {
            role = Some(value.to_string());
        }
    }
    (
        role.unwrap_or_else(|| "unknown".to_string()),
        kind.unwrap_or_else(|| "message".to_string()),
        duplicate_of,
        noise_class,
    )
}

impl MessageRow {
    #[allow(clippy::too_many_arguments)]
    fn from_parts(
        event_id: String,
        chat_id: String,
        sender_id: Option<String>,
        ts: i64,
        text_body: Option<String>,
        normalized_body: Option<String>,
        metadata: Option<String>,
        salience: Option<f64>,
        token_count: Option<i64>,
        is_deleted: bool,
    ) -> Self {
        let body = normalized_body
            .filter(|value| !value.is_empty())
            .or_else(|| text_body.clone())
            .unwrap_or_default();
        let (role, kind, duplicate_of, noise_class) =
            metadata_fields(metadata.as_deref(), sender_id.as_deref());
        Self {
            event_id,
            chat_id,
            sender_id,
            ts,
            text_body,
            body,
            metadata,
            salience,
            token_count,
            is_deleted,
            role,
            kind,
            duplicate_of,
            noise_class,
        }
    }

    fn snippet(&self, query: Option<&str>, max_chars: usize) -> String {
        let raw = if let Some(query) = query.map(str::trim).filter(|q| !q.is_empty()) {
            repo::snippet(&self.body, query)
        } else {
            clean_line(&self.body)
        };
        let raw = if query.is_some() {
            clean_line(&raw)
        } else {
            raw
        };
        truncate_chars(&raw, max_chars)
    }
}

const MSG_COLUMNS: &str = "event_id, chat_id, sender_id, origin_server_ts, text_body, normalized_body, metadata, salience, token_count, is_deleted";
type MsgTuple = (
    String,
    String,
    Option<String>,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<f64>,
    Option<i64>,
    bool,
);

fn msg_from_tuple(row: MsgTuple) -> MessageRow {
    MessageRow::from_parts(
        row.0, row.1, row.2, row.3, row.4, row.5, row.6, row.7, row.8, row.9,
    )
}

async fn fetch_message_by_id(
    pool: &DbPool,
    event_id: &str,
) -> Result<Option<MessageRow>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT {MSG_COLUMNS} FROM messages WHERE event_id = {} AND NOT is_deleted",
        ph(dialect, 1)
    );
    let row: Option<MsgTuple> = fetch_optional_tup!(pool, &sql, MsgTuple, [event_id]);
    Ok(row.map(msg_from_tuple))
}

async fn fetch_messages_by_ids(
    pool: &DbPool,
    ids: &[String],
) -> Result<Vec<MessageRow>, SessionMcpError> {
    let dialect = pool.dialect();
    let mut out = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(200) {
        let sql = format!(
            "SELECT {MSG_COLUMNS} FROM messages WHERE event_id IN ({}) AND NOT is_deleted",
            phs(dialect, chunk.len())
        );
        let rows: Vec<MsgTuple> = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut query = sqlx::query_as::<_, MsgTuple>(&sql);
                for id in chunk {
                    query = query.bind(id);
                }
                query.fetch_all(sqlite).await?
            }
            DbPool::Postgres(pg) => {
                let mut query = sqlx::query_as::<_, MsgTuple>(&sql);
                for id in chunk {
                    query = query.bind(id);
                }
                query.fetch_all(pg).await?
            }
            DbPool::MySql(my) => {
                let mut query = sqlx::query_as::<_, MsgTuple>(&sql);
                for id in chunk {
                    query = query.bind(id);
                }
                query.fetch_all(my).await?
            }
        };
        out.extend(rows.into_iter().map(msg_from_tuple));
    }
    Ok(out)
}

async fn load_session(pool: &DbPool, session_id: &str) -> Result<AgentSession, SessionMcpError> {
    SessionRegistry::new(pool)
        .get_session(session_id)
        .await?
        .ok_or_else(|| SessionMcpError::not_found(format!("session not found: {session_id}")))
}

fn estimate_json_tokens(value: &Value) -> usize {
    let estimator = HeuristicTokenEstimator::new();
    estimator.estimate(&serde_json::to_string(value).unwrap_or_default())
}

/// Fit a text field into a JSON response under a strict token budget.
/// Returns `(text, used_tokens, truncated)` where `used_tokens` is the actual
/// heuristic estimate of the final serialized response and is guaranteed
/// `<= budget`. If even the minimal empty-text envelope cannot fit, returns an
/// explicit invalid-params error instead of an over-budget response.
fn text_response_fit<F>(
    mut make: F,
    budget: u32,
    initial: &str,
) -> Result<(String, u64, bool), SessionMcpError>
where
    F: FnMut(&str, u64, bool) -> Value,
{
    let budget_usize = budget as usize;
    let minimal = make("", budget as u64, true);
    let min_est = estimate_json_tokens(&minimal);
    if min_est > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the response envelope (minimum {min_est})"
        )));
    }
    let converge = |text: &str,
                    truncated: bool,
                    make: &mut F|
     -> Result<Option<(String, u64, bool)>, SessionMcpError> {
        let mut used = 0u64;
        for _ in 0..8 {
            let value = make(text, used, truncated);
            let est = estimate_json_tokens(&value) as u64;
            if est > budget as u64 {
                return Ok(None);
            }
            if est == used {
                return Ok(Some((text.to_string(), used, truncated)));
            }
            used = est;
        }
        let value = make(text, used, truncated);
        let est = estimate_json_tokens(&value) as u64;
        if est > budget as u64 {
            return Ok(None);
        }
        Ok(Some((text.to_string(), used, truncated)))
    };
    if let Some(result) = converge(initial, false, &mut make)? {
        return Ok(result);
    }
    // Truncate text with an explicit marker; try prefixes by char boundaries.
    let chars: Vec<char> = initial.chars().collect();
    let mut low = 0usize;
    let mut high = chars.len();
    let mut best: Option<(String, u64, bool)> = None;
    while low <= high {
        let mid = (low + high) / 2;
        let candidate = if mid == 0 {
            String::new()
        } else if mid == chars.len() {
            chars.iter().take(mid).collect()
        } else {
            format!("{}…", chars.iter().take(mid).collect::<String>())
        };
        if let Some(result) = converge(&candidate, true, &mut make)? {
            best = Some(result);
            if mid == chars.len() {
                break;
            }
            low = mid + 1;
        } else {
            if mid == 0 {
                break;
            }
            high = mid - 1;
        }
    }
    if let Some(result) = best {
        return Ok(result);
    }
    Err(SessionMcpError::invalid(format!(
        "budget_tokens {budget} is too small for the response envelope"
    )))
}

// ---------------------------------------------------------------------------
// Brief
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct BriefRebuild {
    pub session_id: String,
    pub version: i64,
    pub brief_md: String,
    pub updated_at: String,
}

struct BriefNote {
    note_id: String,
    kind: String,
    body: String,
    pinned: bool,
}

async fn active_notes(pool: &DbPool, session_id: &str) -> Result<Vec<BriefNote>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT note_id, kind, body, pinned, supersedes FROM session_notes WHERE session_id = {} ORDER BY pinned DESC, created_at DESC, note_id DESC",
        ph(dialect, 1)
    );
    type Row = (String, String, String, bool, Option<String>);
    let rows: Vec<Row> = fetch_all_tup!(pool, &sql, Row, [session_id]);
    let mut superseded: HashSet<String> = HashSet::new();
    for row in &rows {
        if let Some(old) = row.4.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            superseded.insert(old.to_string());
        }
    }
    Ok(rows
        .into_iter()
        .filter(|row| !superseded.contains(&row.0))
        .map(|(note_id, kind, body, pinned, _)| BriefNote {
            note_id,
            kind,
            body,
            pinned,
        })
        .collect())
}

async fn all_note_bodies(
    pool: &DbPool,
    session_id: &str,
) -> Result<HashSet<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT body FROM session_notes WHERE session_id = {}",
        ph(dialect, 1)
    );
    let rows: Vec<(String,)> = fetch_all_tup!(pool, &sql, (String,), [session_id]);
    Ok(rows
        .into_iter()
        .map(|(body,)| clean_line(&body))
        .filter(|body| !body.is_empty())
        .collect())
}

fn note_line(note: &BriefNote) -> String {
    let mut body = clean_line(&note.body);
    if body.is_empty() {
        body = "(empty)".to_string();
    }
    let pin = if note.pinned { " pinned" } else { "" };
    format!("- {body} [note:{} kind={}{pin}]", note.note_id, note.kind)
}

async fn active_notes_for_sessions(
    pool: &DbPool,
    session_ids: &[String],
) -> Result<Vec<(String, BriefNote)>, SessionMcpError> {
    if session_ids.is_empty() {
        return Ok(Vec::new());
    }
    let dialect = pool.dialect();
    let placeholders = phs(dialect, session_ids.len());
    let sql = format!(
        "SELECT session_id, note_id, kind, body, pinned, supersedes FROM session_notes WHERE session_id IN ({placeholders}) ORDER BY pinned DESC, created_at DESC, note_id DESC"
    );
    type Row = (String, String, String, String, bool, Option<String>);
    let binds = session_ids.to_vec();
    let rows: Vec<Row> = match pool {
        DbPool::Sqlite(sqlite) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for bind in &binds {
                query = query.bind(bind);
            }
            query.fetch_all(sqlite).await?
        }
        DbPool::Postgres(pg) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for bind in &binds {
                query = query.bind(bind);
            }
            query.fetch_all(pg).await?
        }
        DbPool::MySql(my) => {
            let mut query = sqlx::query_as::<_, Row>(&sql);
            for bind in &binds {
                query = query.bind(bind);
            }
            query.fetch_all(my).await?
        }
    };
    let mut superseded: HashSet<String> = HashSet::new();
    for row in &rows {
        if let Some(old) = row.5.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            superseded.insert(old.to_string());
        }
    }
    Ok(rows
        .into_iter()
        .filter(|row| !superseded.contains(&row.1))
        .map(|(session_id, note_id, kind, body, pinned, _)| {
            (
                session_id,
                BriefNote {
                    note_id,
                    kind,
                    body,
                    pinned,
                },
            )
        })
        .collect())
}

/// Build and persist a deterministic `session_state.brief_md` (not an LLM
/// summary). Every item carries provenance (`note_id`/`event_id`/`compaction_id`
/// or explicit agent state). `version` increments on every rebuild.
pub async fn rebuild_brief_with_summary(
    pool: &DbPool,
    session_id: &str,
    summary_override: Option<&str>,
    cfg: &SessionToolsConfig,
) -> Result<BriefRebuild, SessionMcpError> {
    let _guard = BRIEF_LOCK.lock().await;
    let session = load_session(pool, session_id).await?;
    let dialect = pool.dialect();

    let state_sql = format!(
        "SELECT current_task, decisions, constraints, open_questions, files_touched, version FROM session_state WHERE session_id = {}",
        ph(dialect, 1)
    );
    type StateTuple = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
    );
    let state: Option<StateTuple> = fetch_optional_tup!(pool, &state_sql, StateTuple, [session_id]);
    let (mut task, state_decisions, state_constraints, state_open, state_files, version) =
        state.unwrap_or_default();
    task = task
        .map(|value| clean_line(&value))
        .filter(|value| !value.is_empty());

    // Latest checkpoint task can provide the task if session_state has none.
    let cp_sql = format!(
        "SELECT checkpoint_id, state_json FROM session_checkpoints WHERE session_id = {} ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest_cp: Option<(String, String)> =
        fetch_optional_tup!(pool, &cp_sql, (String, String), [session_id]);
    let mut task_task = task.clone();
    let mut task_note_id: Option<String> = None;
    if task_task.is_none()
        && let Some((cp_id, raw)) = &latest_cp
        && let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(raw)
        && let Some(value) = obj.get("task").and_then(Value::as_str)
        && !value.trim().is_empty()
    {
        task_task = Some(clean_line(value));
        task_note_id = Some(format!("checkpoint:{cp_id}"));
    }

    task_task = task_task.map(|text| truncate_chars(&text, 600));
    // Latest user message is an explicit fallback candidate (never presented
    // as an agent-set task: provenance is the event id).
    if task_task.is_none() {
        let user_sql = format!(
            "SELECT event_id, COALESCE(NULLIF(normalized_body, ''), text_body) FROM messages WHERE chat_id = {} AND NOT is_deleted AND metadata LIKE {} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 20",
            ph(dialect, 1),
            ph(dialect, 2)
        );
        type UserRow = (String, Option<String>);
        let rows: Vec<UserRow> = fetch_all_tup!(
            pool,
            &user_sql,
            UserRow,
            [&session.chat_id, "%\"role\":\"user\"%"]
        );
        if let Some((event_id, body)) = rows
            .into_iter()
            .find(|(_, body)| body.as_deref().is_some_and(|text| !text.trim().is_empty()))
        {
            task_task = Some(truncate_chars(
                &clean_line(body.as_deref().unwrap_or("")),
                500,
            ));
            task_note_id = Some(format!("event:{event_id}"));
        }
    }

    let notes = active_notes(pool, session_id).await?;
    let note_bodies = all_note_bodies(pool, session_id).await?;
    let mut decisions: Vec<String> = Vec::new();
    let mut constraints: Vec<String> = Vec::new();
    let mut open_questions: Vec<String> = Vec::new();
    let mut decision_lines: Vec<String> = Vec::new();
    let mut constraint_lines: Vec<String> = Vec::new();
    let mut open_lines: Vec<String> = Vec::new();
    let mut artifact_lines: Vec<String> = Vec::new();
    for note in &notes {
        let line = note_line(note);
        match note.kind.as_str() {
            "decision" => {
                decision_lines.push(line);
                push_unique(&mut decisions, clean_line(&note.body));
            }
            "constraint" => {
                constraint_lines.push(line);
                push_unique(&mut constraints, clean_line(&note.body));
            }
            "open_question" | "question" | "todo" => {
                open_lines.push(line);
                if note.kind == "open_question" || note.kind == "question" {
                    push_unique(&mut open_questions, clean_line(&note.body));
                }
            }
            "artifact" => {
                artifact_lines.push(line.clone());
            }
            "warning" => {
                constraint_lines.push(line.clone());
            }
            _ => {
                open_lines.push(line);
            }
        }
    }
    // Non-pinned agent state decisions/constraints are explicit provenance.
    for value in parse_json_array(state_decisions.as_deref()) {
        let clean = clean_line(&value);
        if !clean.is_empty() && !note_bodies.contains(&clean) {
            decision_lines.push(format!("- {clean} [session_state]"));
            push_unique(&mut decisions, clean);
        }
    }
    for value in parse_json_array(state_constraints.as_deref()) {
        let clean = clean_line(&value);
        if !clean.is_empty() && !note_bodies.contains(&clean) {
            constraint_lines.push(format!("- {clean} [session_state]"));
            push_unique(&mut constraints, clean);
        }
    }
    for value in parse_json_array(state_open.as_deref()) {
        let clean = clean_line(&value);
        if !clean.is_empty() && !note_bodies.contains(&clean) {
            open_lines.push(format!("- {clean} [session_state]"));
            push_unique(&mut open_questions, clean);
        }
    }

    // Files: session_state + artifact notes + deterministic transcript tool paths.
    let mut files: BTreeSet<String> = BTreeSet::new();
    let mut file_lines: Vec<String> = Vec::new();
    for value in parse_json_array(state_files.as_deref()) {
        let clean = value.trim().to_string();
        if !clean.is_empty() && files.insert(clean.clone()) {
            file_lines.push(format!("- {clean} [session_state]"));
        }
    }
    let meta_sql = format!(
        "SELECT event_id, metadata FROM messages WHERE chat_id = {} AND NOT is_deleted AND metadata IS NOT NULL ORDER BY origin_server_ts DESC, event_id DESC LIMIT 300",
        ph(dialect, 1)
    );
    type MetaRow = (String, Option<String>);
    let meta_rows: Vec<MetaRow> = fetch_all_tup!(pool, &meta_sql, MetaRow, [&session.chat_id]);
    for (event_id, metadata) in meta_rows {
        let Some(metadata) = metadata else { continue };
        let Ok(value) = serde_json::from_str::<Value>(&metadata) else {
            continue;
        };
        let arrays = [
            value.get("files").and_then(Value::as_array),
            value
                .pointer("/content/transcript/files")
                .and_then(Value::as_array),
        ];
        for array in arrays.into_iter().flatten() {
            for entry in array {
                if let Some(path) = entry.as_str() {
                    let clean = path.trim().to_string();
                    if !clean.is_empty() && files.insert(clean.clone()) {
                        file_lines.push(format!("- {clean} [event:{event_id}]"));
                    }
                }
            }
        }
    }
    for line in &artifact_lines {
        file_lines.push(line.clone());
    }
    if file_lines.is_empty() {
        file_lines.push("- (нет)".to_string());
    }

    // Recent important events + compaction summaries.
    let mut event_lines: Vec<String> = Vec::new();
    let comp_sql = format!(
        "SELECT compaction_id, summary_text, created_at FROM compaction_events WHERE session_id = {} ORDER BY created_at DESC, compaction_id DESC LIMIT 3",
        ph(dialect, 1)
    );
    type CompRow = (String, String, String);
    let comp_rows: Vec<CompRow> = fetch_all_tup!(pool, &comp_sql, CompRow, [session_id]);
    for (compaction_id, summary_text, created_at) in &comp_rows {
        let text = if let Some(override_text) = summary_override
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .filter(|_| comp_rows.first().is_some_and(|row| row.0 == *compaction_id))
        {
            override_text.to_string()
        } else {
            summary_text.clone()
        };
        if text.trim().is_empty() {
            event_lines.push(format!(
                "- compaction {created_at}: (fallback marker without summary; coverage gap) [compaction:{compaction_id}]"
            ));
        } else {
            event_lines.push(format!(
                "- compaction {created_at}: {} [compaction:{compaction_id}]",
                truncate_chars(&clean_line(&text), 600)
            ));
        }
    }
    let recent_sql = format!(
        "SELECT {MSG_COLUMNS} FROM messages WHERE chat_id = {} AND NOT is_deleted ORDER BY origin_server_ts DESC, event_id DESC LIMIT 60",
        ph(dialect, 1)
    );
    let recent_rows: Vec<MsgTuple> =
        fetch_all_tup!(pool, &recent_sql, MsgTuple, [&session.chat_id]);
    let mut important: Vec<MessageRow> = recent_rows
        .into_iter()
        .map(msg_from_tuple)
        .filter(|row| {
            let salience = row.salience.unwrap_or(0.0);
            row.kind == "decision" || row.kind == "user" || row.role == "user" || salience >= 0.55
        })
        .collect();
    important.sort_by(|a, b| (b.ts, &b.event_id).cmp(&(a.ts, &a.event_id)));
    for row in important.into_iter().take(6) {
        let body = row.snippet(None, 260);
        if body.is_empty() {
            continue;
        }
        event_lines.push(format!(
            "- [{}] {}/{}: {} [event:{}]",
            row.ts, row.role, row.kind, body, row.event_id
        ));
    }
    if event_lines.is_empty() {
        event_lines.push("- (нет)".to_string());
    }

    let sections: Vec<(&str, Vec<String>, bool)> = vec![
        (
            "Текущая задача",
            vec![match (&task_task, &task_note_id) {
                (Some(text), Some(source)) if source.starts_with("event:") => {
                    format!("- {text} [{source} fallback=last_user_message]")
                }
                (Some(text), Some(source)) => format!("- {text} [{source}]"),
                (Some(text), None) => format!("- {text} [session_state]"),
                (None, _) => "- (не задана)".to_string(),
            }],
            false,
        ),
        (
            "Принятые решения",
            if decision_lines.is_empty() {
                vec!["- (нет)".into()]
            } else {
                decision_lines
            },
            true,
        ),
        (
            "Ограничения",
            if constraint_lines.is_empty() {
                vec!["- (нет)".into()]
            } else {
                constraint_lines
            },
            true,
        ),
        (
            "Открытые вопросы",
            if open_lines.is_empty() {
                vec!["- (нет)".into()]
            } else {
                open_lines
            },
            true,
        ),
        ("Файлы/модули в работе", file_lines, true),
        (
            "Последние важные события",
            if event_lines.is_empty() {
                vec!["- (нет)".into()]
            } else {
                event_lines
            },
            true,
        ),
    ];

    let estimator = HeuristicTokenEstimator::new();
    let max_tokens = cfg.max_brief_tokens as usize;
    let mut brief = format!("# Session brief (v{})\n", version + 1);
    let mut any_truncated = false;
    for (title, lines, alternate) in &sections {
        let header = format!("\n## {title}\n");
        let mut section_lines: Vec<String> = Vec::new();
        for line in lines {
            let candidate = format!("{}{}{}\n", brief, header, section_lines.join("\n") + line);
            let probe = format!("{candidate}\n…[brief truncated to budget]\n");
            if estimator.estimate(&probe) <= max_tokens {
                section_lines.push(line.clone());
            } else {
                if *alternate {
                    section_lines.push("…[truncated]".to_string());
                    any_truncated = true;
                }
                break;
            }
        }
        brief.push_str(&header);
        brief.push_str(&section_lines.join("\n"));
        brief.push('\n');
    }
    if any_truncated {
        brief.push_str("\n…[brief truncated to budget]\n");
    }
    if estimator.estimate(&brief) > max_tokens {
        let suffix = "\n…[brief truncated to budget]";
        let chars: Vec<char> = brief.chars().collect();
        let mut low = 0usize;
        let mut high = chars.len();
        while low < high {
            let mid = (low + high).div_ceil(2);
            let prefix: String = chars.iter().take(mid).collect();
            let candidate = format!("{prefix}{suffix}");
            if estimator.estimate(&candidate) <= max_tokens {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let prefix: String = chars.iter().take(low).collect();
        brief = if low == 0 && estimator.estimate(suffix) > max_tokens {
            String::new()
        } else {
            format!("{prefix}{suffix}")
        };
        if estimator.estimate(&brief) > max_tokens {
            brief.clear();
        }
    }

    let new_version = version + 1;
    let now = now_iso();
    let decisions_json = serde_json::to_string(&decisions).unwrap_or_else(|_| "[]".into());
    let constraints_json = serde_json::to_string(&constraints).unwrap_or_else(|_| "[]".into());
    let open_json = serde_json::to_string(&open_questions).unwrap_or_else(|_| "[]".into());
    let files_json = serde_json::to_string(&files.into_iter().collect::<Vec<_>>())
        .unwrap_or_else(|_| "[]".into());
    let conflict = match dialect {
        Dialect::MySql => {
            "ON DUPLICATE KEY UPDATE brief_md = VALUES(brief_md), current_task = COALESCE(VALUES(current_task), current_task), decisions = VALUES(decisions), constraints = VALUES(constraints), open_questions = VALUES(open_questions), files_touched = VALUES(files_touched), version = VALUES(version), updated_at = VALUES(updated_at)"
        }
        _ => {
            "ON CONFLICT (session_id) DO UPDATE SET brief_md = excluded.brief_md, current_task = COALESCE(excluded.current_task, session_state.current_task), decisions = excluded.decisions, constraints = excluded.constraints, open_questions = excluded.open_questions, files_touched = excluded.files_touched, version = excluded.version, updated_at = excluded.updated_at"
        }
    };
    let sql = format!(
        "INSERT INTO session_state (session_id, brief_md, current_task, decisions, constraints, open_questions, files_touched, version, updated_at) VALUES ({}) {conflict}",
        phs(dialect, 9)
    );
    execute_tup!(
        pool,
        &sql,
        [
            session_id,
            brief.as_str(),
            task.as_deref(),
            Some(decisions_json.as_str()),
            Some(constraints_json.as_str()),
            Some(open_json.as_str()),
            Some(files_json.as_str()),
            Some(new_version),
            now.as_str()
        ]
    );
    Ok(BriefRebuild {
        session_id: session_id.to_string(),
        version: new_version,
        brief_md: brief,
        updated_at: now,
    })
}

pub async fn rebuild_brief(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
) -> Result<BriefRebuild, SessionMcpError> {
    rebuild_brief_with_summary(pool, session_id, None, cfg).await
}

async fn load_brief_state(
    pool: &DbPool,
    session_id: &str,
) -> Result<Option<(String, i64, String)>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT brief_md, version, updated_at FROM session_state WHERE session_id = {}",
        ph(dialect, 1)
    );
    let row: Option<(String, i64, String)> =
        fetch_optional_tup!(pool, &sql, (String, i64, String), [session_id]);
    Ok(row)
}

async fn brief_stale(
    pool: &DbPool,
    session_id: &str,
    updated_at: &str,
) -> Result<bool, SessionMcpError> {
    let dialect = pool.dialect();
    let comp_sql = format!(
        "SELECT created_at FROM compaction_events WHERE session_id = {} ORDER BY created_at DESC, compaction_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest: Option<(String,)> = fetch_optional_tup!(pool, &comp_sql, (String,), [session_id]);
    if let Some((created_at,)) = latest
        && is_newer(&created_at, updated_at)
    {
        return Ok(true);
    }
    let note_sql = format!(
        "SELECT created_at FROM session_notes WHERE session_id = {} ORDER BY created_at DESC, note_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest: Option<(String,)> = fetch_optional_tup!(pool, &note_sql, (String,), [session_id]);
    if let Some((created_at,)) = latest
        && is_newer(&created_at, updated_at)
    {
        return Ok(true);
    }
    let cp_sql = format!(
        "SELECT created_at FROM session_checkpoints WHERE session_id = {} ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest: Option<(String,)> = fetch_optional_tup!(pool, &cp_sql, (String,), [session_id]);
    if let Some((created_at,)) = latest
        && is_newer(&created_at, updated_at)
    {
        return Ok(true);
    }
    Ok(false)
}

/// `session_brief` implementation. Returns the stored deterministic brief
/// with its version and an explicit `stale` flag when a compaction/note/
/// checkpoint is newer than the last rebuild.
pub async fn session_brief(
    pool: &DbPool,
    scope: &SessionScope,
    budget_tokens: Option<u32>,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let requested = budget_tokens.unwrap_or(cfg.default_brief_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = requested
        .min(cfg.max_brief_tokens)
        .min(cfg.harness_mcp_output_cap.max(1));
    let mut state = load_brief_state(pool, &scope.session_id).await?;
    if state.is_none() {
        let rebuilt = rebuild_brief(pool, &scope.session_id, cfg).await?;
        state = Some((rebuilt.brief_md, rebuilt.version, rebuilt.updated_at));
    }
    let (brief_md, version, updated_at) = state.expect("brief state just ensured");
    let stale = brief_stale(pool, &scope.session_id, &updated_at).await?;
    let session_id = scope.session_id.clone();
    let (text, used, truncated) = text_response_fit(
        |text, used, truncated| {
            json!({
                "session_id": session_id,
                "version": version,
                "stale": stale,
                "budget_tokens": budget,
                "used_tokens": used,
                "brief_md": text,
                "truncated": truncated,
            })
        },
        budget,
        &brief_md,
    )?;
    let session = load_session(pool, &scope.session_id).await?;
    let _ = session;
    Ok(json!({
        "session_id": scope.session_id,
        "version": version,
        "stale": stale,
        "budget_tokens": budget,
        "used_tokens": used,
        "brief_md": text,
        "truncated": truncated,
    }))
}

// ---------------------------------------------------------------------------
// Notes
// ---------------------------------------------------------------------------

pub struct NoteInput {
    pub text: String,
    pub kind: String,
    pub evidence_event_ids: Option<Vec<String>>,
    pub supersedes: Option<String>,
    pub pinned: Option<bool>,
    pub created_by: Option<String>,
}

pub async fn session_note(
    pool: &DbPool,
    scope: &SessionScope,
    input: NoteInput,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let text = input.text.trim().to_string();
    if text.is_empty() {
        return Err(SessionMcpError::invalid("text must not be empty"));
    }
    if text.chars().count() > 16_000 {
        return Err(SessionMcpError::invalid("text exceeds 16000 characters"));
    }
    let kind = input.kind.trim().to_ascii_lowercase();
    if !matches!(
        kind.as_str(),
        "decision" | "constraint" | "todo" | "artifact" | "warning" | "open_question" | "question"
    ) {
        return Err(SessionMcpError::invalid(
            "kind must be one of decision|constraint|todo|artifact|warning",
        ));
    }
    let created_by = input
        .created_by
        .as_deref()
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "agent".to_string());
    if !matches!(created_by.as_str(), "agent" | "hook" | "user" | "plugin") {
        return Err(SessionMcpError::invalid(
            "created_by must be one of agent|hook|user|plugin",
        ));
    }
    let pinned = input
        .pinned
        .unwrap_or(matches!(kind.as_str(), "decision" | "constraint"));
    let dialect = pool.dialect();
    let session = load_session(pool, &scope.session_id).await?;

    if let Some(supersedes) = input
        .supersedes
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        let sql = format!(
            "SELECT COUNT(*) FROM session_notes WHERE note_id = {} AND session_id = {}",
            ph(dialect, 1),
            ph(dialect, 2)
        );
        let count: i64 = fetch_scalar_tup!(pool, &sql, i64, [supersedes, &scope.session_id]);
        if count == 0 {
            return Err(SessionMcpError::invalid(
                "supersedes note not found in this session",
            ));
        }
    }
    let evidence = input.evidence_event_ids.unwrap_or_default();
    if !evidence.is_empty() {
        for event_id in &evidence {
            if event_id.trim().is_empty() {
                return Err(SessionMcpError::invalid(
                    "evidence_event_ids must not contain empty ids",
                ));
            }
            let sql = format!(
                "SELECT COUNT(*) FROM messages WHERE event_id = {} AND chat_id = {}",
                ph(dialect, 1),
                ph(dialect, 2)
            );
            let count: i64 = fetch_scalar_tup!(pool, &sql, i64, [event_id, &session.chat_id]);
            if count == 0 {
                return Err(SessionMcpError::invalid(
                    "evidence_event_ids contains an event that is not in this session",
                ));
            }
        }
    }
    let evidence_json = if evidence.is_empty() {
        None
    } else {
        Some(
            serde_json::to_string(&evidence)
                .map_err(|error| SessionMcpError::invalid(error.to_string()))?,
        )
    };
    let note_id = crate::new_ulid();
    let now = now_iso();
    let sql = format!(
        "INSERT INTO session_notes (note_id, session_id, kind, body, pinned, evidence, supersedes, created_at, created_by) VALUES ({})",
        phs(dialect, 9)
    );
    let supersedes = input
        .supersedes
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    execute_tup!(
        pool,
        &sql,
        [
            note_id.as_str(),
            scope.session_id.as_str(),
            kind.as_str(),
            text.as_str(),
            pinned,
            evidence_json.as_deref(),
            supersedes,
            now.as_str(),
            created_by.as_str()
        ]
    );
    let rebuilt = rebuild_brief(pool, &scope.session_id, cfg).await?;
    Ok(json!({
        "note_id": note_id,
        "session_id": scope.session_id,
        "kind": kind,
        "pinned": pinned,
        "evidence": evidence,
        "supersedes": supersedes,
        "created_by": created_by,
        "created_at": now,
        "brief_version": rebuilt.version,
    }))
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

pub async fn session_status(
    pool: &DbPool,
    scope: &SessionScope,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let session = load_session(pool, &scope.session_id).await?;
    let dialect = pool.dialect();

    let count_sql = format!(
        "SELECT COUNT(*) FROM messages WHERE chat_id = {} AND NOT is_deleted",
        ph(dialect, 1)
    );
    let indexed_messages: i64 = fetch_scalar_tup!(pool, &count_sql, i64, [&session.chat_id]);

    let last_sql = format!(
        "SELECT event_id FROM messages WHERE chat_id = {} AND NOT is_deleted ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let last_indexed_event_id: Option<String> =
        fetch_optional_tup!(pool, &last_sql, (String,), [&session.chat_id])
            .map(|row: (String,)| row.0);

    let compactions = crate::session_protocol::list_compactions(pool, &scope.session_id)
        .await
        .map_err(|error| SessionMcpError::invalid(error.to_string()))?;
    let last_compaction = compactions
        .last()
        .and_then(|row| row.get("compaction_id"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

    // Estimated context tokens: post_tokens of the last compaction plus
    // messages strictly after its to_event_id; without compaction, all
    // session messages. A missing boundary never falls back to summing the
    // whole (compacted) chat; token_count=0 falls back only for messages
    // after the boundary.
    let last_comp = compactions.last();
    let mut estimated_context_tokens: i64 = 0;
    let estimator = HeuristicTokenEstimator::new();
    if let Some(comp) = last_comp {
        let post = comp
            .get("post_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        estimated_context_tokens = post;
        if let Some(to_id) = comp
            .get("to_event_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let ts_sql = format!(
                "SELECT origin_server_ts FROM messages WHERE event_id = {}",
                ph(dialect, 1)
            );
            let ts_row: Option<(i64,)> = fetch_optional_tup!(pool, &ts_sql, (i64,), [to_id]);
            if let Some((ts,)) = ts_row {
                let sum_sql = format!(
                    "SELECT COALESCE(SUM(COALESCE(token_count,0)),0) FROM messages WHERE chat_id = {} AND NOT is_deleted AND (origin_server_ts > {} OR (origin_server_ts = {} AND event_id > {}))",
                    ph(dialect, 1),
                    ph(dialect, 2),
                    ph(dialect, 3),
                    ph(dialect, 4)
                );
                let token_sum: i64 =
                    fetch_scalar_tup!(pool, &sum_sql, i64, [&session.chat_id, ts, ts, to_id]);
                if token_sum > 0 {
                    estimated_context_tokens += token_sum;
                } else {
                    let body_sql = format!(
                        "SELECT COALESCE(NULLIF(normalized_body,''), text_body) FROM messages WHERE chat_id = {} AND NOT is_deleted AND (origin_server_ts > {} OR (origin_server_ts = {} AND event_id > {})) ORDER BY origin_server_ts, event_id",
                        ph(dialect, 1),
                        ph(dialect, 2),
                        ph(dialect, 3),
                        ph(dialect, 4)
                    );
                    let bodies: Vec<(Option<String>,)> = fetch_all_tup!(
                        pool,
                        &body_sql,
                        (Option<String>,),
                        [&session.chat_id, ts, ts, to_id]
                    );
                    let sum: usize = bodies
                        .iter()
                        .filter_map(|(body,)| body.as_deref())
                        .map(|body| estimator.estimate(body))
                        .sum();
                    estimated_context_tokens += sum as i64;
                }
            }
            // Boundary not found: keep only post_tokens (do not double-count
            // pre-compaction messages).
        }
    } else {
        let sum_sql = format!(
            "SELECT COALESCE(SUM(COALESCE(token_count,0)),0) FROM messages WHERE chat_id = {} AND NOT is_deleted",
            ph(dialect, 1)
        );
        let token_sum: i64 = fetch_scalar_tup!(pool, &sum_sql, i64, [&session.chat_id]);
        if token_sum > 0 {
            estimated_context_tokens = token_sum;
        } else if indexed_messages > 0 {
            let body_sql = format!(
                "SELECT COALESCE(NULLIF(normalized_body,''), text_body) FROM messages WHERE chat_id = {} AND NOT is_deleted ORDER BY origin_server_ts, event_id",
                ph(dialect, 1)
            );
            let bodies: Vec<(Option<String>,)> =
                fetch_all_tup!(pool, &body_sql, (Option<String>,), [&session.chat_id]);
            let sum: usize = bodies
                .iter()
                .filter_map(|(body,)| body.as_deref())
                .map(|body| estimator.estimate(body))
                .sum();
            estimated_context_tokens = sum as i64;
        }
    }

    let mut gaps: Vec<Value> = Vec::new();
    for comp in &compactions {
        let is_gap = comp.get("gap").and_then(Value::as_bool).unwrap_or(false);
        if !is_gap {
            continue;
        }
        let compaction_id = comp
            .get("compaction_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        gaps.push(json!({
            "kind": "compaction",
            "compaction_id": compaction_id,
            "trigger_kind": comp.get("trigger_kind").cloned().unwrap_or(Value::Null),
            "from_event_id": comp.get("from_event_id").cloned().unwrap_or(Value::Null),
            "to_event_id": comp.get("to_event_id").cloned().unwrap_or(Value::Null),
            "created_at": comp.get("created_at").cloned().unwrap_or(Value::Null),
            "reason": "compaction_without_precompact_summary",
        }));
    }
    // Checkpoint coverage gap: the latest compaction must have a
    // pre_compact checkpoint covering its own to_event_id (an older
    // compaction with PreCompact does not mask a newer one without it).
    if let Some(comp) = last_comp {
        let comp_to = comp
            .get("to_event_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let covered: i64 = if let Some(to_id) = comp_to {
            let cp_sql = format!(
                "SELECT COUNT(*) FROM session_checkpoints WHERE session_id = {} AND trigger_kind = 'pre_compact' AND covered_to_event_id = {}",
                ph(dialect, 1),
                ph(dialect, 2)
            );
            fetch_scalar_tup!(pool, &cp_sql, i64, [&scope.session_id, to_id])
        } else {
            let cp_sql = format!(
                "SELECT COUNT(*) FROM session_checkpoints WHERE session_id = {} AND trigger_kind = 'pre_compact' AND covered_to_event_id IS NOT NULL",
                ph(dialect, 1)
            );
            fetch_scalar_tup!(pool, &cp_sql, i64, [&scope.session_id])
        };
        if covered == 0 && indexed_messages > 0 {
            let already = gaps.iter().any(|gap| {
                gap.get("compaction_id").and_then(Value::as_str)
                    == comp.get("compaction_id").and_then(Value::as_str)
            });
            if !already {
                gaps.push(json!({
                    "kind": "compaction",
                    "compaction_id": comp.get("compaction_id").cloned().unwrap_or(Value::Null),
                    "from_event_id": comp.get("from_event_id").cloned().unwrap_or(Value::Null),
                    "to_event_id": comp_to,
                    "reason": "no_precompact_checkpoint",
                }));
            }
        }
    }
    // Cursor coverage gap: only when this specific session has tailer-ingested
    // events but no cursor file matching this session's external id. A cursor
    // for another session of the same harness must not mask the gap.
    if indexed_messages > 0 {
        let tailer_sql = format!(
            "SELECT COUNT(*) FROM events WHERE chat_id = {} AND provenance = {}",
            ph(dialect, 1),
            ph(dialect, 2)
        );
        let tailer_events: i64 =
            fetch_scalar_tup!(pool, &tailer_sql, i64, [&session.chat_id, "tailer"]);
        if tailer_events > 0 {
            let cursor_sql = format!(
                "SELECT path FROM core_file_cursors WHERE source_id = {}",
                ph(dialect, 1)
            );
            let paths: Vec<(String,)> = fetch_all_tup!(
                pool,
                &cursor_sql,
                (String,),
                [format!("sessions:{}", session.harness)]
            );
            let external = session.external_session_id.as_str();
            let suffix = external.rsplit(':').next().unwrap_or(external);
            let matched = paths.iter().any(|(path,)| {
                path.contains(external) || (!suffix.is_empty() && path.contains(suffix))
            });
            if !matched {
                gaps.push(json!({
                    "kind": "tailer_cursor",
                    "reason": "missing_file_cursor_for_session",
                    "harness": session.harness,
                    "external_session_id": session.external_session_id,
                }));
            }
        }
    }

    let brief_sql = format!(
        "SELECT version FROM session_state WHERE session_id = {}",
        ph(dialect, 1)
    );
    let brief_version: i64 = fetch_optional_tup!(pool, &brief_sql, (i64,), [&scope.session_id])
        .map(|row: (i64,)| row.0)
        .unwrap_or(0);
    let _ = cfg;
    Ok(json!({
        "session_id": scope.session_id,
        "indexed_messages": indexed_messages,
        "last_indexed_event_id": last_indexed_event_id,
        "last_compaction": last_compaction,
        "estimated_context_tokens": estimated_context_tokens,
        "compact_threshold_tokens": session.compact_threshold_tokens,
        "gaps": gaps,
        "brief_version": brief_version,
    }))
}

// ---------------------------------------------------------------------------
// Recall engine
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeKind {
    Session,
    Subtree,
    Project,
    Global,
    Auto,
}

impl ScopeKind {
    pub fn parse(raw: Option<&str>) -> Result<Self, SessionMcpError> {
        match raw.map(|value| value.trim().to_ascii_lowercase()) {
            None => Ok(Self::Session),
            Some(value) => match value.as_str() {
                "session" => Ok(Self::Session),
                "subtree" => Ok(Self::Subtree),
                "project" => Ok(Self::Project),
                "global" => Ok(Self::Global),
                "auto" => Ok(Self::Auto),
                other => Err(SessionMcpError::invalid(format!(
                    "unsupported scope '{other}' (expected session|subtree|project|global|auto)"
                ))),
            },
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Subtree => "subtree",
            Self::Project => "project",
            Self::Global => "global",
            Self::Auto => "auto",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct RecallRequest {
    pub query: String,
    pub budget_tokens: Option<u32>,
    pub scope: Option<String>,
    pub kinds: Option<Vec<String>>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    /// Opt-in vector participant for the RRF ranking (task 24). `None`/`false`
    /// keeps the existing FTS+recency behavior; `Some(true)` attempts vector
    /// retrieval via the supplied retriever and silently falls back to FTS on
    /// unavailable/error with an explicit `vector_mode` marker.
    pub use_vectors: Option<bool>,
}

#[derive(Debug, Clone)]
struct RankedItem {
    event_id: String,
    ts: i64,
    role: String,
    kind: String,
    snippet: String,
    duplicate_key: Option<String>,
}

#[derive(Debug, Clone)]
struct ScopedRanking {
    items: Vec<RankedItem>,
    fallback: bool,
    vector_mode: Option<&'static str>,
    vector_fallback_reason: Option<&'static str>,
}

#[derive(Debug, Clone)]
struct ScopeTarget {
    chats: Option<HashSet<String>>, // None = global
    project_id: Option<String>,
    priority: f64,
    sessions: Vec<String>,
}

async fn all_sessions(
    pool: &DbPool,
) -> Result<Vec<(String, Option<String>, String)>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = "SELECT session_id, parent_session_id, chat_id FROM agent_sessions";
    let rows: Vec<(String, Option<String>, String)> =
        fetch_all_tup!(pool, sql, (String, Option<String>, String), []);
    let _ = dialect;
    Ok(rows)
}

async fn project_chats(pool: &DbPool, project_id: &str) -> Result<Vec<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT chat_id FROM project_chats WHERE project_id = {} ORDER BY chat_id",
        ph(dialect, 1)
    );
    let rows: Vec<(String,)> = fetch_all_tup!(pool, &sql, (String,), [project_id]);
    Ok(rows.into_iter().map(|row| row.0).collect())
}

async fn project_sessions(pool: &DbPool, project_id: &str) -> Result<Vec<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT session_id FROM agent_sessions WHERE project_id = {} ORDER BY created_at, session_id",
        ph(dialect, 1)
    );
    let rows: Vec<(String,)> = fetch_all_tup!(pool, &sql, (String,), [project_id]);
    Ok(rows.into_iter().map(|row| row.0).collect())
}

async fn resolve_target(
    pool: &DbPool,
    scope: &SessionScope,
    kind: ScopeKind,
    explicit_project: Option<&str>,
) -> Result<ScopeTarget, SessionMcpError> {
    match kind {
        ScopeKind::Session => Ok(ScopeTarget {
            chats: Some(HashSet::from([scope.chat_id.clone()])),
            project_id: None,
            priority: 1.0,
            sessions: vec![scope.session_id.clone()],
        }),
        ScopeKind::Subtree => {
            let sessions = all_sessions(pool).await?;
            let by_id: HashMap<&str, (&str, Option<&str>, &str)> = sessions
                .iter()
                .map(|(id, parent, chat)| {
                    (id.as_str(), (id.as_str(), parent.as_deref(), chat.as_str()))
                })
                .collect();
            let mut allowed: HashSet<String> = HashSet::new();
            allowed.insert(scope.session_id.clone());
            // Own descendants only (never siblings/other branches of ancestors).
            let mut queue: VecDeque<String> = VecDeque::from([scope.session_id.clone()]);
            while let Some(parent) = queue.pop_front() {
                for (id, par, _) in &sessions {
                    if par.as_deref() == Some(parent.as_str()) && allowed.insert(id.clone()) {
                        queue.push_back(id.clone());
                    }
                }
            }
            // Subagents additionally see the ancestor chain (allowed parent
            // context) without pulling in siblings or their descendants.
            if scope.agent_kind == "subagent" {
                let mut current = scope.session_id.clone();
                let mut guard = 0;
                while guard < 64 {
                    guard += 1;
                    let Some((_, parent, _)) = by_id.get(current.as_str()) else {
                        break;
                    };
                    let Some(parent) = parent else { break };
                    if !allowed.insert((*parent).to_string()) {
                        break;
                    }
                    current = (*parent).to_string();
                }
            }
            let chats: HashSet<String> = sessions
                .iter()
                .filter(|(id, _, _)| allowed.contains(id))
                .map(|(_, _, chat)| chat.clone())
                .collect();
            let mut session_ids: Vec<String> = allowed.into_iter().collect();
            session_ids.sort();
            Ok(ScopeTarget {
                chats: Some(chats),
                project_id: None,
                priority: 0.85,
                sessions: session_ids,
            })
        }
        ScopeKind::Project => {
            let project_id = explicit_project
                .map(str::to_string)
                .or_else(|| scope.project_id.clone())
                .ok_or_else(|| {
                    SessionMcpError::invalid("project scope requires a project binding")
                })?;
            if let Some(bound) = scope.project_id.as_deref()
                && bound != project_id
            {
                return Err(SessionMcpError::Forbidden(
                    "project scope is outside the session project binding".to_string(),
                ));
            }
            let chats = project_chats(pool, &project_id).await?;
            let sessions = project_sessions(pool, &project_id).await?;
            Ok(ScopeTarget {
                chats: Some(chats.into_iter().collect()),
                project_id: Some(project_id),
                priority: 0.6,
                sessions,
            })
        }
        ScopeKind::Global => Ok(ScopeTarget {
            chats: None,
            project_id: None,
            priority: 0.4,
            sessions: Vec::new(),
        }),
        ScopeKind::Auto => unreachable!("auto resolved by caller"),
    }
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

async fn fts_ranked_hits(
    pool: &DbPool,
    target: &ScopeTarget,
    query: &str,
    req: &RecallRequest,
    cfg: &SessionToolsConfig,
) -> Result<(Vec<(String, usize)>, bool), SessionMcpError> {
    if query.trim().is_empty() {
        return Ok((Vec::new(), false));
    }
    let limit = cfg.recall_candidate_limit as i64;
    let mut fallback = false;
    let mut matches: Vec<(String, f64)> = Vec::new();
    if let Some(chats) = &target.chats {
        if chats.is_empty() {
            return Ok((Vec::new(), false));
        }
        if chats.len() == 1 {
            let chat = chats.iter().next().unwrap().clone();
            let outcome = pool
                .search_scored(
                    query,
                    &SearchFilters {
                        chat_id: Some(chat),
                        project_id: None,
                        from_ts: req.from_ts,
                        to_ts: req.to_ts,
                        limit: Some(limit),
                    },
                )
                .await?;
            fallback |= outcome.fallback;
            for item in outcome.matches {
                matches.push((item.event_id, item.score));
            }
        } else if let Some(project_id) = target.project_id.as_deref() {
            let outcome = pool
                .search_scored(
                    query,
                    &SearchFilters {
                        chat_id: None,
                        project_id: Some(project_id.to_string()),
                        from_ts: req.from_ts,
                        to_ts: req.to_ts,
                        limit: Some(limit),
                    },
                )
                .await?;
            fallback |= outcome.fallback;
            for item in outcome.matches {
                matches.push((item.event_id, item.score));
            }
        } else {
            let mut chat_list: Vec<String> = chats.iter().cloned().collect();
            chat_list.sort();
            for chat in chat_list {
                let outcome = pool
                    .search_scored(
                        query,
                        &SearchFilters {
                            chat_id: Some(chat),
                            project_id: None,
                            from_ts: req.from_ts,
                            to_ts: req.to_ts,
                            limit: Some(50),
                        },
                    )
                    .await?;
                fallback |= outcome.fallback;
                for item in outcome.matches {
                    matches.push((item.event_id, item.score));
                }
            }
        }
    } else {
        let outcome = pool
            .search_scored(
                query,
                &SearchFilters {
                    chat_id: None,
                    project_id: None,
                    from_ts: req.from_ts,
                    to_ts: req.to_ts,
                    limit: Some(limit),
                },
            )
            .await?;
        fallback |= outcome.fallback;
        for item in outcome.matches {
            matches.push((item.event_id, item.score));
        }
    }
    let dialect = pool.dialect();
    let mut converted: Vec<crate::repo::SearchMatch> = matches
        .into_iter()
        .map(|(event_id, score)| crate::repo::SearchMatch { event_id, score })
        .collect();
    sort_matches(dialect, &mut converted);
    let mut seen = HashSet::new();
    let mut ranked = Vec::new();
    for item in converted {
        if seen.insert(item.event_id.clone()) {
            ranked.push(item.event_id);
            if ranked.len() >= cfg.recall_candidate_limit as usize {
                break;
            }
        }
    }
    Ok((
        ranked
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, i + 1))
            .collect(),
        fallback,
    ))
}

async fn recent_candidate_ids(
    pool: &DbPool,
    target: &ScopeTarget,
    req: &RecallRequest,
    cfg: &SessionToolsConfig,
) -> Result<Vec<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let limit = cfg.recall_candidate_limit.min(150) as i64;
    let from = req.from_ts;
    let to = req.to_ts;
    let rows: Vec<(String,)>;
    if let Some(chats) = &target.chats {
        let mut chat_list: Vec<String> = chats.iter().cloned().collect();
        chat_list.sort();
        if chat_list.is_empty() {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT event_id FROM messages WHERE NOT is_deleted AND chat_id IN ({}) AND ({} IS NULL OR origin_server_ts >= {}) AND ({} IS NULL OR origin_server_ts <= {}) ORDER BY origin_server_ts DESC, event_id DESC LIMIT {}",
            phs(dialect, chat_list.len()),
            dialect.placeholder(chat_list.len() + 1),
            dialect.placeholder(chat_list.len() + 2),
            dialect.placeholder(chat_list.len() + 3),
            dialect.placeholder(chat_list.len() + 4),
            dialect.placeholder(chat_list.len() + 5),
        );
        let query_chats = chat_list;
        rows = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for chat in &query_chats {
                    q = q.bind(chat);
                }
                q.bind(from)
                    .bind(from)
                    .bind(to)
                    .bind(to)
                    .bind(limit)
                    .fetch_all(sqlite)
                    .await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for chat in &query_chats {
                    q = q.bind(chat);
                }
                q.bind(from)
                    .bind(from)
                    .bind(to)
                    .bind(to)
                    .bind(limit)
                    .fetch_all(pg)
                    .await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for chat in &query_chats {
                    q = q.bind(chat);
                }
                q.bind(from)
                    .bind(from)
                    .bind(to)
                    .bind(to)
                    .bind(limit)
                    .fetch_all(my)
                    .await?
            }
        };
    } else {
        let sql = format!(
            "SELECT event_id FROM messages WHERE NOT is_deleted AND ({} IS NULL OR origin_server_ts >= {}) AND ({} IS NULL OR origin_server_ts <= {}) ORDER BY origin_server_ts DESC, event_id DESC LIMIT {}",
            ph(dialect, 1),
            ph(dialect, 2),
            ph(dialect, 3),
            ph(dialect, 4),
            ph(dialect, 5)
        );
        rows = fetch_all_tup!(pool, &sql, (String,), [from, from, to, to, limit]);
    }
    Ok(rows.into_iter().map(|row| row.0).collect())
}

async fn decision_candidate_ids(
    pool: &DbPool,
    target: &ScopeTarget,
    req: &RecallRequest,
    cfg: &SessionToolsConfig,
) -> Result<Vec<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let limit = cfg.recall_candidate_limit.min(60) as i64;
    let pattern = "%\"kind\":\"decision\"%";
    if let Some(chats) = &target.chats {
        let mut chat_list: Vec<String> = chats.iter().cloned().collect();
        chat_list.sort();
        if chat_list.is_empty() {
            return Ok(Vec::new());
        }
        // Build portable query with proper placeholders.
        let base = 1usize;
        let chat_ph = (0..chat_list.len())
            .map(|i| dialect.placeholder(base + 1 + i))
            .collect::<Vec<_>>()
            .join(", ");
        let idx = base + chat_list.len();
        let sql = format!(
            "SELECT event_id FROM messages WHERE NOT is_deleted AND metadata LIKE {} AND chat_id IN ({chat_ph}) AND ({} IS NULL OR origin_server_ts >= {}) AND ({} IS NULL OR origin_server_ts <= {}) ORDER BY origin_server_ts DESC, event_id DESC LIMIT {}",
            ph(dialect, base),
            ph(dialect, idx + 1),
            ph(dialect, idx + 2),
            ph(dialect, idx + 3),
            ph(dialect, idx + 4),
            ph(dialect, idx + 5),
        );
        let rows: Vec<(String,)> = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql).bind(pattern);
                for chat in &chat_list {
                    q = q.bind(chat);
                }
                q.bind(req.from_ts)
                    .bind(req.from_ts)
                    .bind(req.to_ts)
                    .bind(req.to_ts)
                    .bind(limit)
                    .fetch_all(sqlite)
                    .await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql).bind(pattern);
                for chat in &chat_list {
                    q = q.bind(chat);
                }
                q.bind(req.from_ts)
                    .bind(req.from_ts)
                    .bind(req.to_ts)
                    .bind(req.to_ts)
                    .bind(limit)
                    .fetch_all(pg)
                    .await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql).bind(pattern);
                for chat in &chat_list {
                    q = q.bind(chat);
                }
                q.bind(req.from_ts)
                    .bind(req.from_ts)
                    .bind(req.to_ts)
                    .bind(req.to_ts)
                    .bind(limit)
                    .fetch_all(my)
                    .await?
            }
        };
        return Ok(rows.into_iter().map(|row| row.0).collect());
    }
    let sql = format!(
        "SELECT event_id FROM messages WHERE NOT is_deleted AND metadata LIKE {} AND ({} IS NULL OR origin_server_ts >= {}) AND ({} IS NULL OR origin_server_ts <= {}) ORDER BY origin_server_ts DESC, event_id DESC LIMIT {}",
        ph(dialect, 1),
        ph(dialect, 2),
        ph(dialect, 3),
        ph(dialect, 4),
        ph(dialect, 5),
        ph(dialect, 6),
    );
    let rows: Vec<(String,)> = fetch_all_tup!(
        pool,
        &sql,
        (String,),
        [
            pattern,
            req.from_ts,
            req.from_ts,
            req.to_ts,
            req.to_ts,
            limit
        ]
    );
    Ok(rows.into_iter().map(|row| row.0).collect())
}

async fn pinned_evidence_ids(
    pool: &DbPool,
    target: &ScopeTarget,
) -> Result<HashSet<String>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = if target.sessions.is_empty() {
        "SELECT evidence FROM session_notes WHERE pinned = TRUE AND evidence IS NOT NULL"
            .to_string()
    } else {
        format!(
            "SELECT evidence FROM session_notes WHERE pinned = TRUE AND evidence IS NOT NULL AND session_id IN ({})",
            phs(dialect, target.sessions.len())
        )
    };
    let rows: Vec<(String,)> = if target.sessions.is_empty() {
        if target.chats.is_some() {
            return Ok(HashSet::new());
        }
        fetch_all_tup!(
            pool,
            "SELECT evidence FROM session_notes WHERE pinned = TRUE AND evidence IS NOT NULL",
            (String,),
            []
        )
    } else {
        match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for s in &target.sessions {
                    q = q.bind(s);
                }
                q.fetch_all(sqlite).await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for s in &target.sessions {
                    q = q.bind(s);
                }
                q.fetch_all(pg).await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, (String,)>(&sql);
                for s in &target.sessions {
                    q = q.bind(s);
                }
                q.fetch_all(my).await?
            }
        }
    };
    let mut set = HashSet::new();
    for (raw,) in rows {
        for id in parse_json_array(Some(&raw)) {
            set.insert(id);
        }
    }
    Ok(set)
}

fn token_overlap(text: &str, query: &str) -> bool {
    let lower = text.to_lowercase();
    query
        .split_whitespace()
        .map(|token| token.trim_matches(|c: char| !c.is_alphanumeric() && c != '_'))
        .filter(|token| token.chars().count() >= 2)
        .any(|token| lower.contains(&token.to_lowercase()))
}

fn snippet_tokens(snippet: &str) -> HashSet<String> {
    snippet
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|token| !token.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn snippets_similar(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let left_tokens = snippet_tokens(left);
    let right_tokens = snippet_tokens(right);
    if left_tokens.is_empty() || right_tokens.is_empty() {
        return false;
    }
    let intersection = left_tokens.intersection(&right_tokens).count();
    let union = left_tokens.union(&right_tokens).count();
    union > 0 && intersection * 5 >= union * 4
}

fn normalize_for_diversity(snippet: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(snippet.to_lowercase().as_bytes());
    hex::encode(hasher.finalize())
}

fn item_json(item: &RankedItem) -> Value {
    json!({
        "event_id": item.event_id,
        "ts": item.ts,
        "role": item.role,
        "kind": item.kind,
        "snippet": item.snippet,
        "expand": format!("session_expand(event_id={})", item.event_id),
    })
}

fn item_fits_kinds(item: &MessageRow, kinds: Option<&[String]>) -> bool {
    let Some(kinds) = kinds else { return true };
    if kinds.is_empty() {
        return true;
    }
    kinds.iter().any(|kind| {
        let kind = kind.trim().to_lowercase();
        kind == item.kind.to_lowercase() || kind == item.role.to_lowercase()
    })
}

async fn rank_scope(
    pool: &DbPool,
    target: &ScopeTarget,
    req: &RecallRequest,
    cfg: &SessionToolsConfig,
    max_snippet_chars: usize,
    retriever: Option<&dyn SemanticRetriever>,
) -> Result<ScopedRanking, SessionMcpError> {
    let query = req.query.trim();
    let (fts_hits, fallback) = fts_ranked_hits(pool, target, query, req, cfg).await?;
    let fts_rank: HashMap<String, usize> = fts_hits.into_iter().collect();
    let mut vector_rank: HashMap<String, usize> = HashMap::new();
    let mut vector_mode: Option<&'static str> = None;
    let mut vector_fallback_reason: Option<&'static str> = None;
    if req.use_vectors == Some(true) && !query.is_empty() {
        vector_mode = Some("fts_fallback");
        if let Some(retriever) = retriever {
            if retriever.index_is_empty().await {
                vector_fallback_reason = Some("empty_index");
            } else {
                let normalized = semantic::normalize_query_text(query);
                let normalized = if normalized.is_empty() {
                    query.to_string()
                } else {
                    normalized
                };
                let filter = match &target.chats {
                    Some(chats) => {
                        let mut chat_ids: Vec<String> = chats.iter().cloned().collect();
                        chat_ids.sort();
                        SemanticVectorFilter {
                            chat_id: if chat_ids.len() == 1 {
                                Some(chat_ids[0].clone())
                            } else {
                                None
                            },
                            chat_ids: Some(chat_ids),
                            project_id: None,
                        }
                    }
                    None => SemanticVectorFilter {
                        chat_id: None,
                        chat_ids: None,
                        project_id: target.project_id.clone(),
                    },
                };
                match retriever
                    .retrieve(&normalized, cfg.recall_candidate_limit as usize, filter)
                    .await
                {
                    Ok(hits) if hits.is_empty() => {
                        vector_fallback_reason = Some("no_vector_hits");
                    }
                    Ok(hits) => {
                        for hit in hits {
                            if vector_rank.contains_key(&hit.event_id) {
                                continue;
                            }
                            let rank = vector_rank.len() + 1;
                            vector_rank.insert(hit.event_id, rank);
                        }
                        vector_mode = Some("hybrid");
                    }
                    Err(error) => {
                        vector_fallback_reason = Some("provider_error");
                        tracing::warn!(
                            plugin = "core",
                            module = "semantic",
                            error = %error,
                            "session recall vector retrieval failed; using FTS fallback"
                        );
                    }
                }
            }
        } else {
            vector_fallback_reason = Some("vector_unavailable");
        }
    }
    let recent = recent_candidate_ids(pool, target, req, cfg).await?;
    let decisions = decision_candidate_ids(pool, target, req, cfg).await?;
    let pinned_events = pinned_evidence_ids(pool, target).await?;

    let mut candidate_ids: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for id in fts_rank
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .into_iter()
        .chain(vector_rank.keys().cloned().collect::<Vec<_>>())
        .chain(recent)
        .chain(decisions)
        .chain(pinned_events.iter().cloned())
    {
        if seen.insert(id.clone()) {
            candidate_ids.push(id);
        }
    }

    let fetched = fetch_messages_by_ids(pool, &candidate_ids).await?;
    let mut rows: Vec<MessageRow> = Vec::new();
    for row in fetched {
        if let Some(chats) = &target.chats
            && !chats.contains(&row.chat_id)
        {
            continue;
        }
        if let Some(from) = req.from_ts
            && row.ts < from
        {
            continue;
        }
        if let Some(to) = req.to_ts
            && row.ts > to
        {
            continue;
        }
        if !item_fits_kinds(&row, req.kinds.as_deref()) {
            continue;
        }
        rows.push(row);
    }
    let reference_ts = rows.iter().map(|row| row.ts).max().unwrap_or(0);
    let mut scored: Vec<(f64, MessageRow)> = Vec::new();
    for row in rows {
        let is_pinned_event = pinned_events.contains(&row.event_id);
        let is_decision = row.kind == "decision" || row.role == "decision";
        let has_query = !query.is_empty();
        let has_vector = vector_rank.contains_key(&row.event_id);
        if has_query
            && !fts_rank.contains_key(&row.event_id)
            && !has_vector
            && !is_pinned_event
            && !is_decision
            && !token_overlap(&row.body, query)
        {
            continue;
        }
        let fts_component = if let Some(rank) = fts_rank.get(&row.event_id) {
            1.0 / (60.0 + *rank as f64)
        } else if !has_query {
            1.0 / 60.0
        } else if token_overlap(&row.body, query) {
            1.0 / 360.0
        } else if has_vector {
            // Pure vector hit: no lexical contribution, only the vector RRF term.
            0.0
        } else {
            // Pinned/decision fallback: keep a small deterministic base so
            // these still outrank nothing but never drown FTS matches.
            1.0 / 1200.0
        };
        let vector_component = vector_rank
            .get(&row.event_id)
            .map(|rank| 1.0 / (60.0 + *rank as f64))
            .unwrap_or(0.0);
        // RRF(BM25, vector): the vector term is 0 unless use_vectors=true and
        // the retriever succeeded (task 24).
        let rrf = fts_component + vector_component;
        let age_ms = reference_ts.saturating_sub(row.ts).max(0) as f64;
        let half_life_ms = 7.0 * 24.0 * 3600.0 * 1000.0;
        let recency_decay = (0.5_f64.powf(age_ms / half_life_ms)).max(0.05);
        let raw_salience = row.salience.unwrap_or(0.0);
        let salience = if raw_salience.is_finite() {
            raw_salience.clamp(0.0, 1.0)
        } else {
            0.0
        };
        let salience_weight = 0.5 + salience;
        let pinned_boost = if is_pinned_event {
            4.0
        } else if is_decision {
            2.5
        } else {
            1.0
        };
        let score = rrf * recency_decay * salience_weight * pinned_boost * target.priority;
        scored.push((score, row));
    }
    scored.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.1.ts.cmp(&a.1.ts))
            .then_with(|| a.1.event_id.cmp(&b.1.event_id))
    });
    let candidate_count = scored.len();
    // Diversity: collapse near-identical snippets/duplicate dumps to the first
    // occurrence, marking the kept item.
    let mut collapsed: HashMap<usize, usize> = HashMap::new();
    let mut items: Vec<RankedItem> = Vec::new();
    for (_, row) in scored {
        let snippet = row.snippet(Some(query), max_snippet_chars);
        let key = normalize_for_diversity(&snippet);
        // Collapse identical/near-identical snippets and repeated outputs
        // pointing at a kept first event.
        let existing = items.iter().position(|item| {
            item.duplicate_key
                .as_deref()
                .is_some_and(|existing| existing == key)
                || snippets_similar(&item.snippet, &snippet)
                || row
                    .duplicate_of
                    .as_deref()
                    .is_some_and(|first| first == item.event_id)
        });
        if let Some(index) = existing {
            let count = collapsed.entry(index).or_insert(0);
            *count += 1;
        } else {
            items.push(RankedItem {
                event_id: row.event_id,
                ts: row.ts,
                role: row.role,
                kind: row.kind,
                snippet,
                duplicate_key: Some(key),
            });
        }
    }
    for (index, count) in collapsed {
        if let Some(item) = items.get_mut(index) {
            item.snippet = format!(
                "{} …[+{count} similar duplicate(s) collapsed]",
                item.snippet
            );
        }
    }
    for item in &mut items {
        item.duplicate_key = None;
    }
    let _ = candidate_count;
    Ok(ScopedRanking {
        items,
        fallback,
        vector_mode,
        vector_fallback_reason,
    })
}

fn insert_vector_extras(extras: &mut Map<String, Value>, ranking: &ScopedRanking) {
    if let Some(mode) = ranking.vector_mode {
        extras.insert("vector_mode".into(), json!(mode));
        if mode == "fts_fallback" {
            extras.insert("vector_fallback".into(), json!(true));
        }
        if let Some(reason) = ranking.vector_fallback_reason {
            extras.insert("vector_fallback_reason".into(), json!(reason));
        }
    }
}

fn build_recall_value(
    scope_label: &str,
    budget: u32,
    used: u64,
    items: &[RankedItem],
    truncated: bool,
    extras: &Map<String, Value>,
    overview: Option<&[Value]>,
) -> Value {
    let mut map = Map::new();
    map.insert("scope".into(), Value::String(scope_label.to_string()));
    map.insert("budget_tokens".into(), json!(budget));
    map.insert("used_tokens".into(), json!(used));
    if let Some(overview) = overview
        && !overview.is_empty()
    {
        map.insert("overview".into(), Value::Array(overview.to_vec()));
    }
    map.insert(
        "items".into(),
        Value::Array(items.iter().map(item_json).collect()),
    );
    map.insert("truncated".into(), json!(truncated));
    for (key, value) in extras {
        map.insert(key.clone(), value.clone());
    }
    Value::Object(map)
}

type SummaryNodeRow = (
    String,
    String,
    String,
    i64,
    Option<String>,
    Option<String>,
    String,
    i64,
    Option<String>,
    Option<String>,
    String,
);

async fn overview_nodes(
    pool: &DbPool,
    scope: &SessionScope,
    target: &ScopeTarget,
) -> Result<Vec<Value>, SessionMcpError> {
    let dialect = pool.dialect();
    let mut nodes: Vec<Value> = Vec::new();
    if let Some(project_id) = target.project_id.as_deref().or(scope.project_id.as_deref()) {
        let sql = format!(
            "SELECT summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at FROM summary_nodes WHERE scope_type = 'project' AND scope_id = {} ORDER BY level DESC, created_at DESC, summary_id DESC LIMIT 3",
            ph(dialect, 1)
        );
        type Row = (
            String,
            String,
            String,
            i64,
            Option<String>,
            Option<String>,
            String,
            i64,
            Option<String>,
            Option<String>,
            String,
        );
        let rows: Vec<Row> = fetch_all_tup!(pool, &sql, Row, [project_id]);
        for row in rows {
            nodes.push(json!({
                "summary_id": row.0, "scope_type": row.1, "scope_id": row.2, "level": row.3,
                "from_event_id": row.4, "to_event_id": row.5, "body": row.6,
                "token_count": row.7, "model": row.8, "prompt_hash": row.9, "created_at": row.10,
            }));
        }
    }
    let session_ids = if target.sessions.is_empty() {
        vec![scope.session_id.clone()]
    } else {
        target.sessions.clone()
    };
    if !session_ids.is_empty() {
        let placeholders = phs(dialect, session_ids.len());
        let sql = format!(
            "SELECT summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at FROM summary_nodes WHERE scope_type = 'session' AND scope_id IN ({placeholders}) AND level >= 2 ORDER BY level DESC, created_at DESC, summary_id DESC LIMIT 3"
        );
        let rows: Vec<SummaryNodeRow> = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, _>(&sql);
                for id in &session_ids {
                    q = q.bind(id);
                }
                q.fetch_all(sqlite).await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, _>(&sql);
                for id in &session_ids {
                    q = q.bind(id);
                }
                q.fetch_all(pg).await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, _>(&sql);
                for id in &session_ids {
                    q = q.bind(id);
                }
                q.fetch_all(my).await?
            }
        };
        for row in rows {
            nodes.push(json!({
                "summary_id": row.0, "scope_type": row.1, "scope_id": row.2, "level": row.3,
                "from_event_id": row.4, "to_event_id": row.5, "body": row.6,
                "token_count": row.7, "model": row.8, "prompt_hash": row.9, "created_at": row.10,
            }));
        }
    }
    Ok(nodes)
}

async fn ensure_summary_nodes(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
) -> Result<(), SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'session' AND scope_id = {}",
        ph(dialect, 1)
    );
    let count: i64 = fetch_scalar_tup!(pool, &sql, i64, [session_id]);
    if count == 0 {
        let _ = rebuild_summary_nodes(pool, session_id, cfg).await?;
    }
    Ok(())
}

async fn pack_recall_response(
    ranked: &ScopedRanking,
    scope_label: &str,
    budget: u32,
    extras: &Map<String, Value>,
    overview: Option<Vec<Value>>,
) -> Result<Value, SessionMcpError> {
    let budget_usize = budget as usize;
    let minimal = build_recall_value(scope_label, budget, budget as u64, &[], true, extras, None);
    let min_est = estimate_json_tokens(&minimal);
    if min_est > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the recall response envelope (minimum {min_est})"
        )));
    }
    let mut packed: Vec<RankedItem> = Vec::new();
    let mut used_overview: Vec<Value> = Vec::new();

    // Reserve overview first (only passed when budget is large). Fit checks
    // use `used_tokens = budget` to be conservative about JSON digit width.
    if let Some(nodes) = overview {
        for node in nodes {
            let mut candidate = used_overview.clone();
            candidate.push(node.clone());
            let value = build_recall_value(
                scope_label,
                budget,
                budget as u64,
                &packed,
                true,
                extras,
                Some(&candidate),
            );
            if estimate_json_tokens(&value) <= budget_usize {
                used_overview.push(node);
            } else {
                break;
            }
        }
    }
    let overview_slice = if used_overview.is_empty() {
        None
    } else {
        Some(used_overview.as_slice())
    };
    let mut truncated = false;
    for item in &ranked.items {
        let mut candidate = packed.clone();
        candidate.push(item.clone());
        let more = candidate.len() < ranked.items.len();
        let value = build_recall_value(
            scope_label,
            budget,
            budget as u64,
            &candidate,
            more || truncated,
            extras,
            overview_slice,
        );
        if estimate_json_tokens(&value) <= budget_usize {
            packed.push(item.clone());
        } else {
            truncated = true;
            break;
        }
    }
    if packed.len() < ranked.items.len() {
        truncated = true;
    }
    let mut used = 0u64;
    for _ in 0..8 {
        let value = build_recall_value(
            scope_label,
            budget,
            used,
            &packed,
            truncated,
            extras,
            overview_slice,
        );
        let est = estimate_json_tokens(&value) as u64;
        if est <= budget as u64 {
            if est == used {
                break;
            }
            used = est;
        } else if !packed.is_empty() {
            packed.pop();
            truncated = true;
        } else {
            return Err(SessionMcpError::invalid(format!(
                "budget_tokens {budget} is too small for the recall response envelope"
            )));
        }
    }
    let final_value = build_recall_value(
        scope_label,
        budget,
        used,
        &packed,
        truncated,
        extras,
        overview_slice,
    );
    let final_est = estimate_json_tokens(&final_value) as u64;
    if final_est > budget as u64 {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the recall response envelope"
        )));
    }
    Ok(final_value)
}

pub async fn session_recall(
    pool: &DbPool,
    scope: &SessionScope,
    req: RecallRequest,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    session_recall_with_retriever(pool, scope, req, cfg, None).await
}

pub async fn session_recall_with_retriever(
    pool: &DbPool,
    scope: &SessionScope,
    req: RecallRequest,
    cfg: &SessionToolsConfig,
    retriever: Option<&dyn SemanticRetriever>,
) -> Result<Value, SessionMcpError> {
    let requested = req
        .budget_tokens
        .unwrap_or(cfg.default_recall_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = cfg.effective_budget(requested);
    let requested_scope = match req.scope.as_deref() {
        Some(raw) => ScopeKind::parse(Some(raw))?,
        None => {
            if scope.agent_kind == "subagent" {
                ScopeKind::Subtree
            } else {
                ScopeKind::Session
            }
        }
    };

    let mut extras = Map::new();
    let (ranking, mut scope_label, mut scope_extended, suggestion) = match requested_scope {
        ScopeKind::Auto => {
            let target = resolve_target(pool, scope, ScopeKind::Session, None).await?;
            let session_rank = rank_scope(
                pool,
                &target,
                &req,
                cfg,
                cfg.max_snippet_chars as usize,
                retriever,
            )
            .await?;
            let session_hits = session_rank.items.len();
            let project_available = scope.project_id.is_some();
            if session_hits < cfg.auto_project_fallback_min_hits as usize && project_available {
                let ptarget = resolve_target(pool, scope, ScopeKind::Project, None).await?;
                let project_rank = rank_scope(
                    pool,
                    &ptarget,
                    &req,
                    cfg,
                    cfg.max_snippet_chars as usize,
                    retriever,
                )
                .await?;
                let mut extras_local = Map::new();
                extras_local.insert("fallback".into(), json!(project_rank.fallback));
                extras_local.insert("scope_extended".into(), json!(true));
                extras_local.insert("requested_scope".into(), json!("auto"));
                insert_vector_extras(&mut extras_local, &project_rank);
                extras_local.insert(
                    "suggestion".into(),
                    json!("few session hits; project fallback applied"),
                );
                let overview = if budget >= 10_000 {
                    let nodes = overview_nodes(pool, scope, &ptarget)
                        .await
                        .unwrap_or_default();
                    (!nodes.is_empty()).then_some(nodes)
                } else {
                    None
                };
                return pack_recall_response(
                    &project_rank,
                    "project",
                    budget,
                    &extras_local,
                    overview,
                )
                .await;
            }
            extras.insert("fallback".into(), json!(session_rank.fallback));
            extras.insert("scope_extended".into(), json!(false));
            extras.insert("requested_scope".into(), json!("auto"));
            insert_vector_extras(&mut extras, &session_rank);
            if project_available {
                extras.insert(
                    "suggestion".into(),
                    json!("scope=project is available if session results are insufficient"),
                );
            }
            (session_rank, "session".to_string(), false, true)
        }
        kind => {
            let target = resolve_target(pool, scope, kind, None).await?;
            let ranking = rank_scope(
                pool,
                &target,
                &req,
                cfg,
                cfg.max_snippet_chars as usize,
                retriever,
            )
            .await?;
            extras.insert("fallback".into(), json!(ranking.fallback));
            insert_vector_extras(&mut extras, &ranking);
            if matches!(kind, ScopeKind::Project | ScopeKind::Global) {
                extras.insert("scope_extended".into(), json!(true));
                extras.insert("outside_session_scope".into(), json!(true));
            } else {
                extras.insert("scope_extended".into(), json!(false));
            }
            (
                ranking,
                kind.as_str().to_string(),
                kind == ScopeKind::Project,
                false,
            )
        }
    };
    let _ = (scope_extended, suggestion);

    let mut overview = None;
    if budget >= 10_000 {
        let target = resolve_target(pool, scope, ScopeKind::Session, None)
            .await
            .ok();
        if let Some(target) = target
            && let Ok(nodes) = overview_nodes(pool, scope, &target).await
            && !nodes.is_empty()
        {
            overview = Some(nodes);
        }
    }
    // Lazy deterministic summary nodes so the overview path is populated.
    if overview.is_none() && budget >= 10_000 {
        let _ = ensure_summary_nodes(pool, &scope.session_id, cfg).await;
        if let Ok(target) = resolve_target(pool, scope, ScopeKind::Session, None).await
            && let Ok(nodes) = overview_nodes(pool, scope, &target).await
            && !nodes.is_empty()
        {
            overview = Some(nodes);
        }
    }
    let _ = &mut scope_label;
    let _ = &mut scope_extended;
    pack_recall_response(&ranking, &scope_label, budget, &extras, overview).await
}

pub async fn project_recall(
    pool: &DbPool,
    scope: Option<&SessionScope>,
    project_id: Option<&str>,
    req: RecallRequest,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    project_recall_with_retriever(pool, scope, project_id, req, cfg, None).await
}

pub async fn project_recall_with_retriever(
    pool: &DbPool,
    scope: Option<&SessionScope>,
    project_id: Option<&str>,
    req: RecallRequest,
    cfg: &SessionToolsConfig,
    retriever: Option<&dyn SemanticRetriever>,
) -> Result<Value, SessionMcpError> {
    let requested = req
        .budget_tokens
        .unwrap_or(cfg.default_recall_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = cfg.effective_budget(requested);
    let project_id = match (scope, project_id) {
        (Some(scope), Some(requested_project)) => {
            let bound = scope.project_id.as_deref().ok_or_else(|| {
                SessionMcpError::Forbidden("session has no project binding".to_string())
            })?;
            if requested_project != bound {
                return Err(SessionMcpError::Forbidden(
                    "project_id is outside the session project binding".to_string(),
                ));
            }
            requested_project.to_string()
        }
        (Some(scope), None) => scope.project_id.clone().ok_or_else(|| {
            SessionMcpError::invalid("project_id is required (session has no project binding)")
        })?,
        (None, Some(project_id)) => {
            if project_id.trim().is_empty() {
                return Err(SessionMcpError::invalid("project_id must not be empty"));
            }
            project_id.to_string()
        }
        (None, None) => {
            return Err(SessionMcpError::invalid(
                "project_id is required for a non-session token",
            ));
        }
    };
    // Verify project exists.
    let dialect = pool.dialect();
    let p_sql = format!(
        "SELECT COUNT(*) FROM projects WHERE project_id = {}",
        ph(dialect, 1)
    );
    let exists: i64 = fetch_scalar_tup!(pool, &p_sql, i64, [&project_id]);
    if exists == 0 {
        return Err(SessionMcpError::not_found(format!(
            "project not found: {project_id}"
        )));
    }
    let target = ScopeTarget {
        chats: Some(
            project_chats(pool, &project_id)
                .await?
                .into_iter()
                .collect(),
        ),
        project_id: Some(project_id.clone()),
        priority: 0.6,
        sessions: project_sessions(pool, &project_id).await?,
    };
    let ranking = rank_scope(
        pool,
        &target,
        &req,
        cfg,
        cfg.max_snippet_chars as usize,
        retriever,
    )
    .await?;
    let mut extras = Map::new();
    extras.insert("scope_extended".into(), json!(true));
    extras.insert("outside_session_scope".into(), json!(true));
    extras.insert("project_id".into(), json!(project_id));
    extras.insert("explicit_project_scope".into(), json!(true));
    extras.insert("fallback".into(), json!(ranking.fallback));
    insert_vector_extras(&mut extras, &ranking);
    let mut overview = None;
    if budget >= 10_000 {
        if let Some(scope) = scope {
            if let Ok(nodes) = overview_nodes(pool, scope, &target).await
                && !nodes.is_empty()
            {
                overview = Some(nodes);
            }
        } else if let Ok(nodes) = project_overview_nodes(pool, &project_id).await
            && !nodes.is_empty()
        {
            overview = Some(nodes);
        }
    }
    pack_recall_response(&ranking, "project", budget, &extras, overview).await
}

async fn project_overview_nodes(
    pool: &DbPool,
    project_id: &str,
) -> Result<Vec<Value>, SessionMcpError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at FROM summary_nodes WHERE scope_type = 'project' AND scope_id = {} ORDER BY level DESC, created_at DESC, summary_id DESC LIMIT 3",
        ph(dialect, 1)
    );
    type Row = (
        String,
        String,
        String,
        i64,
        Option<String>,
        Option<String>,
        String,
        i64,
        Option<String>,
        Option<String>,
        String,
    );
    let rows: Vec<Row> = fetch_all_tup!(pool, &sql, Row, [project_id]);
    Ok(rows
        .into_iter()
        .map(|row| {
            json!({
                "summary_id": row.0, "scope_type": row.1, "scope_id": row.2, "level": row.3,
                "from_event_id": row.4, "to_event_id": row.5, "body": row.6,
                "token_count": row.7, "model": row.8, "prompt_hash": row.9, "created_at": row.10,
            })
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Timeline / expand
// ---------------------------------------------------------------------------

pub fn parse_simple_cursor(cursor: &str) -> Result<(i64, String), SessionMcpError> {
    let cursor = cursor.trim();
    let (ts, id) = cursor
        .split_once(':')
        .ok_or_else(|| SessionMcpError::invalid("cursor must be '<ts>:<event_id>'"))?;
    let ts = ts
        .trim()
        .parse::<i64>()
        .map_err(|_| SessionMcpError::invalid("invalid cursor timestamp"))?;
    let id = id.trim();
    if id.is_empty() {
        return Err(SessionMcpError::invalid("cursor id must not be empty"));
    }
    Ok((ts, id.to_string()))
}

#[derive(Debug, Clone, Default)]
pub struct TimelineRequest {
    pub cursor: Option<String>,
    pub limit: Option<i64>,
    pub budget_tokens: Option<u32>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
}

pub async fn session_timeline(
    pool: &DbPool,
    scope: &SessionScope,
    req: TimelineRequest,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let requested = req
        .budget_tokens
        .unwrap_or(cfg.default_timeline_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = cfg.effective_budget(requested);
    let limit = req
        .limit
        .unwrap_or(50)
        .clamp(1, cfg.timeline_max_items as i64);
    let cursor = req.cursor.as_deref().map(parse_simple_cursor).transpose()?;
    let dialect = pool.dialect();
    let (from_ts, to_ts) = (req.from_ts, req.to_ts);
    let cursor_ts = cursor.as_ref().map(|c| c.0);
    let cursor_id = cursor.as_ref().map(|c| c.1.as_str());
    let sql = format!(
        "SELECT {MSG_COLUMNS} FROM messages WHERE chat_id = {} AND NOT is_deleted AND ({} IS NULL OR origin_server_ts >= {}) AND ({} IS NULL OR origin_server_ts <= {}) AND ({} IS NULL OR origin_server_ts > {} OR (origin_server_ts = {} AND event_id > {})) ORDER BY origin_server_ts ASC, event_id ASC LIMIT {}",
        ph(dialect, 1),
        ph(dialect, 2),
        ph(dialect, 3),
        ph(dialect, 4),
        ph(dialect, 5),
        ph(dialect, 6),
        ph(dialect, 7),
        ph(dialect, 8),
        ph(dialect, 9),
        ph(dialect, 10),
    );
    let rows: Vec<MsgTuple> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_as::<_, MsgTuple>(&sql)
                .bind(&scope.chat_id)
                .bind(from_ts)
                .bind(from_ts)
                .bind(to_ts)
                .bind(to_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_id)
                .bind(limit + 1)
                .fetch_all(sqlite)
                .await?
        }
        DbPool::Postgres(pg) => {
            sqlx::query_as::<_, MsgTuple>(&sql)
                .bind(&scope.chat_id)
                .bind(from_ts)
                .bind(from_ts)
                .bind(to_ts)
                .bind(to_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_id)
                .bind(limit + 1)
                .fetch_all(pg)
                .await?
        }
        DbPool::MySql(my) => {
            sqlx::query_as::<_, MsgTuple>(&sql)
                .bind(&scope.chat_id)
                .bind(from_ts)
                .bind(from_ts)
                .bind(to_ts)
                .bind(to_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_ts)
                .bind(cursor_id)
                .bind(limit + 1)
                .fetch_all(my)
                .await?
        }
    };
    let has_more_rows = rows.len() > limit as usize;
    let rows: Vec<MessageRow> = rows
        .into_iter()
        .take(limit as usize)
        .map(msg_from_tuple)
        .collect();
    let budget_usize = budget as usize;
    let make_value =
        |items: &[RankedItem], used: u64, truncated: bool, next_cursor: Option<String>| {
            let mut map = Map::new();
            map.insert("scope".into(), json!("session"));
            map.insert("budget_tokens".into(), json!(budget));
            map.insert("used_tokens".into(), json!(used));
            map.insert(
                "items".into(),
                Value::Array(items.iter().map(item_json).collect()),
            );
            map.insert("truncated".into(), json!(truncated));
            if let Some(next) = next_cursor {
                map.insert("next_cursor".into(), json!(next));
            }
            Value::Object(map)
        };
    let minimal = make_value(&[], budget as u64, true, Some("0:0".to_string()));
    let min_est = estimate_json_tokens(&minimal);
    if min_est > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the timeline response envelope (minimum {min_est})"
        )));
    }
    let mut items: Vec<RankedItem> = Vec::new();
    let mut truncated = has_more_rows;
    for row in rows {
        let item = RankedItem {
            event_id: row.event_id.clone(),
            ts: row.ts,
            role: row.role.clone(),
            kind: row.kind.clone(),
            snippet: row.snippet(None, cfg.max_snippet_chars as usize),
            duplicate_key: None,
        };
        let mut candidate = items.clone();
        candidate.push(item.clone());
        let next_cursor = candidate
            .last()
            .map(|last| format!("{}:{}", last.ts, last.event_id));
        let more_after = has_more_rows || candidate.len() < limit as usize;
        let value = make_value(&candidate, budget as u64, more_after, next_cursor);
        if estimate_json_tokens(&value) <= budget_usize {
            items.push(item);
        } else {
            truncated = true;
            break;
        }
    }
    if has_more_rows {
        truncated = true;
    }
    let mut next_cursor = if truncated && !items.is_empty() {
        items
            .last()
            .map(|last| format!("{}:{}", last.ts, last.event_id))
    } else {
        None
    };
    let mut used = 0u64;
    for _ in 0..8 {
        let value = make_value(&items, used, truncated, next_cursor.clone());
        let est = estimate_json_tokens(&value) as u64;
        if est <= budget as u64 {
            if est == used {
                break;
            }
            used = est;
        } else if !items.is_empty() {
            items.pop();
            truncated = true;
            next_cursor = if truncated && !items.is_empty() {
                items
                    .last()
                    .map(|last| format!("{}:{}", last.ts, last.event_id))
            } else {
                None
            };
        } else if next_cursor.is_some() {
            next_cursor = None;
        } else {
            return Err(SessionMcpError::invalid(format!(
                "budget_tokens {budget} is too small for the timeline response envelope"
            )));
        }
    }
    let final_cursor = if truncated && !items.is_empty() {
        items
            .last()
            .map(|last| format!("{}:{}", last.ts, last.event_id))
    } else {
        None
    };
    let value = make_value(&items, used, truncated, final_cursor);
    if estimate_json_tokens(&value) > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the timeline response envelope"
        )));
    }
    Ok(value)
}

pub struct ExpandRequest {
    pub event_id: String,
    pub before: Option<i64>,
    pub after: Option<i64>,
    pub budget_tokens: Option<u32>,
}

async fn context_window_rows(
    pool: &DbPool,
    chat_id: &str,
    anchor_ts: i64,
    anchor_id: &str,
    before: i64,
    after: i64,
) -> Result<(Vec<MessageRow>, Option<MessageRow>, Vec<MessageRow>), SessionMcpError> {
    let dialect = pool.dialect();
    let before_rows: Vec<MsgTuple> = if before == 0 {
        Vec::new()
    } else {
        let sql = format!(
            "SELECT {MSG_COLUMNS} FROM messages WHERE chat_id = {} AND NOT is_deleted AND (origin_server_ts < {} OR (origin_server_ts = {} AND event_id < {})) ORDER BY origin_server_ts DESC, event_id DESC LIMIT {}",
            ph(dialect, 1),
            ph(dialect, 2),
            ph(dialect, 3),
            ph(dialect, 4),
            ph(dialect, 5),
        );
        fetch_all_tup!(
            pool,
            &sql,
            MsgTuple,
            [chat_id, anchor_ts, anchor_ts, anchor_id, before]
        )
    };
    let mut before_rows: Vec<MessageRow> = before_rows.into_iter().map(msg_from_tuple).collect();
    before_rows.reverse();
    let anchor = fetch_message_by_id(pool, anchor_id).await?;
    let after_rows: Vec<MsgTuple> = if after == 0 {
        Vec::new()
    } else {
        let sql = format!(
            "SELECT {MSG_COLUMNS} FROM messages WHERE chat_id = {} AND NOT is_deleted AND (origin_server_ts > {} OR (origin_server_ts = {} AND event_id > {})) ORDER BY origin_server_ts ASC, event_id ASC LIMIT {}",
            ph(dialect, 1),
            ph(dialect, 2),
            ph(dialect, 3),
            ph(dialect, 4),
            ph(dialect, 5),
        );
        fetch_all_tup!(
            pool,
            &sql,
            MsgTuple,
            [chat_id, anchor_ts, anchor_ts, anchor_id, after]
        )
    };
    let after_rows: Vec<MessageRow> = after_rows.into_iter().map(msg_from_tuple).collect();
    Ok((before_rows, anchor, after_rows))
}

pub async fn session_expand(
    pool: &DbPool,
    scope: &SessionScope,
    req: ExpandRequest,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let requested = req
        .budget_tokens
        .unwrap_or(cfg.default_expand_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = cfg.effective_budget(requested);
    let max_side = cfg.expand_max_before_after as i64;
    let before = req.before.unwrap_or(3).clamp(0, max_side);
    let after = req.after.unwrap_or(3).clamp(0, max_side);
    let anchor = fetch_message_by_id(pool, req.event_id.trim())
        .await?
        .filter(|row| !row.is_deleted)
        .ok_or_else(|| {
            SessionMcpError::not_found(format!("message not found: {}", req.event_id))
        })?;
    if anchor.chat_id != scope.chat_id {
        return Err(SessionMcpError::not_found(format!(
            "message not found in this session: {}",
            req.event_id
        )));
    }
    let (before_rows, _, after_rows) = context_window_rows(
        pool,
        &scope.chat_id,
        anchor.ts,
        &anchor.event_id,
        before,
        after,
    )
    .await?;
    let max_chars = cfg.max_expand_snippet_chars as usize;
    let to_item = |row: &MessageRow| RankedItem {
        event_id: row.event_id.clone(),
        ts: row.ts,
        role: row.role.clone(),
        kind: row.kind.clone(),
        snippet: row.snippet(None, max_chars),
        duplicate_key: None,
    };
    let anchor_item = to_item(&anchor);
    let before_items: Vec<RankedItem> = before_rows.iter().map(to_item).collect();
    let after_items: Vec<RankedItem> = after_rows.iter().map(to_item).collect();
    let total = 1 + before_items.len() + after_items.len();

    // Pick by proximity (anchor first, then alternating nearest neighbours),
    // then emit chosen items chronologically.
    let budget_usize = budget as usize;
    let make_value = |items: &[RankedItem], used: u64, truncated: bool| {
        json!({
            "scope": "session",
            "anchor_event_id": anchor.event_id,
            "budget_tokens": budget,
            "used_tokens": used,
            "items": items.iter().map(item_json).collect::<Vec<_>>(),
            "truncated": truncated,
        })
    };
    let minimal = make_value(&[], budget as u64, true);
    let min_est = estimate_json_tokens(&minimal);
    if min_est > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the expand response envelope (minimum {min_est})"
        )));
    }
    let mut chosen: Vec<(usize, RankedItem)> = Vec::new(); // (chronological order key, item)
    let anchor_key = before_items.len();
    let mut truncated = false;
    let candidate_anchor = vec![anchor_item.clone()];
    let value = make_value(&candidate_anchor, budget as u64, total > 1);
    if estimate_json_tokens(&value) <= budget_usize {
        chosen.push((anchor_key, anchor_item.clone()));
    }
    let mut distance = 0usize;
    while chosen.len() < total {
        distance += 1;
        let mut added = false;
        if distance <= before_items.len() {
            let key = anchor_key - distance;
            let item = before_items[key].clone();
            let mut trial = chosen.clone();
            trial.push((key, item.clone()));
            trial.sort_by_key(|(key, _)| *key);
            let items: Vec<RankedItem> = trial.iter().map(|(_, item)| item.clone()).collect();
            let more = total > trial.len();
            let value = make_value(&items, budget as u64, more || truncated);
            if estimate_json_tokens(&value) <= budget_usize {
                chosen.push((key, item));
                added = true;
            } else {
                truncated = true;
                break;
            }
        }
        if distance <= after_items.len() {
            let key = anchor_key + distance;
            let item = after_items[distance - 1].clone();
            let mut trial = chosen.clone();
            trial.push((key, item.clone()));
            trial.sort_by_key(|(key, _)| *key);
            let items: Vec<RankedItem> = trial.iter().map(|(_, item)| item.clone()).collect();
            let more = total > trial.len();
            let value = make_value(&items, budget as u64, more || truncated);
            if estimate_json_tokens(&value) <= budget_usize {
                chosen.push((key, item));
                added = true;
            } else {
                truncated = true;
                break;
            }
        }
        if !added {
            break;
        }
    }
    chosen.sort_by_key(|(key, _)| *key);
    let mut items: Vec<RankedItem> = chosen.into_iter().map(|(_, item)| item).collect();
    if items.len() < total {
        truncated = true;
    }
    let mut used = 0u64;
    for _ in 0..8 {
        let value = make_value(&items, used, truncated);
        let est = estimate_json_tokens(&value) as u64;
        if est <= budget as u64 {
            if est == used {
                break;
            }
            used = est;
        } else if !items.is_empty() {
            items.pop();
            truncated = true;
        } else {
            return Err(SessionMcpError::invalid(format!(
                "budget_tokens {budget} is too small for the expand response envelope"
            )));
        }
    }
    let value = make_value(&items, used, truncated);
    if estimate_json_tokens(&value) > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the expand response envelope"
        )));
    }
    Ok(value)
}

// ---------------------------------------------------------------------------
// Project brief
// ---------------------------------------------------------------------------

pub async fn project_brief(
    pool: &DbPool,
    scope: Option<&SessionScope>,
    project_id: Option<&str>,
    budget_tokens: Option<u32>,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let requested = budget_tokens.unwrap_or(cfg.default_project_brief_budget_tokens);
    if requested == 0 {
        return Err(SessionMcpError::invalid(
            "budget_tokens must be greater than zero",
        ));
    }
    if requested < MIN_BUDGET_TOKENS {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens must be at least {MIN_BUDGET_TOKENS}"
        )));
    }
    let budget = cfg
        .effective_budget(requested)
        .min(cfg.harness_mcp_output_cap.max(1));
    let (project_id, outside_session_scope) = match (scope, project_id) {
        (Some(scope), Some(requested_project)) => {
            let bound = scope.project_id.as_deref().ok_or_else(|| {
                SessionMcpError::Forbidden("session has no project binding".to_string())
            })?;
            if requested_project != bound {
                return Err(SessionMcpError::Forbidden(
                    "project_id is outside the session project binding".to_string(),
                ));
            }
            (requested_project.to_string(), false)
        }
        (Some(scope), None) => (
            scope.project_id.clone().ok_or_else(|| {
                SessionMcpError::invalid("project_id is required (session has no project binding)")
            })?,
            false,
        ),
        (None, Some(project_id)) => {
            if project_id.trim().is_empty() {
                return Err(SessionMcpError::invalid("project_id must not be empty"));
            }
            (project_id.to_string(), true)
        }
        (None, None) => {
            return Err(SessionMcpError::invalid(
                "project_id is required for a non-session token",
            ));
        }
    };
    let dialect = pool.dialect();
    let project_sql = format!(
        "SELECT name, description, status FROM projects WHERE project_id = {}",
        ph(dialect, 1)
    );
    let project: Option<(String, Option<String>, String)> = fetch_optional_tup!(
        pool,
        &project_sql,
        (String, Option<String>, String),
        [&project_id]
    );
    let Some((name, description, status)) = project else {
        return Err(SessionMcpError::not_found(format!(
            "project not found: {project_id}"
        )));
    };

    let sessions = project_sessions(pool, &project_id).await?;
    let notes = active_notes_for_sessions(pool, &sessions).await?;
    let mut goal_lines: Vec<String> = Vec::new();
    let goal = description
        .as_deref()
        .map(clean_line)
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| name.clone());
    goal_lines.push(format!("- {goal} [project:{project_id}]"));
    goal_lines.push(format!("- status: {status} [project:{project_id}]"));

    let mut decision_lines: Vec<String> = Vec::new();
    let mut task_lines: Vec<String> = Vec::new();
    let mut fact_lines: Vec<String> = Vec::new();
    let mut change_lines: Vec<String> = Vec::new();
    let mut references: Vec<String> = vec![format!("project:{project_id}")];
    for (session_id, note) in &notes {
        let line = format!("{} [session:{session_id}]", note_line(note));
        match note.kind.as_str() {
            "decision" | "constraint" => {
                decision_lines.push(line);
                references.push(format!("note:{}", note.note_id));
            }
            "todo" | "open_question" | "question" => {
                task_lines.push(line);
                references.push(format!("note:{}", note.note_id));
            }
            _ => {}
        }
    }
    // Current tasks from session_state.
    if !sessions.is_empty() {
        let placeholders = phs(dialect, sessions.len());
        let sql = format!(
            "SELECT session_id, current_task FROM session_state WHERE current_task IS NOT NULL AND current_task <> '' AND session_id IN ({placeholders}) ORDER BY updated_at DESC LIMIT 10"
        );
        let rows: Vec<(String, Option<String>)> = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, (String, Option<String>)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(sqlite).await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, (String, Option<String>)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(pg).await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, (String, Option<String>)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(my).await?
            }
        };
        for (session_id, task) in rows {
            if let Some(task) = task
                .map(|value| clean_line(&value))
                .filter(|v| !v.is_empty())
            {
                task_lines.push(format!("- {task} [session_state:{session_id}]"));
                references.push(format!("session_state:{session_id}"));
            }
        }
    }
    // Important facts from the optional knowledge_extractor plugin (task 27).
    // When the plugin is absent, disabled or uninstalled the table is not
    // queried and summary nodes / the empty placeholder remain as before.
    if crate::knowledge::knowledge_plugin_active(pool).await {
        let sql = format!(
            "SELECT fact_id, kind, fact_text, summary, event_id FROM knowledge_extractor_facts WHERE project_id = {} ORDER BY created_at DESC, fact_id ASC LIMIT 5",
            ph(dialect, 1)
        );
        let rows: Vec<(String, String, String, Option<String>, String)> = fetch_all_tup!(
            pool,
            &sql,
            (String, String, String, Option<String>, String),
            [&project_id]
        );
        for (fact_id, kind, fact_text, summary, event_id) in rows {
            let body = summary
                .as_deref()
                .map(clean_line)
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| clean_line(&fact_text));
            if !body.is_empty() {
                fact_lines.push(format!(
                    "- [{}] {} [fact:{}] [event:{}]",
                    kind,
                    truncate_chars(&body, 400),
                    fact_id,
                    event_id
                ));
                references.push(format!("fact:{fact_id}"));
                references.push(format!("event:{event_id}"));
            }
        }
    }
    // Summary nodes (project + session level) become important facts and
    // recent changes.
    if let Ok(nodes) = project_overview_nodes(pool, &project_id).await {
        for node in nodes {
            let summary_id = node
                .get("summary_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let body = node
                .get("body")
                .and_then(Value::as_str)
                .map(clean_line)
                .unwrap_or_default();
            if !body.is_empty() {
                fact_lines.push(format!(
                    "- {} [summary:{summary_id}]",
                    truncate_chars(&body, 500)
                ));
                references.push(format!("summary:{summary_id}"));
            }
        }
    }
    if !sessions.is_empty() {
        let placeholders = phs(dialect, sessions.len());
        let sql = format!(
            "SELECT summary_id, body FROM summary_nodes WHERE scope_type = 'session' AND scope_id IN ({placeholders}) AND level >= 2 ORDER BY created_at DESC, summary_id DESC LIMIT 5"
        );
        let rows: Vec<(String, String)> = match pool {
            DbPool::Sqlite(sqlite) => {
                let mut q = sqlx::query_as::<_, (String, String)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(sqlite).await?
            }
            DbPool::Postgres(pg) => {
                let mut q = sqlx::query_as::<_, (String, String)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(pg).await?
            }
            DbPool::MySql(my) => {
                let mut q = sqlx::query_as::<_, (String, String)>(&sql);
                for s in &sessions {
                    q = q.bind(s);
                }
                q.fetch_all(my).await?
            }
        };
        for (summary_id, body) in rows {
            let body = clean_line(&body);
            if !body.is_empty() {
                fact_lines.push(format!(
                    "- {} [summary:{summary_id}]",
                    truncate_chars(&body, 400)
                ));
                references.push(format!("summary:{summary_id}"));
            }
        }
    }
    // Last changes from non-deleted project messages.
    let recent_sql = format!(
        "SELECT m.event_id, m.origin_server_ts, m.sender_id, COALESCE(NULLIF(m.normalized_body,''), m.text_body) FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id WHERE pc.project_id = {} AND NOT m.is_deleted ORDER BY m.origin_server_ts DESC, m.event_id DESC LIMIT 5",
        ph(dialect, 1)
    );
    let recent_rows: Vec<(String, i64, Option<String>, Option<String>)> = fetch_all_tup!(
        pool,
        &recent_sql,
        (String, i64, Option<String>, Option<String>),
        [&project_id]
    );
    for (event_id, ts, sender, body) in recent_rows {
        let snippet = truncate_chars(&clean_line(body.as_deref().unwrap_or("")), 240);
        change_lines.push(format!(
            "- [{}] {}: {} [event:{}]",
            ts,
            sender.unwrap_or_else(|| "unknown".into()),
            snippet,
            event_id
        ));
        references.push(format!("event:{event_id}"));
    }
    for (title, lines) in [
        ("Цель проекта", &mut goal_lines),
        ("Архитектурные решения", &mut decision_lines),
        ("Активные задачи", &mut task_lines),
        ("Важные факты", &mut fact_lines),
        ("Последние изменения", &mut change_lines),
    ] {
        if lines.is_empty() {
            lines.push("- (нет)".to_string());
        }
        let _ = title;
    }
    references.sort();
    references.dedup();
    let budget_usize = budget as usize;
    let make_md = |refs: &[String], trim_sections: bool| {
        let mut md = format!("# Project brief: {name}\n");
        for (title, lines) in [
            ("Цель проекта", &goal_lines),
            ("Архитектурные решения", &decision_lines),
            ("Активные задачи", &task_lines),
            ("Важные факты", &fact_lines),
            ("Последние изменения", &change_lines),
        ] {
            md.push_str(&format!("\n## {title}\n"));
            for line in lines {
                md.push_str(line);
                md.push('\n');
            }
        }
        md.push_str("\n## Ссылки на источники\n");
        if trim_sections {
            md.push_str("…[truncated to budget]\n");
        } else {
            let refs_line = refs.iter().take(20).cloned().collect::<Vec<_>>().join(", ");
            md.push_str(&format!("- {refs_line}\n"));
        }
        md
    };
    let project_id_for_make = project_id.clone();
    let make_value = |text: &str, refs: &[String], used: u64, truncated: bool| {
        json!({
            "project_id": project_id_for_make,
            "scope": "project",
            "budget_tokens": budget,
            "used_tokens": used,
            "brief_md": text,
            "references": refs,
            "truncated": truncated,
            "outside_session_scope": outside_session_scope,
        })
    };
    let minimal = make_value("", &[], budget as u64, true);
    let min_est = estimate_json_tokens(&minimal);
    if min_est > budget_usize {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the project_brief response envelope (minimum {min_est})"
        )));
    }
    // Account references in the budget: pack them greedily alongside the
    // envelope, leaving the remainder for brief_md.
    let mut packed_references: Vec<String> = Vec::new();
    let mut references_truncated = false;
    for reference in &references {
        let mut candidate = packed_references.clone();
        candidate.push(reference.clone());
        let value = make_value("", &candidate, budget as u64, true);
        if estimate_json_tokens(&value) <= budget_usize {
            packed_references.push(reference.clone());
        } else {
            references_truncated = true;
            break;
        }
    }
    let initial_md = make_md(&packed_references, references_truncated);
    let refs_for_fit = packed_references.clone();
    let (text, used, text_truncated) = text_response_fit(
        |text, used, truncated| make_value(text, &refs_for_fit, used, truncated),
        budget,
        &initial_md,
    )?;
    let truncated = references_truncated || text_truncated;
    let value = make_value(&text, &packed_references, used, truncated);
    let final_est = estimate_json_tokens(&value) as u64;
    if final_est > budget as u64 {
        return Err(SessionMcpError::invalid(format!(
            "budget_tokens {budget} is too small for the project_brief response envelope"
        )));
    }
    Ok(value)
}

// ---------------------------------------------------------------------------
// Hierarchical summary nodes (message -> window(30-50) -> session -> project)
// ---------------------------------------------------------------------------

fn summary_id(prefix: &str, parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prefix.as_bytes());
    for part in parts {
        hasher.update(b":");
        hasher.update(part.as_bytes());
    }
    format!("{prefix}_{}", hex::encode(hasher.finalize()))
}

fn prompt_hash_for(body: &str, event_ids: &[String]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(body.as_bytes());
    for id in event_ids {
        hasher.update(b"|");
        hasher.update(id.as_bytes());
    }
    hex::encode(hasher.finalize())
}

async fn upsert_summary_node(
    pool: &DbPool,
    row: &SummaryInsert<'_>,
) -> Result<(), SessionMcpError> {
    let dialect = pool.dialect();
    let conflict = match dialect {
        Dialect::MySql => {
            "ON DUPLICATE KEY UPDATE from_event_id = VALUES(from_event_id), to_event_id = VALUES(to_event_id), body = VALUES(body), token_count = VALUES(token_count), model = VALUES(model), prompt_hash = VALUES(prompt_hash), created_at = VALUES(created_at)"
        }
        _ => {
            "ON CONFLICT (summary_id) DO UPDATE SET from_event_id = excluded.from_event_id, to_event_id = excluded.to_event_id, body = excluded.body, token_count = excluded.token_count, model = excluded.model, prompt_hash = excluded.prompt_hash, created_at = excluded.created_at"
        }
    };
    let sql = format!(
        "INSERT INTO summary_nodes (summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at) VALUES ({}) {conflict}",
        phs(dialect, 11)
    );
    execute_tup!(
        pool,
        &sql,
        [
            row.summary_id,
            row.scope_type,
            row.scope_id,
            row.level,
            row.from_event_id,
            row.to_event_id,
            row.body,
            row.token_count,
            row.model,
            row.prompt_hash,
            row.created_at
        ]
    );
    Ok(())
}

struct SummaryInsert<'a> {
    summary_id: &'a str,
    scope_type: &'a str,
    scope_id: &'a str,
    level: i64,
    from_event_id: Option<&'a str>,
    to_event_id: Option<&'a str>,
    body: &'a str,
    token_count: i64,
    model: Option<&'a str>,
    prompt_hash: &'a str,
    created_at: &'a str,
}

/// Optional AI queue context passed through the lifecycle (compaction,
/// checkpoint, tailer fallback). Compiled without the `ai` feature as an
/// empty marker so callers do not need cfg-gated signatures; `trigger_*`
/// falls back to the deterministic builder when no ready queue is present.
#[derive(Clone)]
pub struct SummaryAiContext {
    #[cfg(feature = "ai")]
    pub queue: std::sync::Arc<crate::ai_queue::AiQueue>,
    pub plugins_dir: std::path::PathBuf,
}

impl SummaryAiContext {
    #[cfg(feature = "ai")]
    pub fn new(
        queue: std::sync::Arc<crate::ai_queue::AiQueue>,
        plugins_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self {
            queue,
            plugins_dir: plugins_dir.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryTrigger {
    AiEnqueued(usize),
    Deterministic(usize),
}

#[derive(Debug, Clone)]
pub struct SummaryTarget {
    pub summary_id: String,
    pub scope_type: String,
    pub scope_id: String,
    pub level: i64,
    pub from_event_id: Option<String>,
    pub to_event_id: Option<String>,
    pub deterministic_body: String,
    pub prompt_hash: String,
    pub events: Vec<Value>,
}

fn summary_event_json(row: &MessageRow, max_chars: usize) -> Value {
    json!({
        "event_id": row.event_id,
        "origin_server_ts": row.ts,
        "ts": row.ts,
        "role": row.role,
        "kind": row.kind,
        "text": row.snippet(None, max_chars),
    })
}

async fn collect_summary_targets(
    pool: &DbPool,
    session: &AgentSession,
    cfg: &SessionToolsConfig,
) -> Result<Vec<SummaryTarget>, SessionMcpError> {
    let dialect = pool.dialect();
    let estimator = HeuristicTokenEstimator::new();
    let window_size = cfg.summary_window_messages.max(2) as i64;
    let mut targets: Vec<SummaryTarget> = Vec::new();
    let mut first_event_id: Option<String> = None;
    let mut last_event_id: Option<String> = None;
    let mut window_bodies: Vec<String> = Vec::new();
    let mut all_window_events: Vec<Value> = Vec::new();
    let mut offset = 0i64;
    loop {
        let sql = format!(
            "SELECT {MSG_COLUMNS} FROM messages WHERE chat_id = {} AND NOT is_deleted ORDER BY origin_server_ts ASC, event_id ASC LIMIT {} OFFSET {}",
            ph(dialect, 1),
            ph(dialect, 2),
            ph(dialect, 3)
        );
        let rows: Vec<MsgTuple> = fetch_all_tup!(
            pool,
            &sql,
            MsgTuple,
            [&session.chat_id, window_size, offset]
        );
        if rows.is_empty() {
            break;
        }
        let page_len = rows.len() as i64;
        let rows: Vec<MessageRow> = rows.into_iter().map(msg_from_tuple).collect();
        let from_id = rows.first().map(|row| row.event_id.clone());
        let to_id = rows.last().map(|row| row.event_id.clone());
        if first_event_id.is_none() {
            first_event_id = from_id.clone();
        }
        last_event_id = to_id.clone();
        let event_ids: Vec<String> = rows.iter().map(|row| row.event_id.clone()).collect();
        let mut meaningful: Vec<&MessageRow> = rows
            .iter()
            .filter(|row| !row.body.trim().is_empty())
            .collect();
        meaningful.sort_by_key(|row| {
            let priority = match (row.role.as_str(), row.kind.as_str()) {
                ("assistant", "decision") | (_, "decision") => 0,
                ("user", _) => 1,
                _ => 2,
            };
            (priority, row.ts, row.event_id.clone())
        });
        let mut body = String::new();
        for row in meaningful.iter().take(5) {
            let snippet = row.snippet(None, 220);
            if snippet.is_empty() {
                continue;
            }
            body.push_str(&format!(
                "- [event:{}] {}/{}: {}\n",
                row.event_id, row.role, row.kind, snippet
            ));
        }
        if body.trim().is_empty() {
            body = format!(
                "- window without textual content (events {}..{})\n",
                offset + 1,
                offset + page_len
            );
        }
        let from_ref = from_id.as_deref().unwrap_or("");
        let to_ref = to_id.as_deref().unwrap_or("");
        let id = summary_id(
            "snw",
            &[&session.session_id, from_ref, to_ref, &offset.to_string()],
        );
        let hash = prompt_hash_for(&body, &event_ids);
        let mut events: Vec<Value> = rows
            .iter()
            .filter(|row| !row.body.trim().is_empty())
            .take(20)
            .map(|row| summary_event_json(row, 500))
            .collect();
        if events.is_empty() {
            events.push(json!({
                "event_id": from_id.clone().unwrap_or_else(|| id.clone()),
                "origin_server_ts": rows.first().map(|row| row.ts).unwrap_or(0),
                "role": "system",
                "kind": "window",
                "text": body.trim(),
            }));
        }
        all_window_events.extend(events.iter().take(6).cloned());
        window_bodies.push(body.clone());
        targets.push(SummaryTarget {
            summary_id: id,
            scope_type: "session".to_string(),
            scope_id: session.session_id.clone(),
            level: 1,
            from_event_id: from_id.clone(),
            to_event_id: to_id.clone(),
            deterministic_body: body,
            prompt_hash: hash,
            events,
        });
        offset += page_len;
        if page_len < window_size {
            break;
        }
    }

    // session node (level 2)
    let notes = active_notes(pool, &session.session_id).await?;
    let mut session_body = String::new();
    let mut session_events: Vec<Value> = Vec::new();
    let task_sql = format!(
        "SELECT current_task FROM session_state WHERE session_id = {}",
        ph(dialect, 1)
    );
    let task: Option<(Option<String>,)> =
        fetch_optional_tup!(pool, &task_sql, (Option<String>,), [&session.session_id]);
    if let Some(task) = task
        .and_then(|row| row.0)
        .map(|value| clean_line(&value))
        .filter(|value| !value.is_empty())
    {
        session_body.push_str(&format!(
            "- task: {task} [session_state:{}]\n",
            session.session_id
        ));
        session_events.push(json!({
            "event_id": format!("state:task:{}", session.session_id),
            "origin_server_ts": 0,
            "role": "system",
            "kind": "task",
            "text": task,
        }));
    }
    for note in notes.iter().take(12) {
        session_body.push_str(&format!("{}\n", note_line(note)));
        session_events.push(json!({
            "event_id": format!("note:{}", note.note_id),
            "origin_server_ts": 0,
            "role": "system",
            "kind": note.kind,
            "text": note.body,
        }));
    }
    let comp_sql = format!(
        "SELECT compaction_id, summary_text FROM compaction_events WHERE session_id = {} ORDER BY created_at DESC, compaction_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let comp_row: Option<(String, String)> =
        fetch_optional_tup!(pool, &comp_sql, (String, String), [&session.session_id]);
    if let Some((comp_id, summary)) = comp_row
        && !summary.trim().is_empty()
    {
        session_body.push_str(&format!(
            "- compaction: {} [compaction:{comp_id}]\n",
            truncate_chars(&clean_line(&summary), 500)
        ));
        session_events.push(json!({
            "event_id": format!("compaction:{comp_id}"),
            "origin_server_ts": 0,
            "role": "system",
            "kind": "compaction",
            "text": truncate_chars(&clean_line(&summary), 1000),
        }));
    }
    for window in window_bodies.iter().take(3) {
        for line in window.lines().take(2) {
            session_body.push_str(&format!("- window: {line}\n"));
        }
    }
    if session_body.trim().is_empty() {
        session_body = "- (no session content yet)\n".to_string();
    }
    for event in all_window_events.into_iter().take(15) {
        session_events.push(event);
    }
    if session_events.is_empty() {
        session_events.push(json!({
            "event_id": format!("session:{}", session.session_id),
            "origin_server_ts": 0,
            "role": "system",
            "kind": "session",
            "text": session_body.trim(),
        }));
    }
    let session_id_ref = first_event_id.as_deref().unwrap_or("");
    let session_to_ref = last_event_id.as_deref().unwrap_or("");
    let session_summary_id = summary_id(
        "sns",
        &[&session.session_id, session_id_ref, session_to_ref],
    );
    let session_hash = prompt_hash_for(&session_body, &[]);
    targets.push(SummaryTarget {
        summary_id: session_summary_id,
        scope_type: "session".to_string(),
        scope_id: session.session_id.clone(),
        level: 2,
        from_event_id: first_event_id.clone(),
        to_event_id: last_event_id.clone(),
        deterministic_body: session_body,
        prompt_hash: session_hash,
        events: session_events,
    });

    // project node (level 3)
    if let Some(project_id) = session.project_id.as_deref() {
        let sessions = project_sessions(pool, project_id).await?;
        let notes = active_notes_for_sessions(pool, &sessions).await?;
        let mut project_body = String::new();
        let mut project_events: Vec<Value> = Vec::new();
        for (note_session_id, note) in notes.iter().filter(|(_, n)| n.pinned).take(8) {
            project_body.push_str(&format!(
                "- [session:{note_session_id}] {}\n",
                note_line(note)
            ));
            project_events.push(json!({
                "event_id": format!("note:{}", note.note_id),
                "origin_server_ts": 0,
                "role": "system",
                "kind": note.kind,
                "text": note.body,
            }));
        }
        if !sessions.is_empty() {
            let placeholders = phs(dialect, sessions.len());
            let sql = format!(
                "SELECT summary_id, scope_id, body FROM summary_nodes WHERE scope_type = 'session' AND scope_id IN ({placeholders}) AND level = 2 ORDER BY created_at DESC, summary_id DESC LIMIT 8"
            );
            let rows: Vec<(String, String, String)> = match pool {
                DbPool::Sqlite(sqlite) => {
                    let mut q = sqlx::query_as::<_, (String, String, String)>(&sql);
                    for s in &sessions {
                        q = q.bind(s);
                    }
                    q.fetch_all(sqlite).await?
                }
                DbPool::Postgres(pg) => {
                    let mut q = sqlx::query_as::<_, (String, String, String)>(&sql);
                    for s in &sessions {
                        q = q.bind(s);
                    }
                    q.fetch_all(pg).await?
                }
                DbPool::MySql(my) => {
                    let mut q = sqlx::query_as::<_, (String, String, String)>(&sql);
                    for s in &sessions {
                        q = q.bind(s);
                    }
                    q.fetch_all(my).await?
                }
            };
            for (summary_id_value, scope_id_value, body) in rows {
                let first_line = body.lines().next().unwrap_or("").trim();
                if !first_line.is_empty() {
                    project_body.push_str(&format!(
                        "- [session:{scope_id_value}] {} [summary:{summary_id_value}]\n",
                        truncate_chars(first_line.trim_start_matches("- "), 300)
                    ));
                    project_events.push(json!({
                        "event_id": format!("summary:{summary_id_value}"),
                        "origin_server_ts": 0,
                        "role": "system",
                        "kind": "session_summary",
                        "text": truncate_chars(&clean_line(&body), 800),
                    }));
                }
            }
        }
        if project_body.trim().is_empty() {
            project_body = format!("- project {project_id}: no session summaries yet\n");
        }
        if project_events.is_empty() {
            project_events.push(json!({
                "event_id": format!("project:{project_id}"),
                "origin_server_ts": 0,
                "role": "system",
                "kind": "project",
                "text": project_body.trim(),
            }));
        }
        let project_summary_id = summary_id("snp", &[project_id]);
        let hash = prompt_hash_for(&project_body, &[]);
        targets.push(SummaryTarget {
            summary_id: project_summary_id,
            scope_type: "project".to_string(),
            scope_id: project_id.to_string(),
            level: 3,
            from_event_id: None,
            to_event_id: None,
            deterministic_body: project_body,
            prompt_hash: hash,
            events: project_events,
        });
    }
    let _ = estimator;
    Ok(targets)
}

/// Deterministic hierarchical summary builder (`model = NULL`): window nodes
/// (30-50 messages; configurable), a session node, and a project node for the
/// session's project. Derived only: raw `events`/`messages` are never replaced
/// or modified. Idempotent upserts with provenance (`from/to_event_id`,
/// `prompt_hash`).
pub async fn rebuild_summary_nodes(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
) -> Result<usize, SessionMcpError> {
    let session = load_session(pool, session_id).await?;
    let dialect = pool.dialect();
    let estimator = HeuristicTokenEstimator::new();
    let now = now_iso();
    let targets = collect_summary_targets(pool, &session, cfg).await?;

    let del_sql = format!(
        "DELETE FROM summary_nodes WHERE scope_type = 'session' AND scope_id = {}",
        ph(dialect, 1)
    );
    execute_tup!(pool, &del_sql, [session_id]);
    if let Some(project_id) = session.project_id.as_deref() {
        let del_project = format!(
            "DELETE FROM summary_nodes WHERE scope_type = 'project' AND scope_id = {} AND level = 3",
            ph(dialect, 1)
        );
        execute_tup!(pool, &del_project, [project_id]);
    }
    let mut inserted = 0usize;
    for target in &targets {
        let token_count = estimator.estimate(&target.deterministic_body) as i64;
        upsert_summary_node(
            pool,
            &SummaryInsert {
                summary_id: &target.summary_id,
                scope_type: &target.scope_type,
                scope_id: &target.scope_id,
                level: target.level,
                from_event_id: target.from_event_id.as_deref(),
                to_event_id: target.to_event_id.as_deref(),
                body: &target.deterministic_body,
                token_count,
                model: None,
                prompt_hash: &target.prompt_hash,
                created_at: &now,
            },
        )
        .await?;
        inserted += 1;
    }
    Ok(inserted)
}

#[cfg(feature = "ai")]
fn ai_summary_payload(session: &AgentSession, target: &SummaryTarget) -> Value {
    let first_ts = target
        .events
        .first()
        .and_then(|event| event.get("origin_server_ts"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let mut items = Vec::with_capacity(target.events.len() + 1);
    items.push(json!({
        "event_id": target
            .from_event_id
            .clone()
            .unwrap_or_else(|| target.summary_id.clone()),
        "origin_server_ts": first_ts,
        "ts": first_ts,
        "role": "system",
        "kind": "summary_target",
        "text": format!(
            "Summarize these session events into one concise summary node (scope={} level={}).",
            target.scope_type, target.level
        ),
        "summary_target": {
            "summary_id": target.summary_id,
            "scope_type": target.scope_type,
            "scope_id": target.scope_id,
            "level": target.level,
            "from_event_id": target.from_event_id,
            "to_event_id": target.to_event_id,
            "session_id": session.session_id,
        },
        "chat": {
            "chat_id": session.chat_id,
            "type": "session",
        },
        "project": session.project_id,
    }));
    for event in &target.events {
        let mut item = event.clone();
        if let Value::Object(map) = &mut item {
            map.insert(
                "chat".to_string(),
                json!({"chat_id": session.chat_id, "type": "session"}),
            );
            map.insert("project".to_string(), json!(session.project_id));
        }
        items.push(item);
    }
    Value::Array(items)
}

/// Validate a model summary response. Invalid JSON/shape returns an error so
/// the AI queue retries and eventually fails the task without touching any
/// existing summary node.
pub fn validate_ai_summary_response(response: &Value) -> Result<String, String> {
    let Some(object) = response.as_object() else {
        return Err("summary response must be a JSON object".to_string());
    };
    let Some(summary) = object.get("summary").and_then(Value::as_str) else {
        return Err("summary response requires a string field 'summary'".to_string());
    };
    let summary = summary.trim();
    if summary.is_empty() {
        return Err("summary response 'summary' must not be empty".to_string());
    }
    if summary.chars().count() > 16_000 {
        return Err("summary response 'summary' exceeds 16000 characters".to_string());
    }
    Ok(summary.to_string())
}

/// Trigger summary_nodes rebuild: AI queue when AI is enabled/ready (feature
/// `ai`, client configured, ai.enabled=true), otherwise deterministic
/// (`model=NULL`). Enqueue errors fall back to deterministic with a warning.
pub async fn trigger_summary_rebuild(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
    ai: Option<&SummaryAiContext>,
) -> Result<SummaryTrigger, SessionMcpError> {
    #[cfg(feature = "ai")]
    if let Some(context) = ai
        && context.queue.is_ready()
    {
        match enqueue_ai_summaries_for_session(pool, session_id, cfg, context).await {
            Ok(count) if count > 0 => return Ok(SummaryTrigger::AiEnqueued(count)),
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    plugin = "core",
                    module = "session_mcp",
                    session_id = %session_id,
                    error = %error,
                    "AI summary enqueue failed; falling back to deterministic summary_nodes"
                );
            }
        }
    }
    let _ = ai;
    let count = rebuild_summary_nodes(pool, session_id, cfg).await?;
    Ok(SummaryTrigger::Deterministic(count))
}

#[cfg(feature = "ai")]
async fn enqueue_ai_summaries_for_session(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
    context: &SummaryAiContext,
) -> Result<usize, SessionMcpError> {
    let session = load_session(pool, session_id).await?;
    let targets = collect_summary_targets(pool, &session, cfg).await?;
    if targets.is_empty() {
        return Ok(0);
    }
    let plugin_root = context.plugins_dir.join("ai_summarizer");
    let descriptor = crate::plugins::load_manifest(&plugin_root).map_err(|error| {
        SessionMcpError::invalid(format!(
            "failed to load ai_summarizer manifest for AI summary: {error}"
        ))
    })?;
    let mut enqueued = 0usize;
    for target in &targets {
        let payload = ai_summary_payload(&session, target);
        let outcome =
            enqueue_ai_summary(&context.queue, &descriptor, "summarize", &session, payload)
                .await
                .map_err(|error| {
                    SessionMcpError::invalid(format!("AI summary enqueue failed: {error}"))
                })?;
        let _ = outcome;
        enqueued += 1;
    }
    Ok(enqueued)
}

/// Spawn a background brief + summary rebuild (used after compaction markers,
/// including tailer fallback compactions) with explicit config/AI context.
pub fn spawn_background_rebuild_with_context(
    pool: DbPool,
    session_id: String,
    cfg: SessionToolsConfig,
    ai: Option<SummaryAiContext>,
) {
    tokio::spawn(async move {
        // Do not race an in-progress transcript scan on SQLite: scan_once
        // holds SCAN_LOCK while writing events/cursors, and a concurrent
        // deferred-write transaction can fail with SQLITE_BUSY_SNAPSHOT.
        // Waiting for the scan to finish keeps the rebuild asynchronous
        // relative to the request while avoiding SQLite writer contention.
        let _scan_guard = crate::tailer::SCAN_LOCK.lock().await;
        if let Err(error) = rebuild_brief_with_summary(&pool, &session_id, None, &cfg).await {
            tracing::warn!(
                plugin = "core",
                module = "session_mcp",
                session_id = %session_id,
                error = %error,
                "background brief rebuild failed"
            );
        }
        if let Err(error) = trigger_summary_rebuild(&pool, &session_id, &cfg, ai.as_ref()).await {
            tracing::warn!(
                plugin = "core",
                module = "session_mcp",
                session_id = %session_id,
                error = %error,
                "background summary_nodes rebuild failed"
            );
        }
    });
}

/// Spawn a deterministic background brief + summary rebuild with defaults.
pub fn spawn_background_rebuild(pool: DbPool, session_id: String) {
    spawn_background_rebuild_with_context(pool, session_id, SessionToolsConfig::default(), None);
}

/// AI queue enqueue helper for summary nodes (task 13). Uses the `summarize`
/// preprocessor in batch mode (`prepared_batch` for a full event batch array)
/// with an immediately-due single batch task and a per-target hook carrying
/// the trusted summary target.
#[cfg(feature = "ai")]
pub async fn enqueue_ai_summary(
    queue: &crate::ai_queue::AiQueue,
    descriptor: &crate::plugins::PluginDescriptor,
    preprocessor: &str,
    session: &AgentSession,
    payload: Value,
) -> Result<crate::ai_queue::EnqueueOutcome, crate::ai_queue::AiQueueError> {
    let prepared = payload.is_array();
    let summary_id = payload
        .as_array()
        .and_then(|items| items.iter().find_map(|item| item.get("summary_target")))
        .or_else(|| payload.get("summary_target"))
        .and_then(|target| target.get("summary_id"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let hook = match summary_id {
        Some(id) => format!("session.summary:{id}"),
        None => "session.summary".to_string(),
    };
    let opts = crate::plugin_api::EnqueueOpts {
        priority: Some(20),
        model: None,
        chat_id: Some(session.chat_id.clone()),
        project_id: session.project_id.clone(),
        extra: Some(json!({
            "mode": "batch",
            "prepared_batch": prepared,
            "batch": {"max_messages": 1, "max_window_seconds": 0},
            "session_id": session.session_id,
        })),
        hook: Some(hook),
        schema: None,
    };
    queue
        .enqueue_for_plugin(
            descriptor,
            preprocessor,
            payload,
            opts,
            Some(session.chat_id.clone()),
            session.project_id.clone(),
        )
        .await
}

// ---------------------------------------------------------------------------
// Leases (P2 stretch): minimal TTL lease API over session_leases.
// ---------------------------------------------------------------------------

pub async fn list_gaps_for_tests(
    pool: &DbPool,
    session_id: &str,
) -> Result<Vec<Value>, SessionMcpError> {
    let compactions = crate::session_protocol::list_compactions(pool, session_id)
        .await
        .map_err(|error| SessionMcpError::invalid(error.to_string()))?;
    Ok(compactions
        .into_iter()
        .filter(|row| row.get("gap").and_then(Value::as_bool).unwrap_or(false))
        .collect())
}

/// Ensure a session note/checkpoint brief rebuild utility is available to
/// tests without touching MCP transport.
pub async fn ensure_brief_for_session(
    pool: &DbPool,
    session_id: &str,
    cfg: &SessionToolsConfig,
) -> Result<BriefRebuild, SessionMcpError> {
    rebuild_brief(pool, session_id, cfg).await
}

// ---------------------------------------------------------------------------
// Checkpoint resume
// ---------------------------------------------------------------------------

pub async fn session_resume(
    pool: &DbPool,
    scope: &SessionScope,
    checkpoint_id: Option<&str>,
    cfg: &SessionToolsConfig,
) -> Result<Value, SessionMcpError> {
    let dialect = pool.dialect();
    type Row = (
        String,
        Option<String>,
        String,
        Option<String>,
        String,
        Option<i64>,
        String,
    );
    let checkpoint_id = checkpoint_id
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let row: Option<Row> = if let Some(checkpoint_id) = checkpoint_id {
        let sql = format!(
            "SELECT checkpoint_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at FROM session_checkpoints WHERE checkpoint_id = {} AND session_id = {}",
            ph(dialect, 1),
            ph(dialect, 2)
        );
        fetch_optional_tup!(pool, &sql, Row, [checkpoint_id, &scope.session_id])
    } else {
        let sql = format!(
            "SELECT checkpoint_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at FROM session_checkpoints WHERE session_id = {} ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1",
            ph(dialect, 1)
        );
        fetch_optional_tup!(pool, &sql, Row, [&scope.session_id])
    };
    let Some((checkpoint_id, parent, trigger_kind, covered_to, state_raw, tokens, created_at)) =
        row
    else {
        return Err(SessionMcpError::not_found(
            "no checkpoint found in this session",
        ));
    };
    let state_json = serde_json::from_str::<Value>(&state_raw)
        .unwrap_or_else(|_| Value::String(state_raw.clone()));
    let label = state_json
        .get("label")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let brief = session_brief(pool, scope, Some(cfg.default_brief_budget_tokens), cfg).await?;
    Ok(json!({
        "session_id": scope.session_id,
        "checkpoint": {
            "checkpoint_id": checkpoint_id,
            "parent_checkpoint_id": parent,
            "trigger_kind": trigger_kind,
            "label": label,
            "covered_to_event_id": covered_to,
            "state_json": state_json,
            "token_estimate": tokens,
            "created_at": created_at,
        },
        "brief": brief,
        "note": "wrapper/hooks should inject after compaction; the agent can also call session_brief() + session_recall()",
    }))
}
