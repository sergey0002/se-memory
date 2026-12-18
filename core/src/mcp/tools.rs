//! Read-only MCP core tools v1 (spec §15, task 15).
//!
//! Tool parameters validate and clamp limits; responses are compact JSON
//! without duplicates or envelopes beyond the pagination cursor. Deleted
//! messages are never returned and attachments carry only metadata.

use std::collections::{BTreeMap, HashSet, VecDeque};

use rmcp::schemars::{self, JsonSchema};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value, json};

use crate::db::DbPool;
use crate::mcp::store::{
    self, AttachmentRecord, BackfillJob, ChatSummary, ProjectSummary, SourceSummary,
};
use crate::repo::{Message, RepoError, Repository, SearchFilters, SearchProvider, snippet};
use crate::semantic::{
    self, MAX_SEMANTIC_K, SemanticError, SemanticRetriever, SemanticSearchRequest,
};

/// Hard caps enforced by the MCP layer (values above are clamped, not errors).
pub const MAX_CHATS: i64 = 50;
pub const MAX_MESSAGES: i64 = 100;
pub const MAX_HITS: i64 = 50;
pub const MAX_CONTEXT: i64 = 50;
pub const MAX_THREAD: i64 = 100;
pub const MAX_PARTICIPANTS: i64 = 100;
pub const MAX_TOP_CHATS: i64 = 10;

const DEFAULT_FIELDS: &[&str] = &[
    "id",
    "chat",
    "ts",
    "sender",
    "text",
    "reply_to",
    "attachments",
];
const SUPPORTED_FIELDS: &[&str] = &[
    "id",
    "chat",
    "ts",
    "sender",
    "text",
    "reply_to",
    "attachments",
    "thread",
    "type",
    "edited",
    "provenance",
    "project",
];

#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    #[error("{0}")]
    InvalidParams(String),
    #[error("{0}")]
    NotFound(String),
    #[error("database error: {0}")]
    Db(#[from] RepoError),
    #[error(transparent)]
    Semantic(#[from] SemanticError),
}

impl ToolError {
    fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidParams(message.into())
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::NotFound(message.into())
    }
}

fn deserialize_opt_fields<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(values)) => {
            let mut fields = Vec::with_capacity(values.len());
            for value in values {
                let field = value.as_str().ok_or_else(|| {
                    serde::de::Error::custom("fields array entries must be strings")
                })?;
                fields.push(field.to_string());
            }
            Ok(Some(fields))
        }
        Some(Value::String(text)) => Ok(Some(
            text.split([',', ' ', '\t', '\n'])
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(ToString::to_string)
                .collect(),
        )),
        Some(_) => Err(serde::de::Error::custom(
            "fields must be an array of strings or a comma-separated string",
        )),
    }
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ListProjectsParams {
    /// Optional project status filter (e.g. active, archived).
    #[serde(default)]
    pub status: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ListSourcesParams {
    /// Optional project filter via project_sources.
    #[serde(default)]
    pub project_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ListChatsParams {
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub source_id: Option<String>,
    /// Chat type filter: private|group|channel|session|issue|thread.
    #[serde(default, rename = "type", alias = "chat_type")]
    pub chat_type: Option<String>,
    /// Opaque cursor from the previous page: "<origin_server_ts>:<chat_id>".
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page size; values above 50 are clamped to 50.
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct GetMessagesParams {
    #[serde(default)]
    pub chat_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default, alias = "from")]
    pub from_ts: Option<i64>,
    #[serde(default, alias = "to")]
    pub to_ts: Option<i64>,
    #[serde(default)]
    pub sender_id: Option<String>,
    /// Opaque cursor from the previous page: "<origin_server_ts>:<event_id>".
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page size; values above 100 are clamped to 100.
    #[serde(default)]
    pub limit: Option<i64>,
    /// Optional projected fields (array or comma-separated string).
    #[serde(default, deserialize_with = "deserialize_opt_fields")]
    #[schemars(with = "Option<Vec<String>>")]
    pub fields: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SearchMessagesParams {
    /// Search query (FTS on every backend; LIKE fallback when FTS is unavailable).
    #[schemars(description = "Text query to search for")]
    pub query: String,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub chat_id: Option<String>,
    #[serde(default, alias = "from_ts")]
    pub from: Option<i64>,
    #[serde(default, alias = "to_ts")]
    pub to: Option<i64>,
    /// Maximum hits; values above 50 are clamped to 50.
    #[serde(default)]
    pub limit: Option<i64>,
}

/// `semantic_search` parameters (task 24, spec §14/§15): hybrid FTS+vector
/// search with normalized RRF ranking; `k` is clamped to 1..=20.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SemanticSearchParams {
    /// Search query (normalized: lowercase, ё→е, stop words removed).
    pub query: String,
    /// Optional project filter (authoritative via project_chats).
    #[serde(default)]
    pub project_id: Option<String>,
    /// Optional chat filter.
    #[serde(default)]
    pub chat_id: Option<String>,
    /// Maximum hits; values above 20 are clamped to 20 (default 10).
    #[serde(default)]
    pub k: Option<i64>,
    /// Explicitly disable/enable the vector participant; when omitted vectors
    /// are used if the configured module/retriever is available and falls back
    /// to FTS otherwise.
    #[serde(default)]
    pub use_vectors: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct GetContextParams {
    /// Event ID of the anchor message.
    pub event_id: String,
    /// Optional project filter; the anchor chat must be linked to this project.
    #[serde(default)]
    pub project_id: Option<String>,
    /// Messages before the anchor; values above 50 are clamped to 50.
    #[serde(default)]
    pub before: Option<i64>,
    /// Messages after the anchor; values above 50 are clamped to 50.
    #[serde(default)]
    pub after: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct GetThreadParams {
    /// Event ID of a message in the thread.
    pub event_id: String,
    /// Optional project filter; the anchor chat must be linked to this project.
    #[serde(default)]
    pub project_id: Option<String>,
    /// Total result limit; values above 100 are clamped to 100.
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct GetCoverageParams {
    #[serde(default)]
    pub source_id: Option<String>,
    #[serde(default)]
    pub chat_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ListParticipantsParams {
    pub chat_id: String,
    /// Optional project filter; requires the chat to be linked to this project.
    #[serde(default)]
    pub project_id: Option<String>,
    /// Page size; values above 100 are clamped to 100.
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct GetChatInfoParams {
    pub chat_id: String,
    /// Optional project filter; the chat must be linked to this project.
    #[serde(default)]
    pub project_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct GetProjectStatsParams {
    /// Project ID to aggregate.
    pub project_id: String,
    /// Inclusive lower bound for message origin_server_ts (ms).
    #[serde(default, alias = "from_ts")]
    pub from: Option<i64>,
    /// Inclusive upper bound for message origin_server_ts (ms).
    #[serde(default, alias = "to_ts")]
    pub to: Option<i64>,
}

// ---------------------------------------------------------------------------
// Session memory tools parameters (task 20)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionBriefParams {
    /// Token budget; clamped to the configured brief cap (1500-2500 target).
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    /// Ignored hint; scope always comes from the server binding token.
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionRecallParams {
    /// Natural-language or keyword query over the session archive.
    pub query: String,
    /// Token budget; default 6000, clamped to min(requested, 25000).
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    /// session|subtree|project|global|auto (default session; subtree for subagents).
    #[serde(default)]
    pub scope: Option<String>,
    /// Optional kind/role filter (e.g. ["decision", "user", "tool_result"]).
    #[serde(default)]
    pub kinds: Option<Vec<String>>,
    #[serde(default, alias = "from")]
    pub from_ts: Option<i64>,
    #[serde(default, alias = "to")]
    pub to_ts: Option<i64>,
    /// Enable the hybrid vector participant (falls back to FTS with marker).
    #[serde(default)]
    pub use_vectors: Option<bool>,
    /// Ignored hint; scope always comes from the server binding token.
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionTimelineParams {
    /// Cursor from the previous page: "<ts>:<event_id>".
    #[serde(default)]
    pub cursor: Option<String>,
    /// Max messages in the page (clamped to the configured limit, default 50).
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    #[serde(default, alias = "from")]
    pub from_ts: Option<i64>,
    #[serde(default, alias = "to")]
    pub to_ts: Option<i64>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionExpandParams {
    /// Event ID of the hit to expand (must belong to the bound session).
    pub event_id: String,
    /// Messages before the anchor; clamped to 0..20 (default 3).
    #[serde(default)]
    pub before: Option<i64>,
    /// Messages after the anchor; clamped to 0..20 (default 3).
    #[serde(default)]
    pub after: Option<i64>,
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionNoteParams {
    /// Note body; append-only, stored in the bound session only.
    pub text: String,
    /// decision|constraint|todo|artifact|warning.
    #[serde(default)]
    pub kind: Option<String>,
    /// Optional event IDs from this session corroborating the note.
    #[serde(default, alias = "evidence")]
    pub evidence_event_ids: Option<Vec<String>>,
    /// Optional earlier note_id superseded by this note.
    #[serde(default)]
    pub supersedes: Option<String>,
    /// Pin into the deterministic brief (default true for decision/constraint).
    #[serde(default)]
    pub pinned: Option<bool>,
    /// agent|hook|user|plugin (default agent).
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionCheckpointParams {
    #[serde(default)]
    pub label: Option<String>,
    /// Agent-supplied state: task/plan/active_files/decisions/
    /// rejected_hypotheses/pending_actions/artifacts.
    #[serde(default)]
    pub state: Option<Value>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionResumeParams {
    /// Optional checkpoint id; defaults to the latest checkpoint of this session.
    #[serde(default)]
    pub checkpoint_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SessionStatusParams {
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ProjectRecallParams {
    /// Project id; with a session-bound token it must match the session project.
    #[serde(default)]
    pub project_id: Option<String>,
    pub query: String,
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    #[serde(default)]
    pub kinds: Option<Vec<String>>,
    #[serde(default, alias = "from")]
    pub from_ts: Option<i64>,
    #[serde(default, alias = "to")]
    pub to_ts: Option<i64>,
    /// Enable the hybrid vector participant (falls back to FTS with marker).
    #[serde(default)]
    pub use_vectors: Option<bool>,
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ProjectBriefParams {
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub budget_tokens: Option<u32>,
    #[serde(default)]
    pub session_id: Option<String>,
}

pub fn clamp_limit(limit: Option<i64>, default: i64, max: i64) -> i64 {
    limit.unwrap_or(default).clamp(1, max)
}

pub fn format_cursor(ts: i64, id: &str) -> String {
    format!("{ts}:{id}")
}

pub fn parse_cursor(cursor: &str) -> Result<(i64, String), ToolError> {
    let cursor = cursor.trim();
    if cursor.starts_with('{')
        && let Ok(Value::Object(object)) = serde_json::from_str::<Value>(cursor)
    {
        let ts = object
            .get("ts")
            .or_else(|| object.get("origin_server_ts"))
            .and_then(Value::as_i64)
            .ok_or_else(|| ToolError::invalid("cursor JSON needs numeric ts"))?;
        let id = object
            .get("id")
            .or_else(|| object.get("event_id"))
            .or_else(|| object.get("chat_id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ToolError::invalid("cursor JSON needs string id"))?;
        return Ok((ts, id.to_string()));
    }
    if let Some((ts, id)) = cursor.split_once(':') {
        let ts = ts
            .trim()
            .parse::<i64>()
            .map_err(|_| ToolError::invalid(format!("invalid cursor timestamp in '{cursor}'")))?;
        let id = id.trim();
        if id.is_empty() {
            return Err(ToolError::invalid("cursor id must not be empty"));
        }
        return Ok((ts, id.to_string()));
    }
    Err(ToolError::invalid(format!(
        "invalid cursor '{cursor}': expected '<origin_server_ts>:<id>'"
    )))
}

fn parse_fields(fields: Option<&[String]>) -> Result<Vec<&'static str>, ToolError> {
    let Some(requested) = fields else {
        return Ok(DEFAULT_FIELDS.to_vec());
    };
    if requested.is_empty() {
        return Err(ToolError::invalid("fields must not be empty"));
    }
    let mut selected = Vec::new();
    for field in requested {
        let canonical = SUPPORTED_FIELDS
            .iter()
            .copied()
            .find(|supported| *supported == field)
            .ok_or_else(|| {
                ToolError::invalid(format!(
                    "unknown field '{field}'; supported fields: {}",
                    SUPPORTED_FIELDS.join(", ")
                ))
            })?;
        if !selected.contains(&canonical) {
            selected.push(canonical);
        }
    }
    Ok(selected)
}

fn attachment_json(record: AttachmentRecord) -> Value {
    json!({
        "id": record.attachment_id,
        "sha256": record.sha256,
        "filename": record.filename,
        "role": record.role,
        "mime": record.mime_type,
        "size": record.size_bytes,
    })
}

async fn message_json(
    pool: &DbPool,
    message: &Message,
    fields: &[&'static str],
) -> Result<Value, ToolError> {
    let mut object = Map::new();
    for field in fields {
        let value = match *field {
            "id" => Value::String(message.event_id.clone()),
            "chat" => Value::String(message.chat_id.clone()),
            "ts" => json!(message.origin_server_ts),
            "sender" => json!(message.sender_id),
            "text" => json!(message.text_body),
            "reply_to" => json!(message.reply_to_event_id),
            "attachments" => {
                let records = store::attachments_for_event(pool, &message.event_id).await?;
                Value::Array(records.into_iter().map(attachment_json).collect())
            }
            "thread" => json!(message.thread_root_id),
            "type" => Value::String(message.msg_type.clone()),
            "edited" => json!(message.is_edited),
            "provenance" => Value::String(message.provenance.clone()),
            "project" => json!(message.project_id),
            _ => Value::Null,
        };
        object.insert((*field).to_string(), value);
    }
    Ok(Value::Object(object))
}

fn project_json(project: ProjectSummary) -> Value {
    json!({
        "id": project.id,
        "name": project.name,
        "status": project.status,
        "counts": {
            "chats": project.chats,
            "sources": project.sources,
            "messages": project.messages,
        },
    })
}

fn source_json(source: SourceSummary) -> Value {
    json!({
        "id": source.id,
        "type": source.source_type,
        "name": source.display_name,
        "coverage": {
            "chats": source.chats,
            "cursors": source.cursors,
            "jobs": source.jobs,
        },
    })
}

fn chat_json(chat: ChatSummary) -> Value {
    json!({
        "id": chat.id,
        "source": chat.source_id,
        "title": chat.title,
        "type": chat.chat_type,
        "last_ts": chat.last_activity_ts,
        "msg_count": chat.msg_count,
    })
}

fn job_json(job: BackfillJob) -> Value {
    let stats = match job.stats {
        Some(raw) => serde_json::from_str::<Value>(&raw).unwrap_or(Value::String(raw)),
        None => Value::Null,
    };
    json!({
        "id": job.job_id,
        "source": job.source_id,
        "chat": job.chat_id,
        "status": job.status,
        "from_ts": job.from_ts,
        "to_ts": job.to_ts,
        "cursor": job.cursor,
        "stats": stats,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    })
}

pub async fn list_projects(pool: &DbPool, params: ListProjectsParams) -> Result<Value, ToolError> {
    let projects = store::list_projects(pool, params.status.as_deref()).await?;
    Ok(Value::Array(
        projects.into_iter().map(project_json).collect(),
    ))
}

pub async fn list_sources(pool: &DbPool, params: ListSourcesParams) -> Result<Value, ToolError> {
    let sources = store::list_sources(pool, params.project_id.as_deref()).await?;
    Ok(Value::Array(sources.into_iter().map(source_json).collect()))
}

pub async fn list_chats(pool: &DbPool, params: ListChatsParams) -> Result<Value, ToolError> {
    let limit = clamp_limit(params.limit, MAX_CHATS, MAX_CHATS);
    let cursor = params.cursor.as_deref().map(parse_cursor).transpose()?;
    let cursor_ref = cursor.as_ref().map(|(ts, id)| (*ts, id.as_str()));
    let mut chats = store::list_chats(
        pool,
        params.project_id.as_deref(),
        params.source_id.as_deref(),
        params.chat_type.as_deref(),
        cursor_ref,
        limit + 1,
    )
    .await?;
    let next_cursor = if chats.len() > limit as usize {
        chats.truncate(limit as usize);
        chats
            .last()
            .map(|chat| format_cursor(chat.last_activity_ts.unwrap_or(0), &chat.id))
    } else {
        None
    };
    let mut response = Map::new();
    response.insert(
        "chats".to_string(),
        Value::Array(chats.into_iter().map(chat_json).collect()),
    );
    if let Some(next_cursor) = next_cursor {
        response.insert("next_cursor".to_string(), Value::String(next_cursor));
    }
    Ok(Value::Object(response))
}

pub async fn get_messages(pool: &DbPool, params: GetMessagesParams) -> Result<Value, ToolError> {
    let limit = clamp_limit(params.limit, MAX_MESSAGES, MAX_MESSAGES);
    let fields = parse_fields(params.fields.as_deref())?;
    let cursor = params.cursor.as_deref().map(parse_cursor).transpose()?;
    let cursor_ref = cursor.as_ref().map(|(ts, id)| (*ts, id.as_str()));
    let mut messages = store::list_messages(
        pool,
        params.chat_id.as_deref(),
        params.project_id.as_deref(),
        params.from_ts,
        params.to_ts,
        params.sender_id.as_deref(),
        cursor_ref,
        limit + 1,
    )
    .await?;
    let next_cursor = if messages.len() > limit as usize {
        messages.truncate(limit as usize);
        messages
            .last()
            .map(|message| format_cursor(message.origin_server_ts, &message.event_id))
    } else {
        None
    };
    let mut items = Vec::with_capacity(messages.len());
    for message in &messages {
        if message.is_deleted {
            continue;
        }
        items.push(message_json(pool, message, &fields).await?);
    }
    let mut response = Map::new();
    response.insert("messages".to_string(), Value::Array(items));
    if let Some(next_cursor) = next_cursor {
        response.insert("next_cursor".to_string(), Value::String(next_cursor));
    }
    Ok(Value::Object(response))
}

pub async fn search_messages(
    pool: &DbPool,
    params: SearchMessagesParams,
) -> Result<Value, ToolError> {
    let limit = clamp_limit(params.limit, MAX_HITS, MAX_HITS);
    let outcome = pool
        .search_scored(
            &params.query,
            &SearchFilters {
                chat_id: params.chat_id.clone(),
                project_id: params.project_id.clone(),
                from_ts: params.from,
                to_ts: params.to,
                limit: Some(limit),
            },
        )
        .await?;
    let mut hits = Vec::with_capacity(outcome.matches.len());
    for matched in outcome.matches {
        let Some(message) = store::get_message(pool, &matched.event_id).await? else {
            continue;
        };
        if message.is_deleted {
            continue;
        }
        let search_body = store::get_message_search_body(pool, &message.event_id).await?;
        let text = search_body
            .as_deref()
            .or(message.text_body.as_deref())
            .unwrap_or("");
        hits.push(json!({
            "id": message.event_id,
            "chat": message.chat_id,
            "ts": message.origin_server_ts,
            "snippet": snippet(text, &params.query),
            "score": matched.score,
        }));
    }
    Ok(json!({
        "hits": hits,
        "fallback": outcome.fallback,
    }))
}

pub async fn semantic_search(
    pool: &DbPool,
    params: SemanticSearchParams,
    retriever: Option<&dyn SemanticRetriever>,
) -> Result<Value, ToolError> {
    let k = params
        .k
        .map(|value| value.clamp(1, MAX_SEMANTIC_K as i64) as usize);
    let request = SemanticSearchRequest {
        query: params.query,
        project_id: params.project_id,
        chat_id: params.chat_id,
        k,
        use_vectors: params.use_vectors,
        rrf_k: None,
    };
    Ok(semantic::semantic_search(pool, &request, retriever).await?)
}

pub async fn get_context(pool: &DbPool, params: GetContextParams) -> Result<Value, ToolError> {
    let before_limit = params.before.unwrap_or(10).clamp(0, MAX_CONTEXT);
    let after_limit = params.after.unwrap_or(10).clamp(0, MAX_CONTEXT);
    let anchor = store::get_message(pool, &params.event_id)
        .await?
        .filter(|message| !message.is_deleted)
        .ok_or_else(|| ToolError::not_found(format!("message not found: {}", params.event_id)))?;
    if let Some(project_id) = params.project_id.as_deref()
        && !store::chat_in_project(pool, &anchor.chat_id, project_id).await?
    {
        return Err(ToolError::not_found(format!(
            "message not found in project: {}",
            params.event_id
        )));
    }
    let mut before = if before_limit == 0 {
        Vec::new()
    } else {
        store::context_before(
            pool,
            &anchor.chat_id,
            anchor.origin_server_ts,
            &anchor.event_id,
            before_limit,
        )
        .await?
    };
    before.reverse();
    let after = if after_limit == 0 {
        Vec::new()
    } else {
        store::context_after(
            pool,
            &anchor.chat_id,
            anchor.origin_server_ts,
            &anchor.event_id,
            after_limit,
        )
        .await?
    };
    let fields = DEFAULT_FIELDS.to_vec();
    let mut items = Vec::new();
    for message in before
        .iter()
        .chain(std::iter::once(&anchor))
        .chain(after.iter())
    {
        if message.is_deleted {
            continue;
        }
        items.push(message_json(pool, message, &fields).await?);
    }
    Ok(json!({ "messages": items }))
}

pub async fn get_thread(pool: &DbPool, params: GetThreadParams) -> Result<Value, ToolError> {
    let limit = clamp_limit(params.limit, MAX_THREAD, MAX_THREAD) as usize;
    let anchor = store::get_message(pool, &params.event_id)
        .await?
        .filter(|message| !message.is_deleted)
        .ok_or_else(|| ToolError::not_found(format!("message not found: {}", params.event_id)))?;
    if let Some(project_id) = params.project_id.as_deref()
        && !store::chat_in_project(pool, &anchor.chat_id, project_id).await?
    {
        return Err(ToolError::not_found(format!(
            "message not found in project: {}",
            params.event_id
        )));
    }

    // Walk reply_to links from the anchor up to the earliest available root.
    let mut chain: Vec<Message> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    seen_ids.insert(anchor.event_id.clone());
    chain.push(anchor.clone());
    let mut parent_id = anchor.reply_to_event_id.clone();
    let mut steps = 0usize;
    while let Some(id) = parent_id {
        steps += 1;
        if steps > 10_000 || !seen_ids.insert(id.clone()) {
            break;
        }
        let Some(parent) = store::get_message(pool, &id).await? else {
            break;
        };
        if let Some(project_id) = params.project_id.as_deref()
            && !store::chat_in_project(pool, &parent.chat_id, project_id).await?
        {
            break;
        }
        parent_id = parent.reply_to_event_id.clone();
        if !parent.is_deleted {
            chain.push(parent);
        }
    }
    // A Matrix thread root may be separate from the reply chain.
    let chain_top = chain
        .last()
        .map(|message| message.event_id.clone())
        .unwrap_or_else(|| anchor.event_id.clone());
    let mut root_id = anchor
        .thread_root_id
        .clone()
        .unwrap_or_else(|| chain_top.clone());
    if root_id != chain_top
        && let Some(root) = store::get_message(pool, &root_id).await?
    {
        let in_project = match params.project_id.as_deref() {
            Some(project_id) => store::chat_in_project(pool, &root.chat_id, project_id).await?,
            None => true,
        };
        if !in_project {
            root_id = chain_top.clone();
        } else if !root.is_deleted && seen_ids.insert(root.event_id.clone()) {
            chain.push(root);
        }
    }

    // Collect thread messages and reply descendants breadth-first.
    let mut all: Vec<Message> = Vec::new();
    let mut collected_ids: HashSet<String> = HashSet::new();
    for message in &chain {
        if collected_ids.insert(message.event_id.clone()) {
            all.push(message.clone());
        }
    }
    let mut queue: VecDeque<String> = chain
        .iter()
        .map(|message| message.event_id.clone())
        .collect();
    for message in store::thread_messages(pool, &anchor.chat_id, &root_id).await? {
        if collected_ids.insert(message.event_id.clone()) {
            queue.push_back(message.event_id.clone());
            all.push(message);
        }
    }
    while let Some(parent_id) = queue.pop_front() {
        if all.len() >= limit {
            break;
        }
        for child in store::replies_to(pool, &anchor.chat_id, &parent_id).await? {
            if collected_ids.insert(child.event_id.clone()) {
                queue.push_back(child.event_id.clone());
                all.push(child);
            }
        }
    }
    all.sort_by(|a, b| (a.origin_server_ts, &a.event_id).cmp(&(b.origin_server_ts, &b.event_id)));
    all.truncate(limit);
    let fields = DEFAULT_FIELDS.to_vec();
    let mut items = Vec::with_capacity(all.len());
    for message in &all {
        if message.is_deleted {
            continue;
        }
        items.push(message_json(pool, message, &fields).await?);
    }
    Ok(json!({
        "root": root_id,
        "messages": items,
    }))
}

pub async fn get_coverage(pool: &DbPool, params: GetCoverageParams) -> Result<Value, ToolError> {
    let chats = store::list_coverage_chats(
        pool,
        params.source_id.as_deref(),
        params.chat_id.as_deref(),
        params.project_id.as_deref(),
    )
    .await?;
    let jobs = store::list_backfill_jobs(
        pool,
        params.source_id.as_deref(),
        params.chat_id.as_deref(),
        params.project_id.as_deref(),
    )
    .await?;
    let mut status: BTreeMap<String, i64> = BTreeMap::new();
    for key in ["queued", "running", "done", "failed", "paused"] {
        status.insert(key.to_string(), 0);
    }
    for job in &jobs {
        *status.entry(job.status.clone()).or_insert(0) += 1;
    }
    let status_value = Value::Object(
        status
            .into_iter()
            .map(|(key, count)| (key, json!(count)))
            .collect(),
    );
    Ok(json!({
        "status": status_value,
        "chats": chats.into_iter().map(|chat| json!({
            "id": chat.id,
            "source": chat.source_id,
            "cursor": chat.cursor,
            "last_ts": chat.last_activity_ts,
        })).collect::<Vec<_>>(),
        "jobs": jobs.into_iter().map(job_json).collect::<Vec<_>>(),
        "gaps": [],
    }))
}

pub async fn list_participants(
    pool: &DbPool,
    params: ListParticipantsParams,
) -> Result<Value, ToolError> {
    let limit = clamp_limit(params.limit, MAX_PARTICIPANTS, MAX_PARTICIPANTS);
    let participants =
        store::list_participants(pool, &params.chat_id, params.project_id.as_deref(), limit)
            .await?;
    Ok(Value::Array(
        participants
            .into_iter()
            .map(|participant| {
                json!({
                    "id": participant.participant_id,
                    "name": participant.display_name,
                    "username": participant.username,
                    "bot": participant.is_bot,
                    "role": participant.role,
                })
            })
            .collect(),
    ))
}

pub async fn get_chat_info(pool: &DbPool, params: GetChatInfoParams) -> Result<Value, ToolError> {
    let chat = Repository::new(pool)
        .get_chat(&params.chat_id)
        .await?
        .ok_or_else(|| ToolError::not_found(format!("chat not found: {}", params.chat_id)))?;
    if let Some(project_id) = params.project_id.as_deref()
        && !store::chat_in_project(pool, &chat.chat_id, project_id).await?
    {
        return Err(ToolError::not_found(format!(
            "chat not found in project: {}",
            params.chat_id
        )));
    }
    let msg_count = store::chat_message_count(pool, &chat.chat_id).await?;
    let participant_count = store::chat_participant_count(pool, &chat.chat_id).await?;
    let projects = store::chat_project_ids(pool, &chat.chat_id).await?;
    Ok(json!({
        "id": chat.chat_id,
        "source": chat.source_id,
        "title": chat.title,
        "type": chat.chat_type,
        "topic": chat.topic,
        "archived": chat.is_archived,
        "last_ts": chat.last_activity_ts,
        "msg_count": msg_count,
        "participant_count": participant_count,
        "cursor": chat.backfill_cursor,
        "projects": projects,
    }))
}

pub async fn get_project_stats(
    pool: &DbPool,
    params: GetProjectStatsParams,
) -> Result<Value, ToolError> {
    if params.project_id.trim().is_empty() {
        return Err(ToolError::invalid("project_id must not be empty"));
    }
    let stats = store::get_project_stats(
        pool,
        &params.project_id,
        params.from,
        params.to,
        MAX_TOP_CHATS,
    )
    .await?;
    let participants: Vec<Value> = stats
        .participants
        .into_iter()
        .map(|participant| {
            json!({
                "id": participant.participant_id,
                "name": participant.display_name,
                "username": participant.username,
                "messages": participant.messages,
                "chars": participant.chars,
                "first_ts": participant.first_ts,
                "last_ts": participant.last_ts,
                "facts": participant.facts,
                "decisions": participant.decisions,
                "tasks": participant.tasks,
            })
        })
        .collect();
    let top_chats: Vec<Value> = stats
        .top_chats
        .into_iter()
        .map(|chat| {
            json!({
                "id": chat.chat_id,
                "source": chat.source_id,
                "title": chat.title,
                "messages": chat.messages,
                "chars": chat.chars,
                "first_ts": chat.first_ts,
                "last_ts": chat.last_ts,
            })
        })
        .collect();
    Ok(json!({
        "project_id": params.project_id,
        "totals": {
            "messages": stats.totals.messages,
            "chars": stats.totals.chars,
            "first_ts": stats.totals.first_ts,
            "last_ts": stats.totals.last_ts,
        },
        "participants": participants,
        "top_chats": top_chats,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_and_rejects_invalid_values() {
        let cursor = format_cursor(1_700_000_000_000, "!room:example.org");
        assert_eq!(cursor, "1700000000000:!room:example.org");
        assert_eq!(
            parse_cursor(&cursor).unwrap(),
            (1_700_000_000_000, "!room:example.org".to_string())
        );
        assert_eq!(
            parse_cursor(r#"{"ts":5,"id":"ev"}"#).unwrap(),
            (5, "ev".to_string())
        );
        assert_eq!(
            parse_cursor(r#"{"origin_server_ts":7,"event_id":"e2"}"#).unwrap(),
            (7, "e2".to_string())
        );
        assert!(parse_cursor("bad").is_err());
        assert!(parse_cursor("12:").is_err());
        assert!(parse_cursor("{not-json").is_err());
        assert!(parse_cursor(r#"{"ts":"x","id":"e"}"#).is_err());
        assert!(parse_cursor(r#"{"ts":1,"id":2}"#).is_err());
    }

    #[test]
    fn limits_clamp_to_contract_ceilings() {
        assert_eq!(clamp_limit(None, MAX_CHATS, MAX_CHATS), 50);
        assert_eq!(clamp_limit(Some(999), MAX_MESSAGES, MAX_MESSAGES), 100);
        assert_eq!(clamp_limit(Some(0), MAX_HITS, MAX_HITS), 1);
        assert_eq!(clamp_limit(Some(-5), MAX_THREAD, MAX_THREAD), 1);
        assert_eq!(clamp_limit(Some(12), MAX_HITS, MAX_HITS), 12);
    }

    #[test]
    fn field_projection_validates_unknown_and_deduplicates() {
        let selected = parse_fields(Some(&[
            "id".to_string(),
            "text".to_string(),
            "id".to_string(),
        ]))
        .unwrap();
        assert_eq!(selected, vec!["id", "text"]);
        assert_eq!(parse_fields(None).unwrap(), DEFAULT_FIELDS);
        assert!(parse_fields(Some(&[])).is_err());
        assert!(parse_fields(Some(&["nope".to_string()])).is_err());
    }

    #[test]
    fn fields_deserializer_accepts_array_and_comma_string() {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default, deserialize_with = "deserialize_opt_fields")]
            fields: Option<Vec<String>>,
        }
        let array: Wrapper = serde_json::from_str(r#"{"fields":["id","text"]}"#).unwrap();
        assert_eq!(
            array.fields,
            Some(vec!["id".to_string(), "text".to_string()])
        );
        let text: Wrapper = serde_json::from_str(r#"{"fields":"id, text  chat"}"#).unwrap();
        assert_eq!(
            text.fields,
            Some(vec![
                "id".to_string(),
                "text".to_string(),
                "chat".to_string()
            ])
        );
        let null: Wrapper = serde_json::from_str(r#"{"fields":null}"#).unwrap();
        assert_eq!(null.fields, None);
        assert!(serde_json::from_str::<Wrapper>(r#"{"fields":[1]}"#).is_err());
        assert!(serde_json::from_str::<Wrapper>(r#"{"fields":42}"#).is_err());
    }
}
