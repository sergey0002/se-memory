//! Compression protocol HTTP routes (task 19, source §3.3):
//! `POST /sessions/{id}/checkpoint` (PreCompact), `POST /sessions/{id}/compaction`
//! (SessionStart source=compact) and post-compact hint endpoints for harness
//! hooks (`hookSpecificOutput.additionalContext`).
//!
//! Auth reuses the existing API/MCP bearer token model: the global bearer
//! token (`server.mcp_bearer_env`) authorizes any known session, while an
//! active HTTP session binding token only authorizes its own session (a
//! different session in the path yields `403`). `session_id` in the path/body
//! never authenticates a request by itself. Tokens are never logged.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Path, Request, State};
use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::{SessionToolsConfig, TailerConfig};
use crate::db::{DbPool, Dialect};
use crate::sessions::{AgentSession, SessionError, SessionRegistry};
use crate::tailer::Tailer;
use crate::tokens::{HeuristicTokenEstimator, TokenEstimator};

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error("json error: {0}")]
    Json(String),
    #[error(transparent)]
    SessionMcp(#[from] crate::session_mcp::SessionMcpError),
}

macro_rules! fetch_optional_proto {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
        }
    }};
}

macro_rules! fetch_all_proto {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
        }
    }};
}

macro_rules! execute_proto {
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

type StateRowData = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
);
type LatestCheckpointRow = (
    String,
    String,
    Option<String>,
    String,
    Option<i64>,
    String,
    Option<String>,
);

static CHECKPOINT_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

#[derive(Clone)]
pub struct ProtocolState {
    pub pool: Arc<DbPool>,
    pub expected: Arc<str>,
    pub tailer: Arc<TailerConfig>,
    pub session_tools: SessionToolsConfig,
    pub ai_summary: Option<crate::session_mcp::SummaryAiContext>,
}

#[derive(Clone, Debug)]
pub struct AuthScope(pub Option<crate::sessions::SessionScope>);

#[derive(Debug, Clone, Deserialize, Default)]
pub struct CoveredRangeBody {
    #[serde(default, alias = "from")]
    pub from_event_id: Option<String>,
    #[serde(default, alias = "to")]
    pub to_event_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct CompactionInput {
    #[serde(default, alias = "summary_text")]
    pub summary: Option<String>,
    #[serde(default)]
    pub covered_range: Option<CoveredRangeBody>,
    #[serde(default)]
    pub from_event_id: Option<String>,
    #[serde(default)]
    pub to_event_id: Option<String>,
    #[serde(default)]
    pub pre_tokens: Option<i64>,
    #[serde(default)]
    pub post_tokens: Option<i64>,
    #[serde(default)]
    pub summary_tokens: Option<i64>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub prompt_hash: Option<String>,
    #[serde(default)]
    pub trigger: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CheckpointOutcome {
    pub checkpoint_id: String,
    pub parent_checkpoint_id: Option<String>,
    pub trigger_kind: String,
    pub label: Option<String>,
    pub covered_to_event_id: Option<String>,
    pub state_json: Value,
    pub token_estimate: i64,
    pub created_at: String,
    pub deduplicated: bool,
}

#[derive(Debug, Clone)]
pub struct CompactionOutcome {
    pub compaction_id: String,
    pub session_id: String,
    pub trigger_kind: String,
    pub from_event_id: Option<String>,
    pub to_event_id: Option<String>,
    pub summary_text: String,
    pub summary_tokens: Option<i64>,
    pub pre_tokens: Option<i64>,
    pub post_tokens: Option<i64>,
    pub model: Option<String>,
    pub prompt_hash: Option<String>,
    pub created_at: String,
}

fn now_iso() -> String {
    Utc::now().to_rfc3339()
}

fn ph(dialect: Dialect, index: usize) -> String {
    dialect.placeholder(index)
}

async fn resolve_session(pool: &DbPool, id: &str) -> Result<Option<AgentSession>, SessionError> {
    let registry = SessionRegistry::new(pool);
    if let Some(session) = registry.get_session(id).await? {
        return Ok(Some(session));
    }
    registry.find_session_by_external_any(id).await
}

fn parse_strings(raw: Option<&str>) -> Vec<String> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Vec::new();
    };
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Array(items)) => items
            .into_iter()
            .filter_map(|item| match item {
                Value::String(text) => Some(text),
                other => serde_json::to_string(&other).ok(),
            })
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

struct StateParts {
    task: Option<String>,
    plan: Vec<String>,
    active_files: Vec<String>,
    artifacts: Vec<String>,
    decisions: Vec<String>,
    constraints: Vec<String>,
    rejected_hypotheses: Vec<String>,
    pending_actions: Vec<String>,
    open_questions: Vec<String>,
    notes: Vec<Value>,
    version: i64,
}

async fn collect_state_parts(
    pool: &DbPool,
    session: &AgentSession,
) -> Result<StateParts, ProtocolError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT current_task, decisions, constraints, open_questions, files_touched, version FROM session_state WHERE session_id = {}",
        ph(dialect, 1)
    );
    let state_row: Option<StateRowData> =
        fetch_optional_proto!(pool, &sql, StateRowData, [&session.session_id]);
    let (mut task, state_decisions, state_constraints, state_open, state_files, version) =
        match state_row {
            Some((task, decisions, constraints, open, files, version)) => {
                (task, decisions, constraints, open, files, version)
            }
            None => (None, None, None, None, None, 0),
        };
    task = task
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    let notes_sql = format!(
        "SELECT note_id, kind, body, pinned FROM session_notes WHERE session_id = {} ORDER BY created_at, note_id",
        ph(dialect, 1)
    );
    let notes_rows: Vec<(String, String, String, bool)> = fetch_all_proto!(
        pool,
        &notes_sql,
        (String, String, String, bool),
        [&session.session_id]
    );
    let mut decisions = Vec::new();
    let mut constraints = Vec::new();
    let mut pending_actions = Vec::new();
    let mut open_questions = parse_strings(state_open.as_deref());
    let mut notes = Vec::new();
    for (note_id, kind, body, pinned) in notes_rows {
        match kind.as_str() {
            "decision" => push_unique(&mut decisions, body.clone()),
            "constraint" => push_unique(&mut constraints, body.clone()),
            "todo" | "pending_action" => push_unique(&mut pending_actions, body.clone()),
            "open_question" | "question" => push_unique(&mut open_questions, body.clone()),
            _ => {}
        }
        notes.push(json!({
            "note_id": note_id,
            "kind": kind,
            "body": body,
            "pinned": pinned,
        }));
    }
    for value in parse_strings(state_decisions.as_deref()) {
        push_unique(&mut decisions, value);
    }
    for value in parse_strings(state_constraints.as_deref()) {
        push_unique(&mut constraints, value);
    }
    let mut files: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for value in parse_strings(state_files.as_deref()) {
        if !value.trim().is_empty() {
            files.insert(value.trim().to_string());
        }
    }
    let metadata_sql = format!(
        "SELECT metadata FROM messages WHERE chat_id = {} AND metadata IS NOT NULL ORDER BY origin_server_ts, event_id",
        ph(dialect, 1)
    );
    let metadata_rows: Vec<(Option<String>,)> =
        fetch_all_proto!(pool, &metadata_sql, (Option<String>,), [&session.chat_id]);
    for (metadata,) in metadata_rows {
        let Some(metadata) = metadata else {
            continue;
        };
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
                if let Some(path) = entry.as_str()
                    && !path.trim().is_empty()
                {
                    files.insert(path.trim().to_string());
                }
            }
        }
    }
    let active_files: Vec<String> = files.into_iter().collect();
    Ok(StateParts {
        task,
        plan: Vec::new(),
        active_files: active_files.clone(),
        artifacts: active_files,
        decisions,
        constraints,
        rejected_hypotheses: Vec::new(),
        pending_actions,
        open_questions,
        notes,
        version,
    })
}

fn checkpoint_state_json(parts: &StateParts, covered_to: Option<&str>) -> Value {
    let source_for = |values: &[String], agent_when_present: bool| -> &'static str {
        if values.is_empty() {
            "unset"
        } else if agent_when_present {
            "agent"
        } else {
            "server"
        }
    };
    json!({
        "schema": "session_checkpoint.v1",
        "task": parts.task,
        "plan": parts.plan,
        "active_files": parts.active_files,
        "files": parts.active_files,
        "artifacts": parts.artifacts,
        "decisions": parts.decisions,
        "constraints": parts.constraints,
        "rejected_hypotheses": parts.rejected_hypotheses,
        "pending_actions": parts.pending_actions,
        "open_questions": parts.open_questions,
        "notes": parts.notes,
        "covered_to_event_id": covered_to,
        "session_state_version": parts.version,
        "sources": {
            "task": if parts.task.is_some() { "agent" } else { "unset" },
            "plan": if parts.plan.is_empty() { "unset" } else { "agent" },
            "active_files": "server",
            "artifacts": "server",
            "decisions": source_for(&parts.decisions, true),
            "constraints": source_for(&parts.constraints, true),
            "rejected_hypotheses": "unset",
            "pending_actions": source_for(&parts.pending_actions, true),
            "open_questions": source_for(&parts.open_questions, true),
        },
        "provenance": {
            "active_files": "transcript tool paths + session_state.files_touched",
            "artifacts": "transcript tool paths + session_state.files_touched",
            "decisions": "session_state.decisions + session_notes(kind=decision)",
            "constraints": "session_state.constraints + session_notes(kind=constraint)",
        },
    })
}

/// Create (or return the existing identical) `pre_compact` checkpoint.
/// `covered_to_event_id` is the last ingested message projection event for the
/// session chat (or `None` when the session has no messages yet).
pub async fn create_pre_compact_checkpoint(
    pool: &DbPool,
    session: &AgentSession,
) -> Result<CheckpointOutcome, ProtocolError> {
    // Serialize check-then-insert so concurrent PreCompact/retry calls cannot
    // create duplicate pre_compact checkpoints for the same coverage/state.
    let _guard = CHECKPOINT_LOCK.lock().await;
    let dialect = pool.dialect();
    let last_sql = format!(
        "SELECT event_id FROM messages WHERE chat_id = {} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let covered_to: Option<String> =
        fetch_optional_proto!(pool, &last_sql, (String,), [&session.chat_id])
            .map(|row: (String,)| row.0);
    let parts = collect_state_parts(pool, session).await?;
    let state_json = checkpoint_state_json(&parts, covered_to.as_deref());
    let state_text = serde_json::to_string(&state_json)
        .map_err(|error| ProtocolError::Json(error.to_string()))?;
    let token_estimate = HeuristicTokenEstimator::new().estimate(&state_text) as i64;

    let latest_sql = format!(
        "SELECT checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at, parent_checkpoint_id FROM session_checkpoints WHERE session_id = {} ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest: Option<LatestCheckpointRow> = fetch_optional_proto!(
        pool,
        &latest_sql,
        LatestCheckpointRow,
        [&session.session_id]
    );
    if let Some((
        checkpoint_id,
        trigger_kind,
        existing_covered,
        existing_state,
        existing_tokens,
        existing_created_at,
        existing_parent,
    )) = &latest
        && trigger_kind == "pre_compact"
        && existing_covered == &covered_to
        && existing_state == &state_text
    {
        return Ok(CheckpointOutcome {
            checkpoint_id: checkpoint_id.clone(),
            parent_checkpoint_id: existing_parent.clone(),
            trigger_kind: trigger_kind.clone(),
            label: None,
            covered_to_event_id: covered_to,
            state_json,
            token_estimate: existing_tokens.unwrap_or(token_estimate),
            created_at: existing_created_at.clone(),
            deduplicated: true,
        });
    }
    let parent_checkpoint_id = latest.map(|row| row.0);
    let checkpoint_id = crate::new_ulid();
    let created_at = now_iso();
    let insert_sql = format!(
        "INSERT INTO session_checkpoints (checkpoint_id, session_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {})",
        ph(dialect, 1),
        ph(dialect, 2),
        ph(dialect, 3),
        ph(dialect, 4),
        ph(dialect, 5),
        ph(dialect, 6),
        ph(dialect, 7),
        ph(dialect, 8)
    );
    execute_proto!(
        pool,
        &insert_sql,
        [
            &checkpoint_id,
            &session.session_id,
            parent_checkpoint_id.as_deref(),
            "pre_compact",
            covered_to.as_deref(),
            &state_text,
            Some(token_estimate),
            &created_at
        ]
    );
    Ok(CheckpointOutcome {
        checkpoint_id,
        parent_checkpoint_id,
        trigger_kind: "pre_compact".to_string(),
        label: None,
        covered_to_event_id: covered_to,
        state_json,
        token_estimate,
        created_at,
        deduplicated: false,
    })
}

/// Record a compaction event and schedule asynchronous `session_state`
/// rebuild (deterministic background task; never blocks HTTP and does not
/// require an LLM/AI key — response marks `scheduled: true`).
pub async fn record_compaction(
    pool: &DbPool,
    session: &AgentSession,
    input: CompactionInput,
) -> Result<CompactionOutcome, ProtocolError> {
    record_compaction_with_context(pool, session, input, SessionToolsConfig::default(), None).await
}

pub async fn record_compaction_with_context(
    pool: &DbPool,
    session: &AgentSession,
    input: CompactionInput,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
) -> Result<CompactionOutcome, ProtocolError> {
    let dialect = pool.dialect();
    let last_sql = format!(
        "SELECT event_id FROM messages WHERE chat_id = {} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let latest_event: Option<String> =
        fetch_optional_proto!(pool, &last_sql, (String,), [&session.chat_id])
            .map(|row: (String,)| row.0);
    let prev_sql = format!(
        "SELECT to_event_id FROM compaction_events WHERE session_id = {} ORDER BY created_at DESC, compaction_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let prev_compaction: Option<(Option<String>,)> =
        fetch_optional_proto!(pool, &prev_sql, (Option<String>,), [&session.session_id]);
    let covered = input.covered_range.unwrap_or_default();
    let from_event_id = input
        .from_event_id
        .or(covered.from_event_id)
        .or_else(|| prev_compaction.and_then(|row| row.0));
    let to_event_id = input.to_event_id.or(covered.to_event_id).or(latest_event);
    let summary_text = input.summary.unwrap_or_default();
    let summary_tokens = input.summary_tokens.or_else(|| {
        if summary_text.trim().is_empty() {
            Some(0)
        } else {
            Some(HeuristicTokenEstimator::new().estimate(&summary_text) as i64)
        }
    });
    let trigger_kind = input
        .trigger
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "auto".to_string());
    let compaction_id = crate::new_ulid();
    let created_at = now_iso();
    let insert_sql = format!(
        "INSERT INTO compaction_events (compaction_id, session_id, trigger_kind, from_event_id, to_event_id, summary_text, summary_tokens, pre_tokens, post_tokens, model, prompt_hash, created_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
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
        ph(dialect, 11),
        ph(dialect, 12)
    );
    execute_proto!(
        pool,
        &insert_sql,
        [
            &compaction_id,
            &session.session_id,
            &trigger_kind,
            from_event_id.as_deref(),
            to_event_id.as_deref(),
            &summary_text,
            summary_tokens,
            input.pre_tokens,
            input.post_tokens,
            input.model.as_deref(),
            input.prompt_hash.as_deref(),
            &created_at
        ]
    );
    let pool_clone = pool.clone();
    let session_id = session.session_id.clone();
    let summary_for_rebuild = (!summary_text.trim().is_empty()).then(|| summary_text.clone());
    tokio::spawn(async move {
        if let Err(error) = rebuild_session_state_with_context(
            &pool_clone,
            &session_id,
            summary_for_rebuild.as_deref(),
            &session_tools,
            ai_summary.as_ref(),
        )
        .await
        {
            tracing::warn!(
                plugin = "core",
                module = "session_protocol",
                session_id = %session_id,
                error = %error,
                "session_state background rebuild failed"
            );
        }
    });
    Ok(CompactionOutcome {
        compaction_id,
        session_id: session.session_id.clone(),
        trigger_kind,
        from_event_id,
        to_event_id,
        summary_text,
        summary_tokens,
        pre_tokens: input.pre_tokens,
        post_tokens: input.post_tokens,
        model: input.model,
        prompt_hash: input.prompt_hash,
        created_at,
    })
}

/// Deterministic `session_state.brief_md` rebuild after compaction (task 19
/// asynchronous trigger; task 20 canonical deterministic brief builder). Also
/// rebuilds derived hierarchical `summary_nodes` in the background task.
/// Increments `version` on every rebuild so stale brief is observable.
pub async fn rebuild_session_state(
    pool: &DbPool,
    session_id: &str,
    summary: Option<&str>,
) -> Result<(), ProtocolError> {
    rebuild_session_state_with_context(
        pool,
        session_id,
        summary,
        &SessionToolsConfig::default(),
        None,
    )
    .await
}

/// Rebuild deterministic brief + summary_nodes using explicit runtime config
/// and optional AI queue context. When AI is enabled/ready the summary is
/// enqueued through the AI queue (result stored in summary_nodes by the queue
/// worker); otherwise deterministic `model=NULL` nodes are built.
pub async fn rebuild_session_state_with_context(
    pool: &DbPool,
    session_id: &str,
    summary: Option<&str>,
    session_tools: &SessionToolsConfig,
    ai_summary: Option<&crate::session_mcp::SummaryAiContext>,
) -> Result<(), ProtocolError> {
    crate::session_mcp::rebuild_brief_with_summary(pool, session_id, summary, session_tools)
        .await?;
    let _ =
        crate::session_mcp::trigger_summary_rebuild(pool, session_id, session_tools, ai_summary)
            .await?;
    Ok(())
}

/// Create an agent-supplied checkpoint (`session_checkpoint` tool): the
/// server fills the deterministic transcript/table part and merges validated
/// agent fields from `state` (task/plan/active_files/decisions/
/// rejected_hypotheses/pending_actions/artifacts...). Returns the stored
/// checkpoint and synchronously rebuilds `session_state.brief_md`.
pub async fn create_agent_checkpoint(
    pool: &DbPool,
    session: &AgentSession,
    trigger_kind: &str,
    label: Option<&str>,
    agent_state: Option<&Value>,
) -> Result<CheckpointOutcome, ProtocolError> {
    create_agent_checkpoint_with_context(
        pool,
        session,
        trigger_kind,
        label,
        agent_state,
        &SessionToolsConfig::default(),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn create_agent_checkpoint_with_context(
    pool: &DbPool,
    session: &AgentSession,
    trigger_kind: &str,
    label: Option<&str>,
    agent_state: Option<&Value>,
    session_tools: &SessionToolsConfig,
    ai_summary: Option<&crate::session_mcp::SummaryAiContext>,
) -> Result<CheckpointOutcome, ProtocolError> {
    let label = label
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| value.chars().take(200).collect::<String>());
    let dialect = pool.dialect();
    let last_sql = format!(
        "SELECT event_id FROM messages WHERE chat_id = {} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let covered_to: Option<String> =
        fetch_optional_proto!(pool, &last_sql, (String,), [&session.chat_id])
            .map(|row: (String,)| row.0);
    let parts = collect_state_parts(pool, session).await?;
    let mut state_json = checkpoint_state_json(&parts, covered_to.as_deref());
    let agent_fields = parse_agent_state(agent_state)?;
    if let Some(label) = &label
        && let Value::Object(map) = &mut state_json
    {
        map.insert("label".to_string(), json!(label));
    }
    apply_agent_state(&mut state_json, &agent_fields);
    let state_text = serde_json::to_string(&state_json)
        .map_err(|error| ProtocolError::Json(error.to_string()))?;
    let token_estimate = HeuristicTokenEstimator::new().estimate(&state_text) as i64;

    let latest_sql = format!(
        "SELECT checkpoint_id FROM session_checkpoints WHERE session_id = {} ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1",
        ph(dialect, 1)
    );
    let parent_checkpoint_id: Option<String> =
        fetch_optional_proto!(pool, &latest_sql, (String,), [&session.session_id])
            .map(|row: (String,)| row.0);
    let checkpoint_id = crate::new_ulid();
    let created_at = now_iso();
    let trigger_kind_clean = match trigger_kind.trim() {
        "" => "manual",
        other => other,
    };
    let insert_sql = format!(
        "INSERT INTO session_checkpoints (checkpoint_id, session_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at) VALUES ({})",
        (1..=8)
            .map(|index| ph(dialect, index))
            .collect::<Vec<_>>()
            .join(", ")
    );
    execute_proto!(
        pool,
        &insert_sql,
        [
            &checkpoint_id,
            &session.session_id,
            parent_checkpoint_id.as_deref(),
            trigger_kind_clean,
            covered_to.as_deref(),
            &state_text,
            Some(token_estimate),
            &created_at
        ]
    );
    crate::session_mcp::rebuild_brief_with_summary(pool, &session.session_id, None, session_tools)
        .await?;
    let _ = crate::session_mcp::trigger_summary_rebuild(
        pool,
        &session.session_id,
        session_tools,
        ai_summary,
    )
    .await?;
    Ok(CheckpointOutcome {
        checkpoint_id,
        parent_checkpoint_id,
        trigger_kind: trigger_kind_clean.to_string(),
        label,
        covered_to_event_id: covered_to,
        state_json,
        token_estimate,
        created_at,
        deduplicated: false,
    })
}

struct AgentStateFields {
    task: Option<Option<String>>,
    plan: Option<Vec<String>>,
    active_files: Option<Vec<String>>,
    artifacts: Option<Vec<String>>,
    decisions: Option<Vec<String>>,
    constraints: Option<Vec<String>>,
    rejected_hypotheses: Option<Vec<String>>,
    pending_actions: Option<Vec<String>>,
    open_questions: Option<Vec<String>>,
}

fn parse_string_field(key: &str, value: &Value) -> Result<Option<String>, ProtocolError> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.chars().count() > 4_000 {
                return Err(ProtocolError::Json(format!(
                    "checkpoint state.{key} exceeds 4000 characters"
                )));
            }
            Ok(Some(trimmed.to_string()))
        }
        _ => Err(ProtocolError::Json(format!(
            "checkpoint state.{key} must be a string or null"
        ))),
    }
}

fn parse_string_array_field(key: &str, value: &Value) -> Result<Vec<String>, ProtocolError> {
    match value {
        Value::Null => Ok(Vec::new()),
        Value::Array(items) => {
            if items.len() > 200 {
                return Err(ProtocolError::Json(format!(
                    "checkpoint state.{key} exceeds 200 entries"
                )));
            }
            let mut out = Vec::new();
            for item in items {
                let text = match item {
                    Value::String(text) => text.clone(),
                    other => {
                        return Err(ProtocolError::Json(format!(
                            "checkpoint state.{key} entries must be strings, got {other}"
                        )));
                    }
                };
                let trimmed = text.trim();
                if trimmed.chars().count() > 2_000 {
                    return Err(ProtocolError::Json(format!(
                        "checkpoint state.{key} entry exceeds 2000 characters"
                    )));
                }
                if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
                    out.push(trimmed.to_string());
                }
            }
            Ok(out)
        }
        _ => Err(ProtocolError::Json(format!(
            "checkpoint state.{key} must be an array of strings"
        ))),
    }
}

fn parse_agent_state(value: Option<&Value>) -> Result<AgentStateFields, ProtocolError> {
    let Some(value) = value else {
        return Ok(AgentStateFields {
            task: None,
            plan: None,
            active_files: None,
            artifacts: None,
            decisions: None,
            constraints: None,
            rejected_hypotheses: None,
            pending_actions: None,
            open_questions: None,
        });
    };
    if value.is_null() {
        return parse_agent_state(None);
    }
    let Value::Object(map) = value else {
        return Err(ProtocolError::Json(
            "checkpoint state must be a JSON object".to_string(),
        ));
    };
    let allowed = [
        "task",
        "plan",
        "active_files",
        "files",
        "artifacts",
        "decisions",
        "constraints",
        "rejected_hypotheses",
        "pending_actions",
        "open_questions",
    ];
    if let Ok(serialized) = serde_json::to_string(value)
        && serialized.chars().count() > 65_536
    {
        return Err(ProtocolError::Json(
            "checkpoint state exceeds 65536 characters".to_string(),
        ));
    }
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ProtocolError::Json(format!(
                "unknown checkpoint state field '{key}'"
            )));
        }
    }
    let task = match map.get("task") {
        None => None,
        Some(value) => {
            let parsed = parse_string_field("task", value)?;
            Some(
                parsed
                    .filter(|text| !text.is_empty())
                    .map(Some)
                    .unwrap_or(None),
            )
        }
    };
    let active_files = match (map.get("active_files"), map.get("files")) {
        (Some(a), Some(f)) => {
            let mut merged = parse_string_array_field("active_files", a)?;
            for item in parse_string_array_field("files", f)? {
                if !merged.contains(&item) {
                    merged.push(item);
                }
            }
            Some(merged)
        }
        (Some(a), None) => Some(parse_string_array_field("active_files", a)?),
        (None, Some(f)) => Some(parse_string_array_field("files", f)?),
        (None, None) => None,
    };
    Ok(AgentStateFields {
        task,
        plan: map
            .get("plan")
            .map(|v| parse_string_array_field("plan", v))
            .transpose()?,
        active_files,
        artifacts: map
            .get("artifacts")
            .map(|v| parse_string_array_field("artifacts", v))
            .transpose()?,
        decisions: map
            .get("decisions")
            .map(|v| parse_string_array_field("decisions", v))
            .transpose()?,
        constraints: map
            .get("constraints")
            .map(|v| parse_string_array_field("constraints", v))
            .transpose()?,
        rejected_hypotheses: map
            .get("rejected_hypotheses")
            .map(|v| parse_string_array_field("rejected_hypotheses", v))
            .transpose()?,
        pending_actions: map
            .get("pending_actions")
            .map(|v| parse_string_array_field("pending_actions", v))
            .transpose()?,
        open_questions: map
            .get("open_questions")
            .map(|v| parse_string_array_field("open_questions", v))
            .transpose()?,
    })
}

fn apply_agent_state(state: &mut Value, fields: &AgentStateFields) {
    let Value::Object(map) = state else { return };
    let merge_arrays =
        |map: &mut Map<String, Value>, key: &str, agent: &Option<Vec<String>>, source_key: &str| {
            let Some(values) = agent else { return };
            let mut merged: Vec<String> = values.clone();
            if let Some(Value::Array(existing)) = map.get(key) {
                for item in existing {
                    if let Some(text) = item.as_str()
                        && !merged.iter().any(|value| value == text)
                    {
                        merged.push(text.to_string());
                    }
                }
            }
            map.insert(key.to_string(), json!(merged));
            if let Some(Value::Object(sources)) = map.get_mut("sources")
                && !values.is_empty()
            {
                sources.insert(source_key.to_string(), json!("agent"));
            }
        };
    if let Some(task) = &fields.task
        && let Some(task) = task
    {
        map.insert("task".to_string(), json!(task));
        if let Some(Value::Object(sources)) = map.get_mut("sources") {
            sources.insert("task".to_string(), json!("agent"));
        }
    }
    merge_arrays(map, "plan", &fields.plan, "plan");
    merge_arrays(map, "active_files", &fields.active_files, "active_files");
    merge_arrays(map, "files", &fields.active_files, "active_files");
    merge_arrays(map, "artifacts", &fields.artifacts, "artifacts");
    merge_arrays(map, "decisions", &fields.decisions, "decisions");
    merge_arrays(map, "constraints", &fields.constraints, "constraints");
    merge_arrays(
        map,
        "rejected_hypotheses",
        &fields.rejected_hypotheses,
        "rejected_hypotheses",
    );
    merge_arrays(
        map,
        "pending_actions",
        &fields.pending_actions,
        "pending_actions",
    );
    merge_arrays(
        map,
        "open_questions",
        &fields.open_questions,
        "open_questions",
    );
}

/// Claude SessionStart(source=compact) hook JSON with `additionalContext`.
pub fn post_compact_context_json(session: Option<&AgentSession>, fallback_id: &str) -> Value {
    let (external, internal) = match session {
        Some(session) => (
            session.external_session_id.clone(),
            session.session_id.clone(),
        ),
        None => (fallback_id.to_string(), fallback_id.to_string()),
    };
    let text = format!(
        "Сессия {external} (session_id {internal}). После сжатия вызови session_brief() + session_recall(<текущая задача>) (и session_resume(), если есть checkpoint), чтобы восстановить контекст и решения."
    );
    json!({
        "hookSpecificOutput": {
            "hookEventName": "SessionStart",
            "additionalContext": text,
        }
    })
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(WWW_AUTHENTICATE, "Bearer")],
        Json(json!({"error": "unauthorized"})),
    )
        .into_response()
}

fn forbidden() -> Response {
    (StatusCode::FORBIDDEN, Json(json!({"error": "forbidden"}))).into_response()
}

fn not_found(id: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error": format!("session not found: {id}")})),
    )
        .into_response()
}

fn internal_error(error: impl std::fmt::Display) -> Response {
    tracing::error!(
        plugin = "core",
        module = "session_protocol",
        error = %error,
        "session protocol request failed"
    );
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": "internal error"})),
    )
        .into_response()
}

fn parse_bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (lhs, rhs) in left.iter().zip(right.iter()) {
        difference |= lhs ^ rhs;
    }
    difference == 0
}

async fn require_auth(
    State(state): State<ProtocolState>,
    mut request: Request,
    next: Next,
) -> Response {
    let provided = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_bearer);
    match provided {
        Some(token) => {
            if !state.expected.is_empty()
                && constant_time_eq(token.as_bytes(), state.expected.as_bytes())
            {
                request.extensions_mut().insert(AuthScope(None));
                return next.run(request).await;
            }
            match SessionRegistry::new(&state.pool)
                .authenticate_http_token(token, None)
                .await
            {
                Ok(scope) => {
                    request.extensions_mut().insert(AuthScope(Some(scope)));
                    next.run(request).await
                }
                Err(_) => unauthorized(),
            }
        }
        None => unauthorized(),
    }
}

fn authorize_session(auth: &AuthScope, session: &AgentSession) -> Result<(), Response> {
    if let Some(scope) = &auth.0
        && scope.session_id != session.session_id
    {
        return Err(forbidden());
    }
    Ok(())
}

/// Build the session compression protocol router. Mounted next to the
/// backfill API router on `server.bind:api_port` (same bearer token env).
pub fn router(pool: Arc<DbPool>, bearer_token: impl Into<String>, tailer: TailerConfig) -> Router {
    router_with_context(
        pool,
        bearer_token,
        tailer,
        SessionToolsConfig::default(),
        None,
    )
}

pub fn router_with_context(
    pool: Arc<DbPool>,
    bearer_token: impl Into<String>,
    tailer: TailerConfig,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
) -> Router {
    let expected: Arc<str> = Arc::from(bearer_token.into().trim().to_string());
    let state = ProtocolState {
        pool,
        expected,
        tailer: Arc::new(tailer),
        session_tools,
        ai_summary,
    };
    let auth_state = state.clone();
    Router::new()
        .route("/sessions/{id}/checkpoint", post(checkpoint_handler))
        .route("/sessions/{id}/compaction", post(compaction_handler))
        .route(
            "/sessions/{id}/post-compact-context",
            post(post_compact_context_handler),
        )
        .route("/hooks/session-start", post(hook_session_start_handler))
        .with_state(state)
        .layer(middleware::from_fn_with_state(auth_state, require_auth))
}

/// Run one incremental tailer scan with a bounded wait/error policy. The
/// scan itself runs bounded file reads in `spawn_blocking`; this timeout only
/// prevents a stuck filesystem from holding the HTTP handler indefinitely.
async fn sync_tailer_for_protocol(state: &ProtocolState) {
    let tailer = Tailer::new((*state.pool).clone(), (*state.tailer).clone())
        .with_session_context(state.session_tools.clone(), state.ai_summary.clone());
    match tokio::time::timeout(Duration::from_secs(30), tailer.scan_once()).await {
        Ok(Ok(report)) => {
            if report.errors > 0 {
                tracing::warn!(
                    plugin = "core",
                    module = "session_protocol",
                    errors = report.errors,
                    messages = report.messages_processed,
                    "tailer sync before checkpoint completed with errors"
                );
            }
        }
        Ok(Err(error)) => {
            tracing::warn!(
                plugin = "core",
                module = "session_protocol",
                error = %error,
                "tailer sync before checkpoint failed; creating checkpoint from stored events"
            );
        }
        Err(_) => {
            tracing::warn!(
                plugin = "core",
                module = "session_protocol",
                "tailer sync before checkpoint timed out"
            );
        }
    }
}

fn checkpoint_response(outcome: CheckpointOutcome) -> Value {
    json!({
        "checkpoint_id": outcome.checkpoint_id,
        "parent_checkpoint_id": outcome.parent_checkpoint_id,
        "trigger_kind": outcome.trigger_kind,
        "label": outcome.label,
        "covered_to_event_id": outcome.covered_to_event_id,
        "state_json": outcome.state_json,
        "token_estimate": outcome.token_estimate,
        "created_at": outcome.created_at,
        "deduplicated": outcome.deduplicated,
    })
}

async fn checkpoint_handler(
    State(state): State<ProtocolState>,
    Extension(auth): Extension<AuthScope>,
    Path(id): Path<String>,
) -> Response {
    // A binding token only authorizes its own existing session; verify that
    // before any filesystem sync. The global bearer authorizes syncing first so
    // a brand-new transcript on disk can register its session before resolve.
    if auth.0.is_some() {
        let session = match resolve_session(&state.pool, &id).await {
            Ok(Some(session)) => session,
            Ok(None) => return not_found(&id),
            Err(error) => return internal_error(error),
        };
        if let Err(response) = authorize_session(&auth, &session) {
            return response;
        }
    }
    sync_tailer_for_protocol(&state).await;
    let session = match resolve_session(&state.pool, &id).await {
        Ok(Some(session)) => session,
        Ok(None) => return not_found(&id),
        Err(error) => return internal_error(error),
    };
    if let Err(response) = authorize_session(&auth, &session) {
        return response;
    }
    match create_pre_compact_checkpoint(&state.pool, &session).await {
        Ok(outcome) => (StatusCode::OK, Json(checkpoint_response(outcome))).into_response(),
        Err(error) => internal_error(error),
    }
}

async fn compaction_handler(
    State(state): State<ProtocolState>,
    Extension(auth): Extension<AuthScope>,
    Path(id): Path<String>,
    payload: Result<Json<CompactionInput>, JsonRejection>,
) -> Response {
    let session = match resolve_session(&state.pool, &id).await {
        Ok(Some(session)) => session,
        Ok(None) => return not_found(&id),
        Err(error) => return internal_error(error),
    };
    if let Err(response) = authorize_session(&auth, &session) {
        return response;
    }
    let Json(input) = match payload {
        Ok(payload) => payload,
        Err(error) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid compaction request body: {error}")})),
            )
                .into_response();
        }
    };
    match record_compaction_with_context(
        &state.pool,
        &session,
        input,
        state.session_tools.clone(),
        state.ai_summary.clone(),
    )
    .await
    {
        Ok(outcome) => {
            let response = json!({
                "compaction_id": outcome.compaction_id,
                "session_id": outcome.session_id,
                "external_session_id": session.external_session_id,
                "trigger_kind": outcome.trigger_kind,
                "from_event_id": outcome.from_event_id,
                "to_event_id": outcome.to_event_id,
                "summary_text": outcome.summary_text,
                "summary_tokens": outcome.summary_tokens,
                "pre_tokens": outcome.pre_tokens,
                "post_tokens": outcome.post_tokens,
                "model": outcome.model,
                "prompt_hash": outcome.prompt_hash,
                "created_at": outcome.created_at,
                "state_rebuild": {
                    "scheduled": true,
                    "mode": "background_deterministic",
                    "ai_required": false,
                },
            });
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => internal_error(error),
    }
}

async fn post_compact_context_handler(
    State(state): State<ProtocolState>,
    Extension(auth): Extension<AuthScope>,
    Path(id): Path<String>,
) -> Response {
    let session = match resolve_session(&state.pool, &id).await {
        Ok(Some(session)) => session,
        Ok(None) => return not_found(&id),
        Err(error) => return internal_error(error),
    };
    if let Err(response) = authorize_session(&auth, &session) {
        return response;
    }
    (
        StatusCode::OK,
        Json(post_compact_context_json(Some(&session), &id)),
    )
        .into_response()
}

async fn hook_session_start_handler(
    State(state): State<ProtocolState>,
    Extension(auth): Extension<AuthScope>,
    payload: Result<Json<Value>, JsonRejection>,
) -> Response {
    let Json(body) = match payload {
        Ok(payload) => payload,
        Err(error) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid hook input: {error}")})),
            )
                .into_response();
        }
    };
    let source = body.get("source").and_then(Value::as_str);
    // Only SessionStart(source=compact) injects the post-compact hint;
    // missing/startup/resume/clear/fork return an explicit empty object.
    if source != Some("compact") {
        return (StatusCode::OK, Json(json!({}))).into_response();
    }
    let session_id = body
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let Some(session_id) = session_id else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "session_id is required"})),
        )
            .into_response();
    };
    let session = match resolve_session(&state.pool, session_id).await {
        Ok(Some(session)) => session,
        Ok(None) => return not_found(session_id),
        Err(error) => return internal_error(error),
    };
    if let Err(response) = authorize_session(&auth, &session) {
        return response;
    }
    (
        StatusCode::OK,
        Json(post_compact_context_json(Some(&session), session_id)),
    )
        .into_response()
}

/// Helper for tests and task 20: list compaction events for a session in
/// chronological order as JSON values (includes fallback markers with empty
/// summary). The gap information is exposed as `gap: true` when
/// `summary_text` is empty (no PreCompact hook summary was recorded).
pub async fn list_compactions(
    pool: &DbPool,
    session_id: &str,
) -> Result<Vec<Value>, ProtocolError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT compaction_id, session_id, trigger_kind, from_event_id, to_event_id, summary_text, summary_tokens, pre_tokens, post_tokens, model, prompt_hash, created_at FROM compaction_events WHERE session_id = {} ORDER BY created_at, compaction_id",
        ph(dialect, 1)
    );
    type Row = (
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        String,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<String>,
        String,
    );
    let rows: Vec<Row> = fetch_all_proto!(pool, &sql, Row, [session_id]);
    Ok(rows
        .into_iter()
        .map(
            |(
                compaction_id,
                session_id,
                trigger_kind,
                from_event_id,
                to_event_id,
                summary_text,
                summary_tokens,
                pre_tokens,
                post_tokens,
                model,
                prompt_hash,
                created_at,
            )| {
                let gap = summary_text.is_empty() || compaction_id.starts_with("tc_");
                json!({
                    "compaction_id": compaction_id,
                    "session_id": session_id,
                    "trigger_kind": trigger_kind,
                    "from_event_id": from_event_id,
                    "to_event_id": to_event_id,
                    "summary_text": summary_text,
                    "gap": gap,
                    "summary_tokens": summary_tokens,
                    "pre_tokens": pre_tokens,
                    "post_tokens": post_tokens,
                    "model": model,
                    "prompt_hash": prompt_hash,
                    "created_at": created_at,
                })
            },
        )
        .collect())
}

/// Deterministic compaction marker id used by the tailer fallback (exposed
/// for tests). Format: `tc_<sha256(session_id:record_key)>`.
pub fn fallback_compaction_id(session_id: &str, record_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(session_id.as_bytes());
    hasher.update(b":");
    hasher.update(record_key.as_bytes());
    format!("tc_{}", hex::encode(hasher.finalize()))
}

/// Small helper to render a JSON request body map for internal callers.
pub fn compaction_input_from_map(map: &Map<String, Value>) -> CompactionInput {
    serde_json::from_value(Value::Object(map.clone())).unwrap_or_default()
}
