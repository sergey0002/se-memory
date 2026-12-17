//! Session registry, bindings and server-side MCP scope resolution (task 18).
//!
//! A session is a `chats(chat_type='session')` row linked by
//! `agent_sessions.chat_id`. Callers register a harness session by its
//! external id (`(harness, external_session_id)` is the idempotency key) and
//! create bindings that map a random bearer token (or a Matrix room/thread)
//! to that session. The plaintext binding token is returned once and only
//! its SHA-256 hash is stored; MCP requests are authenticated by that token
//! (variant B/C) or by Matrix room identity (variant A), so the agent/model
//! never supplies `session_id` for authorization.

use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::Error as SqlxError;

use crate::db::{DbError, DbPool, Dialect, is_mysql_duplicate};
use crate::hooks::{HookEngine, HookEvent};
use crate::ingest::HookTx;

/// Environment variable read by the per-session stdio launcher (variant C)
/// to identify the expected session.
pub const SESSION_ID_ENV: &str = "CHATSINK_SESSION_ID";
/// Environment variable carrying the binding token for the stdio wrapper
/// (variant C). Only the SHA-256 hash is ever stored server-side.
pub const SESSION_TOKEN_ENV: &str = "CHATSINK_SESSION_TOKEN";
/// Accepted alias for [`SESSION_TOKEN_ENV`] used by some launchers.
pub const SESSION_BINDING_TOKEN_ENV: &str = "CHATSINK_SESSION_BINDING_TOKEN";

const SESSION_SOURCE_PREFIX: &str = "sessions:";
const MAX_ID_CHARS: usize = 255;
const MAX_TOKEN_LIMIT: i64 = 100_000_000;

macro_rules! fetch_optional_row {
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

macro_rules! fetch_all_rows {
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

macro_rules! execute_rows {
    ($pool:expr, $sql:expr, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
            DbPool::Postgres(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
            DbPool::MySql(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
        }
    }};
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("invalid session field: {0}")]
    InvalidField(String),
    #[error("session not found: {0}")]
    SessionNotFound(String),
    #[error("project not found: {0}")]
    ProjectNotFound(String),
    #[error("parent session not found: {0}")]
    ParentNotFound(String),
    #[error("invalid binding token")]
    InvalidToken,
    #[error("binding has been revoked")]
    BindingRevoked,
    #[error("binding token does not belong to the expected session")]
    SessionMismatch,
    #[error("session binding token is required for stdio session scope")]
    MissingSessionToken,
    #[error("failed to generate binding token: {0}")]
    Rng(String),
    #[error("binding transport is not valid for this authentication channel")]
    TransportMismatch,
    #[error("active matrix binding already exists for this room/thread")]
    BindingConflict,
    #[error("project assignment hook rejected the change: {0}")]
    Hook(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AgentSession {
    pub session_id: String,
    pub chat_id: String,
    pub project_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub external_session_id: String,
    pub harness: String,
    pub agent_kind: String,
    pub cwd: Option<String>,
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub model: Option<String>,
    pub context_limit_tokens: Option<i64>,
    pub compact_threshold_tokens: Option<i64>,
    pub status: String,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Input for idempotent session registration. Repeated registration with the
/// same `(harness, external_session_id)` updates the existing row in place.
#[derive(Debug, Clone)]
pub struct RegisterSession {
    pub external_session_id: String,
    pub harness: String,
    pub project_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub agent_kind: Option<String>,
    pub cwd: Option<String>,
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub model: Option<String>,
    pub context_limit_tokens: Option<i64>,
    pub compact_threshold_tokens: Option<i64>,
    pub status: Option<String>,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub title: Option<String>,
}

impl RegisterSession {
    pub fn new(harness: impl Into<String>, external_session_id: impl Into<String>) -> Self {
        Self {
            external_session_id: external_session_id.into(),
            harness: harness.into(),
            project_id: None,
            parent_session_id: None,
            agent_kind: None,
            cwd: None,
            repo: None,
            branch: None,
            model: None,
            context_limit_tokens: None,
            compact_threshold_tokens: None,
            status: None,
            started_at: None,
            ended_at: None,
            title: None,
        }
    }
}

#[derive(Debug, Clone)]
struct ValidatedRegister {
    harness: String,
    external_session_id: String,
    project_id: Option<String>,
    parent_session_id: Option<String>,
    agent_kind: Option<String>,
    cwd: Option<String>,
    repo: Option<String>,
    branch: Option<String>,
    model: Option<String>,
    context_limit_tokens: Option<i64>,
    compact_threshold_tokens: Option<i64>,
    status: Option<String>,
    started_at: Option<String>,
    ended_at: Option<String>,
    title: Option<String>,
}

fn trim_nonempty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn validate_varchar_optional(
    raw: Option<&str>,
    field: &str,
    max: usize,
) -> Result<Option<String>, SessionError> {
    match raw.and_then(trim_nonempty) {
        Some(value) => {
            validate_required(&value, field, max)?;
            Ok(Some(value))
        }
        None => Ok(None),
    }
}

fn validate_timestamp_optional(
    raw: Option<&str>,
    field: &str,
) -> Result<Option<String>, SessionError> {
    match raw.and_then(trim_nonempty) {
        Some(value) => {
            validate_required(&value, field, 64)?;
            Ok(Some(value))
        }
        None => Ok(None),
    }
}

fn validate_token_limit(raw: Option<i64>, field: &str) -> Result<Option<i64>, SessionError> {
    if let Some(value) = raw {
        if value < 0 {
            return Err(SessionError::InvalidField(format!(
                "{field} must not be negative"
            )));
        }
        if value > MAX_TOKEN_LIMIT {
            return Err(SessionError::InvalidField(format!(
                "{field} exceeds {MAX_TOKEN_LIMIT}"
            )));
        }
    }
    Ok(raw)
}

fn validate_register(input: &RegisterSession) -> Result<ValidatedRegister, SessionError> {
    let harness = input.harness.trim().to_string();
    validate_harness(&harness)?;
    let external_session_id = input.external_session_id.trim().to_string();
    validate_required(&external_session_id, "external_session_id", MAX_ID_CHARS)?;
    let agent_kind = match input.agent_kind.as_deref() {
        Some(kind) => {
            let kind = kind.trim();
            validate_agent_kind(kind)?;
            Some(kind.to_string())
        }
        None => None,
    };
    let project_id =
        validate_varchar_optional(input.project_id.as_deref(), "project_id", MAX_ID_CHARS)?;
    let parent_session_id = validate_varchar_optional(
        input.parent_session_id.as_deref(),
        "parent_session_id",
        MAX_ID_CHARS,
    )?;
    let status = validate_varchar_optional(input.status.as_deref(), "status", 32)?;
    let branch = validate_varchar_optional(input.branch.as_deref(), "branch", 255)?;
    let model = validate_varchar_optional(input.model.as_deref(), "model", 255)?;
    let cwd = input.cwd.as_deref().and_then(trim_nonempty);
    let repo = input.repo.as_deref().and_then(trim_nonempty);
    let started_at = validate_timestamp_optional(input.started_at.as_deref(), "started_at")?;
    let ended_at = validate_timestamp_optional(input.ended_at.as_deref(), "ended_at")?;
    let title = input.title.as_deref().and_then(trim_nonempty);
    let context_limit_tokens =
        validate_token_limit(input.context_limit_tokens, "context_limit_tokens")?;
    let compact_threshold_tokens =
        validate_token_limit(input.compact_threshold_tokens, "compact_threshold_tokens")?;
    if let (Some(limit), Some(threshold)) = (context_limit_tokens, compact_threshold_tokens)
        && threshold > limit
    {
        return Err(SessionError::InvalidField(
            "compact_threshold_tokens must not exceed context_limit_tokens".to_string(),
        ));
    }
    Ok(ValidatedRegister {
        harness,
        external_session_id,
        project_id,
        parent_session_id,
        agent_kind,
        cwd,
        repo,
        branch,
        model,
        context_limit_tokens,
        compact_threshold_tokens,
        status,
        started_at,
        ended_at,
        title,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionBinding {
    pub binding_id: String,
    pub session_id: String,
    pub transport: String,
    pub mcp_session_id: Option<String>,
    pub client_name: Option<String>,
    pub room_id: Option<String>,
    pub thread_root_event_id: Option<String>,
    pub created_at: String,
    pub last_seen_at: Option<String>,
    pub revoked_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CreateBinding {
    pub session_id: String,
    pub transport: String,
    pub room_id: Option<String>,
    pub thread_root_event_id: Option<String>,
}

impl CreateBinding {
    pub fn new(session_id: impl Into<String>, transport: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            transport: transport.into(),
            room_id: None,
            thread_root_event_id: None,
        }
    }

    pub fn matrix_room(
        session_id: impl Into<String>,
        room_id: impl Into<String>,
        thread_root_event_id: Option<String>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            transport: "matrix".to_string(),
            room_id: Some(room_id.into()),
            thread_root_event_id,
        }
    }
}

/// Result of `create_binding`: the token is plaintext and returned exactly
/// once; only its SHA-256 hash is persisted. `Debug` redacts the token.
#[derive(Clone, PartialEq, Eq)]
pub struct CreatedBinding {
    pub binding: SessionBinding,
    pub token: String,
}

impl std::fmt::Debug for CreatedBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CreatedBinding")
            .field("binding", &self.binding)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Server-resolved request scope. Never built from tool arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionScope {
    pub session_id: String,
    pub chat_id: String,
    pub project_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub harness: String,
    pub agent_kind: String,
    pub status: String,
    pub binding_id: String,
    pub transport: String,
}

/// Launcher-provided stdio session environment (variant C). Both values are
/// optional at the env layer; when either is set the server validates the
/// binding token against `session_bindings` on startup/calls and fails closed.
#[derive(Clone, Default)]
pub struct StdioSessionEnv {
    pub session_id: Option<String>,
    pub token: Option<String>,
}

impl std::fmt::Debug for StdioSessionEnv {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StdioSessionEnv")
            .field("session_id", &self.session_id)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl StdioSessionEnv {
    pub fn new(session_id: Option<String>, token: Option<String>) -> Self {
        Self {
            session_id: normalize_optional(session_id),
            token: normalize_optional(token),
        }
    }

    /// Read the variant-C environment via an injected lookup (no process env
    /// mutation in tests). Blank values are treated as unset.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let session_id = lookup(SESSION_ID_ENV);
        let token = lookup(SESSION_TOKEN_ENV)
            .filter(|value| !value.trim().is_empty())
            .or_else(|| lookup(SESSION_BINDING_TOKEN_ENV));
        Self::new(session_id, token)
    }

    pub fn from_process_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn is_empty(&self) -> bool {
        self.session_id.is_none() && self.token.is_none()
    }

    /// Authenticate the launcher token and verify it maps to the expected
    /// session (if both were provided). Returns `Ok(None)` when no env scope
    /// was configured.
    pub async fn resolve(&self, pool: &DbPool) -> Result<Option<SessionScope>, SessionError> {
        if self.is_empty() {
            return Ok(None);
        }
        let Some(token) = self.token.as_deref().filter(|value| !value.is_empty()) else {
            return Err(SessionError::MissingSessionToken);
        };
        let scope = SessionRegistry::new(pool)
            .authenticate_token_for_transport(token, "stdio")
            .await?;
        if let Some(expected) = self.session_id.as_deref()
            && expected != scope.session_id
        {
            return Err(SessionError::SessionMismatch);
        }
        Ok(Some(scope))
    }
}

struct SessionRow {
    session_id: String,
    chat_id: String,
    project_id: Option<String>,
    parent_session_id: Option<String>,
    external_session_id: String,
    harness: String,
    agent_kind: String,
    cwd: Option<String>,
    repo: Option<String>,
    branch: Option<String>,
    model: Option<String>,
    context_limit_tokens: Option<i64>,
    compact_threshold_tokens: Option<i64>,
    status: String,
    started_at: String,
    ended_at: Option<String>,
    created_at: String,
    updated_at: String,
}

macro_rules! decode_session_row {
    ($row:expr) => {{
        use sqlx::Row as _;
        let row = $row;
        Ok::<SessionRow, sqlx::Error>(SessionRow {
            session_id: row.try_get("session_id")?,
            chat_id: row.try_get("chat_id")?,
            project_id: row.try_get("project_id")?,
            parent_session_id: row.try_get("parent_session_id")?,
            external_session_id: row.try_get("external_session_id")?,
            harness: row.try_get("harness")?,
            agent_kind: row.try_get("agent_kind")?,
            cwd: row.try_get("cwd")?,
            repo: row.try_get("repo")?,
            branch: row.try_get("branch")?,
            model: row.try_get("model")?,
            context_limit_tokens: row.try_get("context_limit_tokens")?,
            compact_threshold_tokens: row.try_get("compact_threshold_tokens")?,
            status: row.try_get("status")?,
            started_at: row.try_get("started_at")?,
            ended_at: row.try_get("ended_at")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    }};
}

macro_rules! fetch_session_optional {
    ($pool:expr, $sql:expr, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => {
                use sqlx::Row as _;
                let row = sqlx::query($sql)
                    $(.bind($bind))*
                    .fetch_optional(pool)
                    .await?;
                row.map(|row| -> Result<SessionRow, sqlx::Error> {
                    Ok(SessionRow {
                        session_id: row.try_get("session_id")?,
                        chat_id: row.try_get("chat_id")?,
                        project_id: row.try_get("project_id")?,
                        parent_session_id: row.try_get("parent_session_id")?,
                        external_session_id: row.try_get("external_session_id")?,
                        harness: row.try_get("harness")?,
                        agent_kind: row.try_get("agent_kind")?,
                        cwd: row.try_get("cwd")?,
                        repo: row.try_get("repo")?,
                        branch: row.try_get("branch")?,
                        model: row.try_get("model")?,
                        context_limit_tokens: row.try_get("context_limit_tokens")?,
                        compact_threshold_tokens: row.try_get("compact_threshold_tokens")?,
                        status: row.try_get("status")?,
                        started_at: row.try_get("started_at")?,
                        ended_at: row.try_get("ended_at")?,
                        created_at: row.try_get("created_at")?,
                        updated_at: row.try_get("updated_at")?,
                    })
                }).transpose()?
            }
            DbPool::Postgres(pool) => {
                use sqlx::Row as _;
                let row = sqlx::query($sql)
                    $(.bind($bind))*
                    .fetch_optional(pool)
                    .await?;
                row.map(|row| -> Result<SessionRow, sqlx::Error> {
                    Ok(SessionRow {
                        session_id: row.try_get("session_id")?,
                        chat_id: row.try_get("chat_id")?,
                        project_id: row.try_get("project_id")?,
                        parent_session_id: row.try_get("parent_session_id")?,
                        external_session_id: row.try_get("external_session_id")?,
                        harness: row.try_get("harness")?,
                        agent_kind: row.try_get("agent_kind")?,
                        cwd: row.try_get("cwd")?,
                        repo: row.try_get("repo")?,
                        branch: row.try_get("branch")?,
                        model: row.try_get("model")?,
                        context_limit_tokens: row.try_get("context_limit_tokens")?,
                        compact_threshold_tokens: row.try_get("compact_threshold_tokens")?,
                        status: row.try_get("status")?,
                        started_at: row.try_get("started_at")?,
                        ended_at: row.try_get("ended_at")?,
                        created_at: row.try_get("created_at")?,
                        updated_at: row.try_get("updated_at")?,
                    })
                }).transpose()?
            }
            DbPool::MySql(pool) => {
                use sqlx::Row as _;
                let row = sqlx::query($sql)
                    $(.bind($bind))*
                    .fetch_optional(pool)
                    .await?;
                row.map(|row| -> Result<SessionRow, sqlx::Error> {
                    Ok(SessionRow {
                        session_id: row.try_get("session_id")?,
                        chat_id: row.try_get("chat_id")?,
                        project_id: row.try_get("project_id")?,
                        parent_session_id: row.try_get("parent_session_id")?,
                        external_session_id: row.try_get("external_session_id")?,
                        harness: row.try_get("harness")?,
                        agent_kind: row.try_get("agent_kind")?,
                        cwd: row.try_get("cwd")?,
                        repo: row.try_get("repo")?,
                        branch: row.try_get("branch")?,
                        model: row.try_get("model")?,
                        context_limit_tokens: row.try_get("context_limit_tokens")?,
                        compact_threshold_tokens: row.try_get("compact_threshold_tokens")?,
                        status: row.try_get("status")?,
                        started_at: row.try_get("started_at")?,
                        ended_at: row.try_get("ended_at")?,
                        created_at: row.try_get("created_at")?,
                        updated_at: row.try_get("updated_at")?,
                    })
                }).transpose()?
            }
        }
    }};
}

type BindingRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
);

const SESSION_COLUMNS: &str = "session_id, chat_id, project_id, parent_session_id, \
    external_session_id, harness, agent_kind, cwd, repo, branch, model, \
    context_limit_tokens, compact_threshold_tokens, status, started_at, ended_at, \
    created_at, updated_at";

const BINDING_COLUMNS: &str = "binding_id, session_id, transport, mcp_session_id, \
    client_name, room_id, thread_root_event_id, created_at, last_seen_at, revoked_at";

fn now_iso() -> String {
    Utc::now().to_rfc3339()
}

fn p(dialect: Dialect, index: usize) -> String {
    dialect.placeholder(index)
}

fn placeholders(dialect: Dialect, count: usize) -> String {
    (1..=count)
        .map(|index| dialect.placeholder(index))
        .collect::<Vec<_>>()
        .join(", ")
}

fn normalize_optional(value: Option<String>) -> Option<String> {
    value
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
}

fn truncate_chars(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

fn session_from_row(row: SessionRow) -> AgentSession {
    AgentSession {
        session_id: row.session_id,
        chat_id: row.chat_id,
        project_id: row.project_id,
        parent_session_id: row.parent_session_id,
        external_session_id: row.external_session_id,
        harness: row.harness,
        agent_kind: row.agent_kind,
        cwd: row.cwd,
        repo: row.repo,
        branch: row.branch,
        model: row.model,
        context_limit_tokens: row.context_limit_tokens,
        compact_threshold_tokens: row.compact_threshold_tokens,
        status: row.status,
        started_at: row.started_at,
        ended_at: row.ended_at,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

fn binding_from_row(row: BindingRow) -> SessionBinding {
    SessionBinding {
        binding_id: row.0,
        session_id: row.1,
        transport: row.2,
        mcp_session_id: row.3,
        client_name: row.4,
        room_id: row.5,
        thread_root_event_id: row.6,
        created_at: row.7,
        last_seen_at: row.8,
        revoked_at: row.9,
    }
}

fn scope_from_session(session: &AgentSession, binding_id: &str, transport: &str) -> SessionScope {
    SessionScope {
        session_id: session.session_id.clone(),
        chat_id: session.chat_id.clone(),
        project_id: session.project_id.clone(),
        parent_session_id: session.parent_session_id.clone(),
        harness: session.harness.clone(),
        agent_kind: session.agent_kind.clone(),
        status: session.status.clone(),
        binding_id: binding_id.to_string(),
        transport: transport.to_string(),
    }
}

/// SHA-256 hex digest of a binding token. This is the only representation
/// persisted in `session_bindings.token_hash`.
pub fn hash_binding_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// Generate a cryptographically strong binding token (32 random bytes from
/// the OS CSPRNG, URL-safe hex with a short prefix).
pub fn generate_binding_token() -> Result<String, SessionError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| SessionError::Rng(error.to_string()))?;
    Ok(format!("csb_{}", hex::encode(bytes)))
}

fn is_unique_violation(error: &SqlxError) -> bool {
    if is_mysql_duplicate(error) {
        return true;
    }
    match error {
        SqlxError::Database(database) => {
            let code = database.code();
            let code = code.as_deref();
            matches!(
                code,
                Some("23505" | "2067" | "1555" | "SQLITE_CONSTRAINT_UNIQUE")
            )
        }
        _ => false,
    }
}

/// Core session registry / bindings repository.
macro_rules! register_tx_body {
    ($tx:expr, $dialect:expr, $hook_variant:ident, $input:expr, $now:expr, $hooks:expr) => {{
        let dialect: Dialect = $dialect;
        let input: &ValidatedRegister = $input;
        let now: &str = $now;

        if let Some(project_id) = input.project_id.as_deref() {
            let sql = format!(
                "SELECT COUNT(*) FROM projects WHERE project_id = {}",
                p(dialect, 1)
            );
            let count: i64 = sqlx::query_scalar(&sql)
                .bind(project_id)
                .fetch_one(&mut **$tx)
                .await?;
            if count == 0 {
                return Err(SessionError::ProjectNotFound(project_id.to_string()));
            }
        }
        if let Some(parent_id) = input.parent_session_id.as_deref() {
            let sql = format!(
                "SELECT COUNT(*) FROM agent_sessions WHERE session_id = {}",
                p(dialect, 1)
            );
            let count: i64 = sqlx::query_scalar(&sql)
                .bind(parent_id)
                .fetch_one(&mut **$tx)
                .await?;
            if count == 0 {
                return Err(SessionError::ParentNotFound(parent_id.to_string()));
            }
        }

        let find_sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE harness = {} AND external_session_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        let existing = sqlx::query(&find_sql)
            .bind(&input.harness)
            .bind(&input.external_session_id)
            .fetch_optional(&mut **$tx)
            .await?
            .map(|row| decode_session_row!(row).map(session_from_row))
            .transpose()?;

        let (session_id, chat_id) = if let Some(existing) = existing {
            let sql = session_update_sql(dialect);
            sqlx::query(&sql)
                .bind(input.project_id.as_deref())
                .bind(input.parent_session_id.as_deref())
                .bind(input.agent_kind.as_deref())
                .bind(input.cwd.as_deref())
                .bind(input.repo.as_deref())
                .bind(input.branch.as_deref())
                .bind(input.model.as_deref())
                .bind(input.context_limit_tokens)
                .bind(input.compact_threshold_tokens)
                .bind(input.status.as_deref())
                .bind(input.ended_at.as_deref())
                .bind(now)
                .bind(&existing.session_id)
                .execute(&mut **$tx)
                .await?;
            (existing.session_id, existing.chat_id)
        } else {
            let source_id = format!("{SESSION_SOURCE_PREFIX}{}", input.harness);
            let display_name = format!("Session harness {}", input.harness);
            let (_, source_conflict) = dialect
                .upsert_clause(&["source_id"], &["display_name", "updated_at"], false)
                .map_err(invalid_upsert)?;
            let source_sql = format!(
                "INSERT INTO sources (source_id, source_type, external_id, display_name, avatar_sha256, config, created_at, updated_at) VALUES ({}) {source_conflict}",
                placeholders(dialect, 8)
            );
            sqlx::query(&source_sql)
                .bind(&source_id)
                .bind("session")
                .bind(Some(input.harness.as_str()))
                .bind(Some(display_name.as_str()))
                .bind(Option::<&str>::None)
                .bind(Option::<&str>::None)
                .bind(now)
                .bind(now)
                .execute(&mut **$tx)
                .await?;

            let insert_title = input
                .title
                .as_deref()
                .unwrap_or(input.external_session_id.as_str());
            let (_, chat_conflict) = dialect
                .upsert_clause(
                    &["source_id", "external_id"],
                    &["chat_type", "updated_at"],
                    false,
                )
                .map_err(invalid_upsert)?;
            let chat_sql = format!(
                "INSERT INTO chats (chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at) VALUES ({}) {chat_conflict}",
                placeholders(dialect, 13)
            );
            let new_chat_id = crate::new_ulid();
            sqlx::query(&chat_sql)
                .bind(&new_chat_id)
                .bind(&source_id)
                .bind(Some(input.external_session_id.as_str()))
                .bind("session")
                .bind(Some(insert_title))
                .bind(Option::<&str>::None)
                .bind(Option::<&str>::None)
                .bind(false)
                .bind(Option::<i64>::None)
                .bind(Option::<&str>::None)
                .bind(Option::<&str>::None)
                .bind(now)
                .bind(now)
                .execute(&mut **$tx)
                .await?;
            let chat_select_sql = format!(
                "SELECT chat_id FROM chats WHERE source_id = {} AND external_id = {}",
                p(dialect, 1),
                p(dialect, 2)
            );
            let chat_id: String = sqlx::query_scalar(&chat_select_sql)
                .bind(&source_id)
                .bind(&input.external_session_id)
                .fetch_one(&mut **$tx)
                .await?;

            let session_id = crate::new_ulid();
            let insert_sql = format!(
                "INSERT INTO agent_sessions (session_id, chat_id, project_id, parent_session_id, \
                 external_session_id, harness, agent_kind, cwd, repo, branch, model, \
                 context_limit_tokens, compact_threshold_tokens, status, started_at, ended_at, \
                 created_at, updated_at) VALUES ({})",
                placeholders(dialect, 18)
            );
            let insert_sql = if dialect == Dialect::Sqlite || dialect == Dialect::Postgres {
                format!("{insert_sql} ON CONFLICT (harness, external_session_id) DO NOTHING")
            } else {
                format!("{insert_sql} ON DUPLICATE KEY UPDATE session_id = session_id")
            };
            let status = input.status.as_deref().unwrap_or("active");
            let started_at = input
                .started_at
                .as_deref()
                .unwrap_or(now)
                .to_string();
            sqlx::query(&insert_sql)
                .bind(&session_id)
                .bind(&chat_id)
                .bind(input.project_id.as_deref())
                .bind(input.parent_session_id.as_deref())
                .bind(&input.external_session_id)
                .bind(&input.harness)
                .bind(input.agent_kind.as_deref().unwrap_or("main"))
                .bind(input.cwd.as_deref())
                .bind(input.repo.as_deref())
                .bind(input.branch.as_deref())
                .bind(input.model.as_deref())
                .bind(input.context_limit_tokens)
                .bind(input.compact_threshold_tokens)
                .bind(status)
                .bind(&started_at)
                .bind(input.ended_at.as_deref())
                .bind(now)
                .bind(now)
                .execute(&mut **$tx)
                .await?;

            let row = sqlx::query(&find_sql)
                .bind(&input.harness)
                .bind(&input.external_session_id)
                .fetch_optional(&mut **$tx)
                .await?
                .ok_or_else(|| {
                    SessionError::SessionNotFound(format!(
                        "{}/{}",
                        input.harness, input.external_session_id
                    ))
                })?;
            let session = session_from_row(decode_session_row!(row)?);
            let update_sql = session_update_sql(dialect);
            sqlx::query(&update_sql)
                .bind(input.project_id.as_deref())
                .bind(input.parent_session_id.as_deref())
                .bind(input.agent_kind.as_deref())
                .bind(input.cwd.as_deref())
                .bind(input.repo.as_deref())
                .bind(input.branch.as_deref())
                .bind(input.model.as_deref())
                .bind(input.context_limit_tokens)
                .bind(input.compact_threshold_tokens)
                .bind(input.status.as_deref())
                .bind(input.ended_at.as_deref())
                .bind(now)
                .bind(&session.session_id)
                .execute(&mut **$tx)
                .await?;
            (session.session_id, session.chat_id)
        };

        if let Some(title) = input.title.as_deref() {
            let title_sql = format!(
                "UPDATE chats SET title = {}, updated_at = {} WHERE chat_id = {}",
                p(dialect, 1),
                p(dialect, 2),
                p(dialect, 3)
            );
            sqlx::query(&title_sql)
                .bind(title)
                .bind(now)
                .bind(&chat_id)
                .execute(&mut **$tx)
                .await?;
        }

        if let Some(project_id) = input.project_id.as_deref() {
            let rows_sql = format!(
                "SELECT project_id, role FROM project_chats WHERE chat_id = {}",
                p(dialect, 1)
            );
            let rows: Vec<(String, Option<String>)> = sqlx::query_as(&rows_sql)
                .bind(&chat_id)
                .fetch_all(&mut **$tx)
                .await?;
            let old_session_projects: Vec<String> = rows
                .iter()
                .filter(|(pid, role)| {
                    pid != project_id && role.as_deref() == Some("session")
                })
                .map(|(pid, _)| pid.clone())
                .collect();
            for old_project in &old_session_projects {
                let delete_sql = format!(
                    "DELETE FROM project_chats WHERE project_id = {} AND chat_id = {} AND role = {}",
                    p(dialect, 1),
                    p(dialect, 2),
                    p(dialect, 3)
                );
                sqlx::query(&delete_sql)
                    .bind(old_project)
                    .bind(&chat_id)
                    .bind("session")
                    .execute(&mut **$tx)
                    .await?;
            }
            let already_linked = rows
                .iter()
                .any(|(pid, _)| pid == project_id);
            let mut new_assigned = false;
            if !already_linked {
                let (_, conflict) = dialect
                    .upsert_clause(&["project_id", "chat_id"], &["role"], true)
                    .map_err(invalid_upsert)?;
                let insert_sql = format!(
                    "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ({}) {conflict}",
                    placeholders(dialect, 4)
                );
                let affected = sqlx::query(&insert_sql)
                    .bind(project_id)
                    .bind(&chat_id)
                    .bind("session")
                    .bind(now)
                    .execute(&mut **$tx)
                    .await?
                    .rows_affected();
                new_assigned = affected > 0;
            }
            if !old_session_projects.is_empty() || new_assigned {
                let count_sql = format!(
                    "SELECT COUNT(*) FROM project_chats WHERE chat_id = {}",
                    p(dialect, 1)
                );
                let count: i64 = sqlx::query_scalar(&count_sql)
                    .bind(&chat_id)
                    .fetch_one(&mut **$tx)
                    .await?;
                let target = if count == 1 {
                    Some(project_id)
                } else {
                    None
                };
                let recalc_sql = format!(
                    "UPDATE messages SET project_id = {} WHERE chat_id = {}",
                    p(dialect, 1),
                    p(dialect, 2)
                );
                sqlx::query(&recalc_sql)
                    .bind(target)
                    .bind(&chat_id)
                    .execute(&mut **$tx)
                    .await?;
                if let Some(engine) = $hooks {
                    for old_project in &old_session_projects {
                        let event = HookEvent::new(
                            "project.assigned",
                            serde_json::json!({
                                "project_id": old_project,
                                "chat_id": chat_id,
                            }),
                        );
                        let mut hook_tx = HookTx::$hook_variant(&mut **$tx);
                        engine
                            .emit_pre_commit(&mut hook_tx, std::slice::from_ref(&event))
                            .await
                            .map_err(|error| SessionError::Hook(error.to_string()))?;
                    }
                    if new_assigned {
                        let event = HookEvent::new(
                            "project.assigned",
                            serde_json::json!({
                                "project_id": project_id,
                                "chat_id": chat_id,
                            }),
                        );
                        let mut hook_tx = HookTx::$hook_variant(&mut **$tx);
                        engine
                            .emit_pre_commit(&mut hook_tx, std::slice::from_ref(&event))
                            .await
                            .map_err(|error| SessionError::Hook(error.to_string()))?;
                    }
                }
            }
        }

        let final_sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE session_id = {}",
            p(dialect, 1)
        );
        let row = sqlx::query(&final_sql)
            .bind(&session_id)
            .fetch_optional(&mut **$tx)
            .await?
            .ok_or_else(|| SessionError::SessionNotFound(session_id.clone()))?;
        Ok::<AgentSession, SessionError>(session_from_row(decode_session_row!(row)?))
    }};
}

macro_rules! finish_register_tx {
    ($tx:expr, $result:expr) => {{
        match $result {
            Ok(session) => {
                $tx.commit().await?;
                Ok(session)
            }
            Err(error) => {
                let _ = $tx.rollback().await;
                Err(error)
            }
        }
    }};
}

fn session_update_sql(dialect: Dialect) -> String {
    format!(
        "UPDATE agent_sessions SET \
         project_id = COALESCE({}, project_id), \
         parent_session_id = COALESCE({}, parent_session_id), \
         agent_kind = COALESCE({}, agent_kind), \
         cwd = COALESCE({}, cwd), \
         repo = COALESCE({}, repo), \
         branch = COALESCE({}, branch), \
         model = COALESCE({}, model), \
         context_limit_tokens = COALESCE({}, context_limit_tokens), \
         compact_threshold_tokens = COALESCE({}, compact_threshold_tokens), \
         status = COALESCE({}, status), \
         ended_at = COALESCE({}, ended_at), \
         updated_at = {} WHERE session_id = {}",
        p(dialect, 1),
        p(dialect, 2),
        p(dialect, 3),
        p(dialect, 4),
        p(dialect, 5),
        p(dialect, 6),
        p(dialect, 7),
        p(dialect, 8),
        p(dialect, 9),
        p(dialect, 10),
        p(dialect, 11),
        p(dialect, 12),
        p(dialect, 13)
    )
}

pub struct SessionRegistry<'a> {
    pool: &'a DbPool,
    hooks: Option<&'a HookEngine>,
}

impl<'a> SessionRegistry<'a> {
    pub fn new(pool: &'a DbPool) -> Self {
        Self { pool, hooks: None }
    }

    /// Registry that emits pre-commit `project.assigned` events through the
    /// hook engine when a session's project binding changes.
    pub fn with_hooks(pool: &'a DbPool, hooks: &'a HookEngine) -> Self {
        Self {
            pool,
            hooks: Some(hooks),
        }
    }

    /// Register or update a session by `(harness, external_session_id)` inside
    /// one transaction together with its synthetic source, session chat and
    /// project binding (reusing the `project.assigned`/recalc contract).
    pub async fn register(&self, input: RegisterSession) -> Result<AgentSession, SessionError> {
        let validated = validate_register(&input)?;
        let now = now_iso();
        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                let result = async {
                    register_tx_body!(
                        &mut tx,
                        Dialect::Sqlite,
                        Sqlite,
                        &validated,
                        &now,
                        self.hooks
                    )
                }
                .await;
                finish_register_tx!(tx, result)
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let result = async {
                    register_tx_body!(
                        &mut tx,
                        Dialect::Postgres,
                        Postgres,
                        &validated,
                        &now,
                        self.hooks
                    )
                }
                .await;
                finish_register_tx!(tx, result)
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let result = async {
                    register_tx_body!(&mut tx, Dialect::MySql, MySql, &validated, &now, self.hooks)
                }
                .await;
                finish_register_tx!(tx, result)
            }
        }
    }

    pub async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<Option<AgentSession>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE session_id = {}",
            p(dialect, 1)
        );
        let row = fetch_session_optional!(self.pool, &sql, [session_id]);
        Ok(row.map(session_from_row))
    }

    pub async fn find_session_by_external(
        &self,
        harness: &str,
        external_session_id: &str,
    ) -> Result<Option<AgentSession>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE harness = {} AND external_session_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        let row = fetch_session_optional!(self.pool, &sql, [harness, external_session_id]);
        Ok(row.map(session_from_row))
    }

    /// Resolve a session by external session id when it is unique across
    /// harnesses. Returns `None` when no row matches or when it is ambiguous.
    pub async fn find_session_by_external_any(
        &self,
        external_session_id: &str,
    ) -> Result<Option<AgentSession>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE external_session_id = {} ORDER BY created_at LIMIT 2",
            p(dialect, 1)
        );
        let rows: Vec<SessionRow> = match self.pool {
            DbPool::Sqlite(pool) => sqlx::query(&sql)
                .bind(external_session_id)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(|row| decode_session_row!(row))
                .collect::<Result<Vec<_>, sqlx::Error>>()?,
            DbPool::Postgres(pool) => sqlx::query(&sql)
                .bind(external_session_id)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(|row| decode_session_row!(row))
                .collect::<Result<Vec<_>, sqlx::Error>>()?,
            DbPool::MySql(pool) => sqlx::query(&sql)
                .bind(external_session_id)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(|row| decode_session_row!(row))
                .collect::<Result<Vec<_>, sqlx::Error>>()?,
        };
        if rows.len() == 1 {
            Ok(Some(session_from_row(rows.into_iter().next().unwrap())))
        } else {
            Ok(None)
        }
    }

    pub async fn find_session_by_chat(
        &self,
        chat_id: &str,
    ) -> Result<Option<AgentSession>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM agent_sessions WHERE chat_id = {}",
            p(dialect, 1)
        );
        let row = fetch_session_optional!(self.pool, &sql, [chat_id]);
        Ok(row.map(session_from_row))
    }

    /// Create a transport binding and return the plaintext token once.
    pub async fn create_binding(
        &self,
        input: CreateBinding,
    ) -> Result<CreatedBinding, SessionError> {
        let transport = input.transport.trim().to_ascii_lowercase();
        if !matches!(transport.as_str(), "matrix" | "http" | "stdio") {
            return Err(SessionError::InvalidField(format!(
                "unsupported binding transport '{transport}'"
            )));
        }
        let room_id = normalize_optional(input.room_id);
        let thread_root_event_id = normalize_optional(input.thread_root_event_id);
        if transport == "matrix" {
            let Some(room) = room_id.as_deref() else {
                return Err(SessionError::InvalidField(
                    "room_id is required for matrix bindings".to_string(),
                ));
            };
            validate_required(room, "room_id", MAX_ID_CHARS)?;
            if let Some(thread) = thread_root_event_id.as_deref() {
                validate_required(thread, "thread_root_event_id", MAX_ID_CHARS)?;
            }
        } else if room_id.is_some() || thread_root_event_id.is_some() {
            return Err(SessionError::InvalidField(
                "room_id/thread_root_event_id are only valid for matrix bindings".to_string(),
            ));
        }
        if self.get_session(&input.session_id).await?.is_none() {
            return Err(SessionError::SessionNotFound(input.session_id));
        }
        if transport == "matrix" {
            let dialect = self.pool.dialect();
            let sql = match thread_root_event_id.as_deref() {
                Some(_) => format!(
                    "SELECT binding_id FROM session_bindings \
                     WHERE transport = {} AND room_id = {} AND thread_root_event_id = {} \
                       AND revoked_at IS NULL LIMIT 1",
                    p(dialect, 1),
                    p(dialect, 2),
                    p(dialect, 3)
                ),
                None => format!(
                    "SELECT binding_id FROM session_bindings \
                     WHERE transport = {} AND room_id = {} AND thread_root_event_id IS NULL \
                       AND revoked_at IS NULL LIMIT 1",
                    p(dialect, 1),
                    p(dialect, 2)
                ),
            };
            let existing: Option<String> = match (thread_root_event_id.as_deref(), self.pool) {
                (Some(root), DbPool::Sqlite(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .bind(root)
                        .fetch_optional(pool)
                        .await?
                }
                (Some(root), DbPool::Postgres(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .bind(root)
                        .fetch_optional(pool)
                        .await?
                }
                (Some(root), DbPool::MySql(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .bind(root)
                        .fetch_optional(pool)
                        .await?
                }
                (None, DbPool::Sqlite(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .fetch_optional(pool)
                        .await?
                }
                (None, DbPool::Postgres(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .fetch_optional(pool)
                        .await?
                }
                (None, DbPool::MySql(pool)) => {
                    sqlx::query_scalar(&sql)
                        .bind("matrix")
                        .bind(room_id.as_deref())
                        .fetch_optional(pool)
                        .await?
                }
            };
            if existing.is_some() {
                return Err(SessionError::BindingConflict);
            }
        }

        let token = generate_binding_token()?;
        let token_hash = hash_binding_token(&token);
        let binding_id = crate::new_ulid();
        let mcp_session_id = crate::new_ulid();
        let now = now_iso();
        let dialect = self.pool.dialect();
        let sql = format!(
            "INSERT INTO session_bindings (binding_id, session_id, token_hash, transport, \
             mcp_session_id, client_name, room_id, thread_root_event_id, created_at, \
             last_seen_at, revoked_at) VALUES ({})",
            placeholders(dialect, 11)
        );
        match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query(&sql)
                    .bind(&binding_id)
                    .bind(&input.session_id)
                    .bind(&token_hash)
                    .bind(&transport)
                    .bind(&mcp_session_id)
                    .bind(Option::<&str>::None)
                    .bind(room_id.as_deref())
                    .bind(thread_root_event_id.as_deref())
                    .bind(&now)
                    .bind(Option::<&str>::None)
                    .bind(Option::<&str>::None)
                    .execute(pool)
                    .await
                    .map_err(map_binding_insert_error)?;
            }
            DbPool::Postgres(pool) => {
                sqlx::query(&sql)
                    .bind(&binding_id)
                    .bind(&input.session_id)
                    .bind(&token_hash)
                    .bind(&transport)
                    .bind(&mcp_session_id)
                    .bind(Option::<&str>::None)
                    .bind(room_id.as_deref())
                    .bind(thread_root_event_id.as_deref())
                    .bind(&now)
                    .bind(Option::<&str>::None)
                    .bind(Option::<&str>::None)
                    .execute(pool)
                    .await
                    .map_err(map_binding_insert_error)?;
            }
            DbPool::MySql(pool) => {
                sqlx::query(&sql)
                    .bind(&binding_id)
                    .bind(&input.session_id)
                    .bind(&token_hash)
                    .bind(&transport)
                    .bind(&mcp_session_id)
                    .bind(Option::<&str>::None)
                    .bind(room_id.as_deref())
                    .bind(thread_root_event_id.as_deref())
                    .bind(&now)
                    .bind(Option::<&str>::None)
                    .bind(Option::<&str>::None)
                    .execute(pool)
                    .await
                    .map_err(map_binding_insert_error)?;
            }
        }
        Ok(CreatedBinding {
            binding: SessionBinding {
                binding_id,
                session_id: input.session_id,
                transport,
                mcp_session_id: Some(mcp_session_id),
                client_name: None,
                room_id,
                thread_root_event_id,
                created_at: now,
                last_seen_at: None,
                revoked_at: None,
            },
            token,
        })
    }

    pub async fn get_binding(
        &self,
        binding_id: &str,
    ) -> Result<Option<SessionBinding>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {BINDING_COLUMNS} FROM session_bindings WHERE binding_id = {}",
            p(dialect, 1)
        );
        let row: Option<BindingRow> =
            fetch_optional_row!(self.pool, &sql, BindingRow, [binding_id]);
        Ok(row.map(binding_from_row))
    }

    pub async fn find_binding_by_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<SessionBinding>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {BINDING_COLUMNS} FROM session_bindings WHERE token_hash = {}",
            p(dialect, 1)
        );
        let row: Option<BindingRow> =
            fetch_optional_row!(self.pool, &sql, BindingRow, [token_hash]);
        Ok(row.map(binding_from_row))
    }

    pub async fn list_bindings_for_session(
        &self,
        session_id: &str,
    ) -> Result<Vec<SessionBinding>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {BINDING_COLUMNS} FROM session_bindings WHERE session_id = {} ORDER BY created_at, binding_id",
            p(dialect, 1)
        );
        let rows: Vec<BindingRow> = fetch_all_rows!(self.pool, &sql, BindingRow, [session_id]);
        Ok(rows.into_iter().map(binding_from_row).collect())
    }

    /// Revoke a binding; returns whether an active binding was updated.
    pub async fn revoke_binding(&self, binding_id: &str) -> Result<bool, SessionError> {
        let dialect = self.pool.dialect();
        let now = now_iso();
        let sql = format!(
            "UPDATE session_bindings SET revoked_at = {} WHERE binding_id = {} AND revoked_at IS NULL",
            p(dialect, 1),
            p(dialect, 2)
        );
        let affected = execute_rows!(self.pool, &sql, [&now, binding_id]);
        Ok(affected > 0)
    }

    pub async fn revoke_token(&self, token: &str) -> Result<bool, SessionError> {
        let Some(binding) = self
            .find_binding_by_token_hash(&hash_binding_token(token))
            .await?
        else {
            return Ok(false);
        };
        self.revoke_binding(&binding.binding_id).await
    }

    /// Authenticate a non-Matrix binding token on every request/call.
    /// Rejects revoked bindings and updates `last_seen_at`. Matrix bindings
    /// are scoped to room identity and are never accepted as bearer tokens.
    pub async fn authenticate_token(&self, token: &str) -> Result<SessionScope, SessionError> {
        self.authenticate_token_for_transports(token, &["http", "stdio"])
            .await
    }

    /// Authenticate a binding token that must belong to the given transport
    /// (`http` for MCP HTTP/Bearer, `stdio` for the variant-C env wrapper).
    pub async fn authenticate_token_for_transport(
        &self,
        token: &str,
        transport: &str,
    ) -> Result<SessionScope, SessionError> {
        self.authenticate_token_for_transports(token, &[transport])
            .await
    }

    async fn authenticate_token_for_transports(
        &self,
        token: &str,
        allowed_transports: &[&str],
    ) -> Result<SessionScope, SessionError> {
        let token = token.trim();
        if token.is_empty() {
            return Err(SessionError::InvalidToken);
        }
        let token_hash = hash_binding_token(token);
        let Some(binding) = self.find_binding_by_token_hash(&token_hash).await? else {
            return Err(SessionError::InvalidToken);
        };
        if binding.revoked_at.is_some() {
            return Err(SessionError::BindingRevoked);
        }
        if !allowed_transports.contains(&binding.transport.as_str()) {
            return Err(SessionError::TransportMismatch);
        }
        self.scope_for_active_binding(&binding).await
    }

    /// HTTP authentication entry point: only `http` bindings are accepted,
    /// additionally records the transport `Mcp-Session-Id` header when present
    /// (audit only).
    pub async fn authenticate_http_token(
        &self,
        token: &str,
        mcp_session_id: Option<&str>,
    ) -> Result<SessionScope, SessionError> {
        let scope = self.authenticate_token_for_transport(token, "http").await?;
        if let Some(mcp_session_id) = mcp_session_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let truncated = truncate_chars(mcp_session_id, MAX_ID_CHARS);
            let dialect = self.pool.dialect();
            let sql = format!(
                "UPDATE session_bindings SET mcp_session_id = {} WHERE binding_id = {}",
                p(dialect, 1),
                p(dialect, 2)
            );
            execute_rows!(
                self.pool,
                &sql,
                [Some(truncated.as_str()), &scope.binding_id]
            );
        }
        Ok(scope)
    }

    /// Re-validate an already resolved HTTP scope by binding id on a tool
    /// call (defense in depth on top of per-request auth middleware).
    pub async fn verify_binding(&self, binding_id: &str) -> Result<SessionScope, SessionError> {
        let Some(binding) = self.get_binding(binding_id).await? else {
            return Err(SessionError::InvalidToken);
        };
        self.scope_for_active_binding(&binding).await
    }

    async fn scope_for_active_binding(
        &self,
        binding: &SessionBinding,
    ) -> Result<SessionScope, SessionError> {
        if binding.revoked_at.is_some() {
            return Err(SessionError::BindingRevoked);
        }
        let session = self
            .get_session(&binding.session_id)
            .await?
            .ok_or_else(|| SessionError::SessionNotFound(binding.session_id.clone()))?;
        let now = now_iso();
        let dialect = self.pool.dialect();
        let sql = format!(
            "UPDATE session_bindings SET last_seen_at = {} WHERE binding_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        execute_rows!(self.pool, &sql, [&now, &binding.binding_id]);
        Ok(scope_from_session(
            &session,
            &binding.binding_id,
            &binding.transport,
        ))
    }

    /// Record `initialize.clientInfo.name` as telemetry only; it never affects
    /// scope or authorization.
    pub async fn record_client_name(
        &self,
        binding_id: &str,
        client_name: Option<&str>,
    ) -> Result<(), SessionError> {
        let Some(client_name) = client_name.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(());
        };
        let truncated = truncate_chars(client_name, MAX_ID_CHARS);
        let dialect = self.pool.dialect();
        let sql = format!(
            "UPDATE session_bindings SET client_name = {} WHERE binding_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        execute_rows!(self.pool, &sql, [Some(truncated.as_str()), binding_id]);
        Ok(())
    }

    /// Variant A: resolve an active Matrix binding by room id and (for
    /// threaded sessions) thread root event id. Returns `None` if no binding
    /// matches; touch updates `last_seen_at` like other transports.
    pub async fn resolve_matrix(
        &self,
        room_id: &str,
        thread_root_event_id: Option<&str>,
    ) -> Result<Option<SessionScope>, SessionError> {
        let dialect = self.pool.dialect();
        let sql = match thread_root_event_id {
            Some(_) => format!(
                "SELECT binding_id FROM session_bindings \
                 WHERE transport = {} AND room_id = {} AND thread_root_event_id = {} \
                   AND revoked_at IS NULL \
                 ORDER BY created_at DESC, binding_id DESC LIMIT 1",
                p(dialect, 1),
                p(dialect, 2),
                p(dialect, 3)
            ),
            None => format!(
                "SELECT binding_id FROM session_bindings \
                 WHERE transport = {} AND room_id = {} AND thread_root_event_id IS NULL \
                   AND revoked_at IS NULL \
                 ORDER BY created_at DESC, binding_id DESC LIMIT 1",
                p(dialect, 1),
                p(dialect, 2)
            ),
        };
        let binding_id: Option<String> = match (thread_root_event_id, self.pool) {
            (Some(root), DbPool::Sqlite(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .bind(root)
                    .fetch_optional(pool)
                    .await?
            }
            (Some(root), DbPool::Postgres(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .bind(root)
                    .fetch_optional(pool)
                    .await?
            }
            (Some(root), DbPool::MySql(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .bind(root)
                    .fetch_optional(pool)
                    .await?
            }
            (None, DbPool::Sqlite(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .fetch_optional(pool)
                    .await?
            }
            (None, DbPool::Postgres(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .fetch_optional(pool)
                    .await?
            }
            (None, DbPool::MySql(pool)) => {
                sqlx::query_scalar(&sql)
                    .bind("matrix")
                    .bind(room_id)
                    .fetch_optional(pool)
                    .await?
            }
        };
        let Some(binding_id) = binding_id else {
            return Ok(None);
        };
        let Some(binding) = self.get_binding(&binding_id).await? else {
            return Ok(None);
        };
        Ok(Some(self.scope_for_active_binding(&binding).await?))
    }
}

fn validate_harness(harness: &str) -> Result<(), SessionError> {
    if harness.is_empty() || harness.len() > 64 {
        return Err(SessionError::InvalidField(
            "harness must be 1..=64 characters".to_string(),
        ));
    }
    if !harness
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == '.')
    {
        return Err(SessionError::InvalidField(
            "harness may contain only ASCII letters, digits, '_', '-' and '.'".to_string(),
        ));
    }
    Ok(())
}

fn validate_required(value: &str, field: &str, max: usize) -> Result<(), SessionError> {
    if value.is_empty() {
        return Err(SessionError::InvalidField(format!(
            "{field} must not be empty"
        )));
    }
    if value.chars().count() > max {
        return Err(SessionError::InvalidField(format!(
            "{field} exceeds {max} characters"
        )));
    }
    Ok(())
}

fn validate_agent_kind(kind: &str) -> Result<(), SessionError> {
    if !matches!(kind, "main" | "subagent" | "reviewer" | "worker") {
        return Err(SessionError::InvalidField(format!(
            "unsupported agent_kind '{kind}'"
        )));
    }
    Ok(())
}

fn invalid_upsert(error: DbError) -> SessionError {
    SessionError::Db(error)
}

fn map_binding_insert_error(error: SqlxError) -> SessionError {
    if is_unique_violation(&error) {
        SessionError::InvalidField("binding token hash collision".to_string())
    } else {
        SessionError::Sqlx(error)
    }
}
