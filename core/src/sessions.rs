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

macro_rules! fetch_one_scalar {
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
/// once; only its SHA-256 hash is persisted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedBinding {
    pub binding: SessionBinding,
    pub token: String,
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
        let scope = SessionRegistry::new(pool).authenticate_token(token).await?;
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
pub struct SessionRegistry<'a> {
    pool: &'a DbPool,
}

impl<'a> SessionRegistry<'a> {
    pub fn new(pool: &'a DbPool) -> Self {
        Self { pool }
    }

    /// Register or update a session by `(harness, external_session_id)`.
    /// Creates a synthetic per-harness source and a `chats(chat_type='session')`
    /// row on first registration; repeated calls return the same session_id
    /// and chat_id without creating duplicates.
    pub async fn register(&self, input: RegisterSession) -> Result<AgentSession, SessionError> {
        let harness = input.harness.trim().to_string();
        let external_session_id = input.external_session_id.trim().to_string();
        validate_harness(&harness)?;
        validate_required(&external_session_id, "external_session_id", MAX_ID_CHARS)?;
        let agent_kind = match input.agent_kind.as_deref() {
            Some(kind) => {
                validate_agent_kind(kind)?;
                Some(kind.to_string())
            }
            None => None,
        };
        if let Some(status) = input.status.as_deref() {
            validate_required(status.trim(), "status", 32)?;
        }
        if let Some(project_id) = input.project_id.as_deref() {
            validate_required(project_id.trim(), "project_id", MAX_ID_CHARS)?;
            let count = fetch_one_scalar!(
                self.pool,
                &format!(
                    "SELECT COUNT(*) FROM projects WHERE project_id = {}",
                    p(self.pool.dialect(), 1)
                ),
                i64,
                [project_id]
            );
            if count == 0 {
                return Err(SessionError::ProjectNotFound(project_id.to_string()));
            }
        }
        if let Some(parent_id) = input.parent_session_id.as_deref() {
            validate_required(parent_id.trim(), "parent_session_id", MAX_ID_CHARS)?;
            if self.get_session(parent_id).await?.is_none() {
                return Err(SessionError::ParentNotFound(parent_id.to_string()));
            }
        }

        let now = now_iso();
        let dialect = self.pool.dialect();

        if let Some(existing) = self
            .find_session_by_external(&harness, &external_session_id)
            .await?
        {
            self.apply_session_update(&existing.session_id, &input, agent_kind.as_deref(), &now)
                .await?;
            let updated = self
                .get_session(&existing.session_id)
                .await?
                .ok_or_else(|| SessionError::SessionNotFound(existing.session_id.clone()))?;
            if let Some(project_id) = input.project_id.as_deref() {
                self.sync_project_chat(&updated.chat_id, project_id, &now)
                    .await?;
            }
            return Ok(updated);
        }

        // First registration (or a race with one): upsert the synthetic
        // source and session chat by their natural keys, then insert the
        // session with conflict-do-nothing so concurrent callers converge on
        // one row.
        let source_id = format!("{SESSION_SOURCE_PREFIX}{harness}");
        let display_name = format!("Session harness {harness}");
        let (_, source_conflict) = dialect
            .upsert_clause(&["source_id"], &["display_name", "updated_at"], false)
            .map_err(invalid_upsert)?;
        let source_sql = format!(
            "INSERT INTO sources (source_id, source_type, external_id, display_name, avatar_sha256, config, created_at, updated_at) VALUES ({}) {source_conflict}",
            placeholders(dialect, 8)
        );
        execute_rows!(
            self.pool,
            &source_sql,
            [
                &source_id,
                "session",
                Some(harness.as_str()),
                Some(display_name.as_str()),
                Option::<&str>::None,
                Option::<&str>::None,
                &now,
                &now
            ]
        );

        let title = input
            .title
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(external_session_id.as_str());
        let (_, chat_conflict) = dialect
            .upsert_clause(
                &["source_id", "external_id"],
                &["chat_type", "title", "updated_at"],
                false,
            )
            .map_err(invalid_upsert)?;
        let chat_sql = format!(
            "INSERT INTO chats (chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at) VALUES ({}) {chat_conflict}",
            placeholders(dialect, 13)
        );
        let new_chat_id = crate::new_ulid();
        execute_rows!(
            self.pool,
            &chat_sql,
            [
                &new_chat_id,
                &source_id,
                Some(external_session_id.as_str()),
                "session",
                Some(title),
                Option::<&str>::None,
                Option::<&str>::None,
                false,
                Option::<i64>::None,
                Option::<&str>::None,
                Option::<&str>::None,
                &now,
                &now
            ]
        );
        let chat_sql_select = format!(
            "SELECT chat_id FROM chats WHERE source_id = {} AND external_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        let chat_id = fetch_one_scalar!(
            self.pool,
            &chat_sql_select,
            String,
            [&source_id, &external_session_id]
        );

        let session_id = crate::new_ulid();
        let connect = format!(
            "INSERT INTO agent_sessions (session_id, chat_id, project_id, parent_session_id, \
             external_session_id, harness, agent_kind, cwd, repo, branch, model, \
             context_limit_tokens, compact_threshold_tokens, status, started_at, ended_at, \
             created_at, updated_at) VALUES ({})",
            placeholders(dialect, 18)
        );
        let connect = if dialect == Dialect::Sqlite || dialect == Dialect::Postgres {
            format!("{connect} ON CONFLICT (harness, external_session_id) DO NOTHING")
        } else {
            format!("{connect} ON DUPLICATE KEY UPDATE session_id = session_id")
        };
        let status = input
            .status
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("active");
        let started_at = input
            .started_at
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| now.clone());
        execute_rows!(
            self.pool,
            &connect,
            [
                &session_id,
                &chat_id,
                input.project_id.as_deref(),
                input.parent_session_id.as_deref(),
                &external_session_id,
                &harness,
                agent_kind.as_deref().unwrap_or("main"),
                input.cwd.as_deref(),
                input.repo.as_deref(),
                input.branch.as_deref(),
                input.model.as_deref(),
                input.context_limit_tokens,
                input.compact_threshold_tokens,
                status,
                &started_at,
                input.ended_at.as_deref(),
                &now,
                &now
            ]
        );

        // The conflict-do-nothing path may have converged on a concurrent
        // caller's row; re-read and apply the same coalescing update.
        let session = self
            .find_session_by_external(&harness, &external_session_id)
            .await?
            .ok_or_else(|| {
                SessionError::SessionNotFound(format!("{harness}/{external_session_id}"))
            })?;
        self.apply_session_update(&session.session_id, &input, agent_kind.as_deref(), &now)
            .await?;
        let session = self
            .get_session(&session.session_id)
            .await?
            .ok_or_else(|| SessionError::SessionNotFound(session.session_id.clone()))?;
        if let Some(project_id) = input.project_id.as_deref() {
            self.sync_project_chat(&session.chat_id, project_id, &now)
                .await?;
        }
        Ok(session)
    }

    async fn apply_session_update(
        &self,
        session_id: &str,
        input: &RegisterSession,
        agent_kind: Option<&str>,
        now: &str,
    ) -> Result<(), SessionError> {
        let dialect = self.pool.dialect();
        let sql = format!(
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
        );
        let status = input
            .status
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        execute_rows!(
            self.pool,
            &sql,
            [
                input.project_id.as_deref(),
                input.parent_session_id.as_deref(),
                agent_kind,
                input.cwd.as_deref(),
                input.repo.as_deref(),
                input.branch.as_deref(),
                input.model.as_deref(),
                input.context_limit_tokens,
                input.compact_threshold_tokens,
                status,
                input.ended_at.as_deref(),
                now,
                session_id
            ]
        );
        Ok(())
    }

    async fn sync_project_chat(
        &self,
        chat_id: &str,
        project_id: &str,
        now: &str,
    ) -> Result<(), SessionError> {
        let dialect = self.pool.dialect();
        let delete_sql = format!(
            "DELETE FROM project_chats WHERE chat_id = {} AND role = {} AND project_id <> {}",
            p(dialect, 1),
            p(dialect, 2),
            p(dialect, 3)
        );
        execute_rows!(self.pool, &delete_sql, [chat_id, "session", project_id]);
        let (_, conflict) = dialect
            .upsert_clause(&["project_id", "chat_id"], &["role", "assigned_at"], false)
            .map_err(invalid_upsert)?;
        let upsert_sql = format!(
            "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ({}) {conflict}",
            placeholders(dialect, 4)
        );
        execute_rows!(
            self.pool,
            &upsert_sql,
            [project_id, chat_id, "session", now]
        );
        // Keep the denormalized fast-path consistent with the documented
        // single-project/zero-or-multi-project rule.
        let count = fetch_one_scalar!(
            self.pool,
            &format!(
                "SELECT COUNT(*) FROM project_chats WHERE chat_id = {}",
                p(dialect, 1)
            ),
            i64,
            [chat_id]
        );
        let target = if count == 1 { Some(project_id) } else { None };
        let update_sql = format!(
            "UPDATE messages SET project_id = {} WHERE chat_id = {}",
            p(dialect, 1),
            p(dialect, 2)
        );
        execute_rows!(self.pool, &update_sql, [target, chat_id]);
        Ok(())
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

    /// Authenticate a binding token on every request/call. Rejects revoked
    /// bindings and updates `last_seen_at`.
    pub async fn authenticate_token(&self, token: &str) -> Result<SessionScope, SessionError> {
        let token = token.trim();
        if token.is_empty() {
            return Err(SessionError::InvalidToken);
        }
        let token_hash = hash_binding_token(token);
        let Some(binding) = self.find_binding_by_token_hash(&token_hash).await? else {
            return Err(SessionError::InvalidToken);
        };
        self.scope_for_active_binding(&binding).await
    }

    /// HTTP authentication entry point: additionally records the transport
    /// `Mcp-Session-Id` header when present (audit only).
    pub async fn authenticate_http_token(
        &self,
        token: &str,
        mcp_session_id: Option<&str>,
    ) -> Result<SessionScope, SessionError> {
        let scope = self.authenticate_token(token).await?;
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
