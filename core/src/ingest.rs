//! Matrix event normalization and the single transactional write path.
//!
//! The normalizer deliberately uses `serde_json::Value` instead of `ruma`:
//! ingestion only needs a small stable subset of the Matrix event envelope,
//! while preserving the original JSON is important for forward compatibility.

use crate::db::{DbPool, Dialect, is_mysql_duplicate};
use crate::repo::{RepoError, SendTxn};
use async_trait::async_trait;
use serde_json::{Value, json};
use sqlx::{MySql, Postgres, Sqlite, Transaction};

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("invalid Matrix event: {0}")]
    InvalidEvent(String),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Repo(#[from] RepoError),
    #[error("ingest hook rejected the batch: {0}")]
    Hook(#[from] HookError),
}

#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedEvent {
    pub event_id: String,
    pub chat: String,
    pub sender: Option<String>,
    pub event_type: String,
    pub ts: i64,
    pub state_key: Option<String>,
    pub json: Value,
    pub content: Value,
}

impl NormalizedEvent {
    /// Parse the fields needed by ingestion from a Matrix event envelope.
    ///
    /// For imports, `external_id` is converted to the stable
    /// `import:{source_id}:{external_id}` key (even if the payload includes a
    /// Matrix event ID).
    pub fn from_matrix(
        source_id: &str,
        provenance: &str,
        event: Value,
        external_id: Option<&str>,
    ) -> Result<Self, IngestError> {
        let object = event
            .as_object()
            .ok_or_else(|| IngestError::InvalidEvent("event must be a JSON object".into()))?;

        let event_id = if provenance == "import" {
            let external_id = external_id.filter(|id| !id.is_empty()).ok_or_else(|| {
                IngestError::InvalidEvent("import event requires external_id".into())
            })?;
            deterministic_import_event_id(source_id, external_id)
        } else {
            object
                .get("event_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    IngestError::InvalidEvent(
                        "event_id is required outside import provenance".into(),
                    )
                })?
        };
        let chat = object
            .get("room_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| IngestError::InvalidEvent("room_id is required".into()))?
            .to_owned();
        let event_type = object
            .get("type")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| IngestError::InvalidEvent("type is required".into()))?
            .to_owned();
        let ts = object
            .get("origin_server_ts")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                IngestError::InvalidEvent("origin_server_ts must be an integer".into())
            })?;
        let sender = object
            .get("sender")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let state_key = object
            .get("state_key")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let content = object.get("content").cloned().unwrap_or_else(|| json!({}));

        Ok(Self {
            event_id,
            chat,
            sender,
            event_type,
            ts,
            state_key,
            json: event,
            content,
        })
    }
}

/// Stable import key shared by bulk importers and live tailers.
pub fn deterministic_import_event_id(source_id: &str, external_id: &str) -> String {
    format!("import:{source_id}:{external_id}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookOutcome {
    Continue,
    Rollback,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct HookError {
    pub message: String,
    /// Optional audit context for failures that need to be recorded after the
    /// ingest transaction has been rolled back.
    pub failure: Option<HookFailure>,
}

impl HookError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            failure: None,
        }
    }

    pub fn with_failure(mut self, failure: HookFailure) -> Self {
        self.failure = Some(failure);
        self
    }
}

/// Durable audit data for a failed hook invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookFailure {
    pub hook: String,
    pub plugin: String,
    pub event_id: Option<String>,
    pub error: String,
}

/// Transaction handle passed to `pre_commit` hooks: the hook runs inside the
/// batch SQL transaction and can perform fast DB writes atomically with the
/// ingested events (task 08). Higher layers match on the active backend.
pub enum HookTx<'a> {
    Sqlite(&'a mut sqlx::SqliteConnection),
    Postgres(&'a mut sqlx::PgConnection),
    MySql(&'a mut sqlx::MySqlConnection),
}

impl HookTx<'_> {
    pub fn dialect(&self) -> Dialect {
        match self {
            HookTx::Sqlite(_) => Dialect::Sqlite,
            HookTx::Postgres(_) => Dialect::Postgres,
            HookTx::MySql(_) => Dialect::MySql,
        }
    }

    /// Execute parameterless SQL inside the open batch transaction. Hooks
    /// with typed queries can match on the public enum variants instead.
    pub async fn execute(&mut self, sql: &str) -> Result<(), sqlx::Error> {
        match self {
            HookTx::Sqlite(conn) => {
                sqlx::query(sql).execute(&mut **conn).await?;
            }
            HookTx::Postgres(conn) => {
                sqlx::query(sql).execute(&mut **conn).await?;
            }
            HookTx::MySql(conn) => {
                sqlx::query(sql).execute(&mut **conn).await?;
            }
        }
        Ok(())
    }
}

/// Stable hook seam for task 08. `pre_commit` runs inside the batch
/// transaction (receives [`HookTx`]); `post_commit` runs only after a
/// successful commit and must not fail the ingest.
#[async_trait]
pub trait HookDispatcher: Send + Sync {
    async fn pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        events: &[NormalizedEvent],
    ) -> Result<HookOutcome, HookError>;

    async fn post_commit(&self, events: &[NormalizedEvent]);

    /// Called only after ingest has rolled back its transaction. Dispatchers
    /// that own an audit pool can persist rollback failures here. Kept
    /// optional to preserve existing HookDispatcher implementations.
    async fn after_rollback(&self, _failure: &HookFailure) {}

    /// Called after a successful commit for each newly stored attachment.
    /// This is the post-commit `attachment.stored` trigger (spec §9.1) used by
    /// media processing and other subscribers. Default is a no-op so existing
    /// dispatchers keep compiling.
    async fn post_commit_attachments(&self, _attachments: &[StoredAttachment]) {}
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHookDispatcher;

#[async_trait]
impl HookDispatcher for NoopHookDispatcher {
    async fn pre_commit(
        &self,
        _tx: &mut HookTx<'_>,
        _events: &[NormalizedEvent],
    ) -> Result<HookOutcome, HookError> {
        Ok(HookOutcome::Continue)
    }

    async fn post_commit(&self, _events: &[NormalizedEvent]) {}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestReport {
    /// Number of events newly stored by this call (duplicates excluded).
    pub inserted_events: usize,
    /// Number of new message projections created by this call.
    pub projected_messages: usize,
}

/// Newly inserted attachment plus the CAS metadata needed for the
/// post-commit `attachment.stored` hook payload (spec §9.1). Collected inside
/// the ingest transaction and emitted only after a successful commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredAttachment {
    pub attachment_id: String,
    pub event_id: String,
    pub sha256: String,
    pub disk_path: String,
    pub mime: String,
}

pub struct Ingestor<'a, H = NoopHookDispatcher> {
    pool: &'a DbPool,
    hooks: H,
}

impl<'a> Ingestor<'a, NoopHookDispatcher> {
    pub fn new(pool: &'a DbPool) -> Self {
        Self {
            pool,
            hooks: NoopHookDispatcher,
        }
    }
}

impl<'a, H: HookDispatcher> Ingestor<'a, H> {
    pub fn with_hooks(pool: &'a DbPool, hooks: H) -> Self {
        Self { pool, hooks }
    }

    /// Persist one source/provenance batch atomically. The source row must
    /// already exist; source registration belongs to bootstrap/connectors.
    pub async fn ingest(
        &self,
        source_id: &str,
        provenance: &str,
        events: &[NormalizedEvent],
    ) -> Result<IngestReport, IngestError> {
        let (report, attachments) = match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                let (report, attachments) =
                    write_batch_sqlite(&mut tx, self.pool.dialect(), source_id, provenance, events)
                        .await?;
                {
                    let mut hook_tx = HookTx::Sqlite(&mut tx);
                    if let Err(error) = run_pre_commit(&self.hooks, &mut hook_tx, events).await {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                (report, attachments)
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let (report, attachments) = write_batch_postgres(
                    &mut tx,
                    self.pool.dialect(),
                    source_id,
                    provenance,
                    events,
                )
                .await?;
                {
                    let mut hook_tx = HookTx::Postgres(&mut tx);
                    if let Err(error) = run_pre_commit(&self.hooks, &mut hook_tx, events).await {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                (report, attachments)
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let (report, attachments) =
                    write_batch_mysql(&mut tx, self.pool.dialect(), source_id, provenance, events)
                        .await?;
                {
                    let mut hook_tx = HookTx::MySql(&mut tx);
                    if let Err(error) = run_pre_commit(&self.hooks, &mut hook_tx, events).await {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                (report, attachments)
            }
        };
        self.hooks.post_commit(events).await;
        if !attachments.is_empty() {
            self.hooks.post_commit_attachments(&attachments).await;
        }
        Ok(report)
    }

    /// Atomically reserve a CS API send transaction and ingest its event.
    /// An existing key returns its original event id without invoking hooks or
    /// writing any part of the retry payload.
    pub async fn ingest_send(
        &self,
        source_id: &str,
        event: &NormalizedEvent,
        send: &SendTxn,
    ) -> Result<String, IngestError> {
        let event_id = send.event_id.as_deref().ok_or_else(|| {
            IngestError::InvalidEvent("send transaction requires event_id".into())
        })?;
        if event_id != event.event_id {
            return Err(IngestError::InvalidEvent(
                "send transaction event_id does not match normalized event".into(),
            ));
        }

        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                if let Some(existing) = reserve_send_sqlite(&mut tx, send).await? {
                    tx.rollback().await?;
                    return Ok(existing);
                }
                let (_, attachments) = write_batch_sqlite(
                    &mut tx,
                    self.pool.dialect(),
                    source_id,
                    "live",
                    std::slice::from_ref(event),
                )
                .await?;
                {
                    let mut hook_tx = HookTx::Sqlite(&mut tx);
                    if let Err(error) =
                        run_pre_commit(&self.hooks, &mut hook_tx, std::slice::from_ref(event)).await
                    {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                self.hooks.post_commit(std::slice::from_ref(event)).await;
                if !attachments.is_empty() {
                    self.hooks.post_commit_attachments(&attachments).await;
                }
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if let Some(existing) = reserve_send_postgres(&mut tx, send).await? {
                    tx.rollback().await?;
                    return Ok(existing);
                }
                let (_, attachments) = write_batch_postgres(
                    &mut tx,
                    self.pool.dialect(),
                    source_id,
                    "live",
                    std::slice::from_ref(event),
                )
                .await?;
                {
                    let mut hook_tx = HookTx::Postgres(&mut tx);
                    if let Err(error) =
                        run_pre_commit(&self.hooks, &mut hook_tx, std::slice::from_ref(event)).await
                    {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                self.hooks.post_commit(std::slice::from_ref(event)).await;
                if !attachments.is_empty() {
                    self.hooks.post_commit_attachments(&attachments).await;
                }
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                if let Some(existing) = reserve_send_mysql(&mut tx, send).await? {
                    tx.rollback().await?;
                    return Ok(existing);
                }
                let (_, attachments) = write_batch_mysql(
                    &mut tx,
                    self.pool.dialect(),
                    source_id,
                    "live",
                    std::slice::from_ref(event),
                )
                .await?;
                {
                    let mut hook_tx = HookTx::MySql(&mut tx);
                    if let Err(error) =
                        run_pre_commit(&self.hooks, &mut hook_tx, std::slice::from_ref(event)).await
                    {
                        tx.rollback().await?;
                        if let Some(failure) = &error.failure {
                            self.hooks.after_rollback(failure).await;
                        }
                        return Err(error.into());
                    }
                }
                tx.commit().await?;
                self.hooks.post_commit(std::slice::from_ref(event)).await;
                if !attachments.is_empty() {
                    self.hooks.post_commit_attachments(&attachments).await;
                }
            }
        }
        Ok(event_id.to_owned())
    }
}

async fn reserve_send_sqlite(
    tx: &mut Transaction<'_, Sqlite>,
    send: &SendTxn,
) -> Result<Option<String>, IngestError> {
    let inserted: Option<String> = sqlx::query_scalar(
        "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) \
         VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (token_hash, user_id, room_id, event_type, txn_id) \
         DO NOTHING RETURNING txn_id",
    )
    .bind(&send.token_hash)
    .bind(&send.user_id)
    .bind(&send.room_id)
    .bind(&send.event_type)
    .bind(&send.txn_id)
    .bind(send.event_id.as_deref())
    .fetch_optional(&mut **tx)
    .await?;
    if inserted.is_some() {
        Ok(None)
    } else {
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT event_id FROM core_send_txns WHERE token_hash = ? AND user_id = ? AND room_id = ? AND event_type = ? AND txn_id = ?",
        )
        .bind(&send.token_hash)
        .bind(&send.user_id)
        .bind(&send.room_id)
        .bind(&send.event_type)
        .bind(&send.txn_id)
        .fetch_optional(&mut **tx)
        .await?;
        existing.map(Some).ok_or_else(|| {
            IngestError::InvalidEvent("send transaction conflict has no stored event_id".into())
        })
    }
}

async fn reserve_send_postgres(
    tx: &mut Transaction<'_, Postgres>,
    send: &SendTxn,
) -> Result<Option<String>, IngestError> {
    let inserted: Option<String> = sqlx::query_scalar(
        "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (token_hash, user_id, room_id, event_type, txn_id) \
         DO NOTHING RETURNING txn_id",
    )
    .bind(&send.token_hash)
    .bind(&send.user_id)
    .bind(&send.room_id)
    .bind(&send.event_type)
    .bind(&send.txn_id)
    .bind(send.event_id.as_deref())
    .fetch_optional(&mut **tx)
    .await?;
    if inserted.is_some() {
        Ok(None)
    } else {
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT event_id FROM core_send_txns WHERE token_hash = $1 AND user_id = $2 AND room_id = $3 AND event_type = $4 AND txn_id = $5",
        )
        .bind(&send.token_hash)
        .bind(&send.user_id)
        .bind(&send.room_id)
        .bind(&send.event_type)
        .bind(&send.txn_id)
        .fetch_optional(&mut **tx)
        .await?;
        existing.map(Some).ok_or_else(|| {
            IngestError::InvalidEvent("send transaction conflict has no stored event_id".into())
        })
    }
}

async fn reserve_send_mysql(
    tx: &mut Transaction<'_, MySql>,
    send: &SendTxn,
) -> Result<Option<String>, IngestError> {
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT event_id FROM core_send_txns WHERE token_hash = ? AND user_id = ? AND room_id = ? AND event_type = ? AND txn_id = ? FOR UPDATE",
    )
    .bind(&send.token_hash)
    .bind(&send.user_id)
    .bind(&send.room_id)
    .bind(&send.event_type)
    .bind(&send.txn_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(existing) = existing {
        return Ok(Some(existing));
    }
    sqlx::query(
        "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(&send.token_hash)
    .bind(&send.user_id)
    .bind(&send.room_id)
    .bind(&send.event_type)
    .bind(&send.txn_id)
    .bind(send.event_id.as_deref())
    .execute(&mut **tx)
    .await?;
    Ok(None)
}

async fn run_pre_commit<H: HookDispatcher>(
    hooks: &H,
    tx: &mut HookTx<'_>,
    events: &[NormalizedEvent],
) -> Result<(), HookError> {
    match hooks.pre_commit(tx, events).await? {
        HookOutcome::Continue => Ok(()),
        HookOutcome::Rollback => Err(HookError::new("hook requested rollback")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EventKind {
    Message,
    Replacement,
    Redaction,
    Member,
    RoomName,
    RoomTopic,
    Reaction,
    Other,
}

fn event_kind(event: &NormalizedEvent) -> EventKind {
    match event.event_type.as_str() {
        "m.room.message"
            if event
                .content
                .get("m.relates_to")
                .and_then(|rel| rel.get("rel_type"))
                .and_then(Value::as_str)
                == Some("m.replace") =>
        {
            EventKind::Replacement
        }
        "m.room.message" => EventKind::Message,
        "m.room.redaction" => EventKind::Redaction,
        "m.room.member" => EventKind::Member,
        "m.room.name" => EventKind::RoomName,
        "m.room.topic" => EventKind::RoomTopic,
        "m.reaction" => EventKind::Reaction,
        _ => EventKind::Other,
    }
}

fn conflict_nothing(dialect: Dialect, key: &str) -> String {
    if dialect == Dialect::MySql {
        let first_key = key.split(',').next().unwrap_or(key).trim();
        format!("ON DUPLICATE KEY UPDATE {first_key} = {first_key}")
    } else {
        format!("ON CONFLICT ({key}) DO NOTHING")
    }
}

fn placeholders(dialect: Dialect, count: usize) -> String {
    placeholders_from(dialect, 1, count)
}

fn placeholders_from(dialect: Dialect, first: usize, count: usize) -> String {
    (first..first + count)
        .map(|index| dialect.placeholder(index))
        .collect::<Vec<_>>()
        .join(", ")
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn ts_to_iso(ts: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ts)
        .map(|time| time.to_rfc3339())
        .unwrap_or_else(|| ts.to_string())
}

fn message_fields(event: &NormalizedEvent) -> (String, Option<String>, Option<String>) {
    let content = if event_kind(event) == EventKind::Replacement {
        event.content.get("m.new_content").unwrap_or(&event.content)
    } else {
        &event.content
    };
    let matrix_type = content
        .get("msgtype")
        .and_then(Value::as_str)
        .unwrap_or("m.text");
    let msg_type = match matrix_type {
        "m.text" | "m.notice" | "m.emote" => "text",
        "m.image" => "image",
        "m.file" => "file",
        "m.audio" => "audio",
        "m.video" => "video",
        other => other.strip_prefix("m.").unwrap_or(other),
    }
    .to_owned();
    let body = content
        .get("body")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mxc = event
        .content
        .get("url")
        .and_then(Value::as_str)
        .or_else(|| {
            event
                .content
                .get("file")
                .and_then(|file| file.get("url"))
                .and_then(Value::as_str)
        })
        .filter(|url| url.starts_with("mxc://"))
        .map(str::to_owned);
    (msg_type, body, mxc)
}

fn reply_and_thread(event: &NormalizedEvent) -> (Option<String>, Option<String>) {
    let relation = event.content.get("m.relates_to");
    let thread_root = relation
        .filter(|rel| rel.get("rel_type").and_then(Value::as_str) == Some("m.thread"))
        .and_then(|rel| rel.get("event_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let reply = relation
        .and_then(|rel| rel.get("m.in_reply_to"))
        .and_then(|reply| reply.get("event_id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| thread_root.clone());
    (reply, thread_root)
}

fn metadata(event: &NormalizedEvent, mxc: Option<&str>) -> String {
    let mut value = json!({
        "content": event.content,
        "mxc": mxc,
    });
    // Transcript tailer events carry role/kind/session metadata under
    // `content.transcript`; flatten those keys to top-level `messages.metadata`
    // (`metadata.role = user|assistant|tool`, no separate role column).
    if let Some(transcript) = event.content.get("transcript").and_then(Value::as_object)
        && let Some(meta) = value.as_object_mut()
    {
        for (key, entry) in transcript {
            meta.insert(key.clone(), entry.clone());
        }
    }
    serde_json::to_string(&value).expect("serde_json::Value serialization is infallible")
}

fn redacts(event: &NormalizedEvent) -> Option<&str> {
    event
        .json
        .get("redacts")
        .or_else(|| event.content.get("redacts"))
        .and_then(Value::as_str)
}

fn is_membership_join(event: &NormalizedEvent) -> bool {
    event.content.get("membership").and_then(Value::as_str) == Some("join")
}

fn event_subject(event: &NormalizedEvent) -> Option<&str> {
    event.state_key.as_deref().or(event.sender.as_deref())
}

/// Generate backend-specific chat/participant resolvers over a concrete open
/// transaction connection. Lookup covers both unique constraints (the
/// source-local natural key and the primary key), so rows pre-created by
/// `Repository` with a ULID PK or a NULL `external_id` are reused instead of
/// causing PK/FK/UNIQUE conflicts.
macro_rules! define_ingest_resolvers {
    ($chat_fn:ident, $participant_fn:ident, $connection:ty) => {
        async fn $chat_fn(
            tx: &mut $connection,
            dialect: Dialect,
            source_id: &str,
            external_id: &str,
        ) -> Result<String, sqlx::Error> {
            let by_external_sql = format!(
                "SELECT chat_id FROM chats WHERE source_id = {} AND external_id = {}",
                dialect.placeholder(1),
                dialect.placeholder(2)
            );
            if let Some(chat_id) = sqlx::query_scalar::<_, String>(&by_external_sql)
                .bind(source_id)
                .bind(external_id)
                .fetch_optional(&mut *tx)
                .await?
            {
                return Ok(chat_id);
            }
            let by_pk_sql = format!(
                "SELECT chat_id FROM chats WHERE chat_id = {}",
                dialect.placeholder(1)
            );
            if let Some(chat_id) = sqlx::query_scalar::<_, String>(&by_pk_sql)
                .bind(external_id)
                .fetch_optional(&mut *tx)
                .await?
            {
                return Ok(chat_id);
            }
            let created_at = now();
            let insert_sql = format!(
                "INSERT INTO chats (chat_id, source_id, external_id, chat_type, is_archived, created_at, updated_at) VALUES ({}, {}, {}, 'room', FALSE, {}, {})",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4),
                dialect.placeholder(5)
            );
            sqlx::query(&insert_sql)
                .bind(external_id)
                .bind(source_id)
                .bind(external_id)
                .bind(&created_at)
                .bind(&created_at)
                .execute(&mut *tx)
                .await?;
            Ok(external_id.to_owned())
        }

        async fn $participant_fn(
            tx: &mut $connection,
            dialect: Dialect,
            source_id: &str,
            external_id: &str,
        ) -> Result<String, sqlx::Error> {
            let by_external_sql = format!(
                "SELECT participant_id FROM participants WHERE source_id = {} AND external_id = {}",
                dialect.placeholder(1),
                dialect.placeholder(2)
            );
            if let Some(participant_id) = sqlx::query_scalar::<_, String>(&by_external_sql)
                .bind(source_id)
                .bind(external_id)
                .fetch_optional(&mut *tx)
                .await?
            {
                return Ok(participant_id);
            }
            let by_pk_sql = format!(
                "SELECT participant_id FROM participants WHERE participant_id = {}",
                dialect.placeholder(1)
            );
            if let Some(participant_id) = sqlx::query_scalar::<_, String>(&by_pk_sql)
                .bind(external_id)
                .fetch_optional(&mut *tx)
                .await?
            {
                return Ok(participant_id);
            }
            let created_at = now();
            let insert_sql = format!(
                "INSERT INTO participants (participant_id, source_id, external_id, is_bot, created_at, updated_at) VALUES ({}, {}, {}, FALSE, {}, {})",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4),
                dialect.placeholder(5)
            );
            sqlx::query(&insert_sql)
                .bind(external_id)
                .bind(source_id)
                .bind(external_id)
                .bind(&created_at)
                .bind(&created_at)
                .execute(&mut *tx)
                .await?;
            Ok(external_id.to_owned())
        }
    };
}

define_ingest_resolvers!(
    resolve_chat_sqlite,
    resolve_participant_sqlite,
    sqlx::SqliteConnection
);
define_ingest_resolvers!(
    resolve_chat_postgres,
    resolve_participant_postgres,
    sqlx::PgConnection
);
define_ingest_resolvers!(
    resolve_chat_mysql,
    resolve_participant_mysql,
    sqlx::MySqlConnection
);

macro_rules! write_batch {
    ($tx:expr, $dialect:expr, $source_id:expr, $provenance:expr, $events:expr, $resolve_chat:path, $resolve_participant:path) => {{
        let mut report = IngestReport::default();
        let mut stored_attachments: Vec<StoredAttachment> = Vec::new();
        let dialect = $dialect;
        let mut chat_cache: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let mut participant_cache: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for event in $events {
            let chat_id = if let Some(chat_id) = chat_cache.get(&event.chat) {
                chat_id.clone()
            } else {
                let chat_id = $resolve_chat(&mut **$tx, dialect, $source_id, &event.chat).await?;
                chat_cache.insert(event.chat.clone(), chat_id.clone());
                chat_id
            };

            let sender_id = if let Some(sender) = event.sender.as_deref() {
                let participant_id = if let Some(participant_id) = participant_cache.get(sender) {
                    participant_id.clone()
                } else {
                    let participant_id =
                        $resolve_participant(&mut **$tx, dialect, $source_id, sender).await?;
                    participant_cache.insert(sender.to_owned(), participant_id.clone());
                    participant_id
                };
                Some(participant_id)
            } else {
                None
            };

            let subject = if event_kind(event) == EventKind::Member {
                event_subject(event)
            } else {
                None
            };
            let subject_id = if let Some(subject) = subject {
                Some(
                    if let Some(participant_id) = participant_cache.get(subject) {
                        participant_id.clone()
                    } else {
                        let participant_id =
                            $resolve_participant(&mut **$tx, dialect, $source_id, subject).await?;
                        participant_cache.insert(subject.to_owned(), participant_id.clone());
                        participant_id
                    },
                )
            } else {
                None
            };

            for participant_id in [sender_id.as_deref(), subject_id.as_deref()]
                .into_iter()
                .flatten()
            {
                let association_insert = format!(
                    "INSERT INTO chat_participants (chat_id, participant_id) VALUES ({}, {}) {}",
                    dialect.placeholder(1),
                    dialect.placeholder(2),
                    conflict_nothing(dialect, "chat_id, participant_id")
                );
                sqlx::query(&association_insert)
                    .bind(&chat_id)
                    .bind(participant_id)
                    .execute(&mut **$tx)
                    .await?;
            }

            let raw_json = serde_json::to_string(&event.json)
                .expect("serde_json::Value serialization is infallible");
            let inserted = if dialect == Dialect::MySql {
                // MySQL with FIND_ROWS reports 1 for both inserted and
                // duplicate no-op ON DUPLICATE KEY rows. Detect duplicates
                // explicitly inside the same transaction instead.
                let existing: Option<String> = sqlx::query_scalar(&format!(
                    "SELECT event_id FROM events WHERE event_id = {} FOR UPDATE",
                    dialect.placeholder(1)
                ))
                .bind(&event.event_id)
                .fetch_optional(&mut **$tx)
                .await?;
                if existing.is_some() {
                    false
                } else {
                    let event_insert = format!(
                        "INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES ({})",
                        placeholders(dialect, 8)
                    );
                    match sqlx::query(&event_insert)
                        .bind(&event.event_id)
                        .bind(&chat_id)
                        .bind(sender_id.as_deref())
                        .bind(&event.event_type)
                        .bind(event.ts)
                        .bind(now())
                        .bind($provenance)
                        .bind(raw_json)
                        .execute(&mut **$tx)
                        .await
                    {
                        Ok(_) => true,
                        Err(error) if is_mysql_duplicate(&error) => false,
                        Err(error) => return Err(error.into()),
                    }
                }
            } else {
                let event_insert = format!(
                    "INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES ({}) {} RETURNING event_id",
                    placeholders(dialect, 8),
                    conflict_nothing(dialect, "event_id")
                );
                let stored: Option<String> = sqlx::query_scalar(&event_insert)
                    .bind(&event.event_id)
                    .bind(&chat_id)
                    .bind(sender_id.as_deref())
                    .bind(&event.event_type)
                    .bind(event.ts)
                    .bind(now())
                    .bind($provenance)
                    .bind(raw_json)
                    .fetch_optional(&mut **$tx)
                    .await?;
                stored.is_some()
            };
            if !inserted {
                continue;
            }
            report.inserted_events += 1;

            let activity_sql = format!(
                "UPDATE chats SET last_activity_ts = CASE WHEN last_activity_ts IS NULL OR last_activity_ts < {} THEN {} ELSE last_activity_ts END, updated_at = {} WHERE chat_id = {}",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4)
            );
            sqlx::query(&activity_sql)
                .bind(event.ts)
                .bind(event.ts)
                .bind(now())
                .bind(&chat_id)
                .execute(&mut **$tx)
                .await?;

            match event_kind(event) {
                EventKind::Member => {
                    if let Some(participant_id) = subject_id.as_deref() {
                        if event
                            .content
                            .as_object()
                            .is_some_and(|content| content.contains_key("displayname"))
                        {
                            let update_participant = format!(
                                "UPDATE participants SET display_name = {}, updated_at = {} WHERE participant_id = {}",
                                dialect.placeholder(1),
                                dialect.placeholder(2),
                                dialect.placeholder(3)
                            );
                            sqlx::query(&update_participant)
                                .bind(event.content.get("displayname").and_then(Value::as_str))
                                .bind(now())
                                .bind(participant_id)
                                .execute(&mut **$tx)
                                .await?;
                        }
                        let membership = event.content.get("membership").and_then(Value::as_str);
                        let joined_at = is_membership_join(event).then(|| ts_to_iso(event.ts));
                        let left_at = (!is_membership_join(event)
                            && matches!(membership, Some("leave" | "ban")))
                        .then(|| ts_to_iso(event.ts));
                        let update_membership = format!(
                            "UPDATE chat_participants SET role = {}, joined_at = CASE WHEN {} = 'join' THEN {} ELSE joined_at END, left_at = CASE WHEN {} IN ('leave', 'ban') THEN {} WHEN {} = 'join' THEN NULL ELSE left_at END WHERE chat_id = {} AND participant_id = {}",
                            dialect.placeholder(1),
                            dialect.placeholder(2),
                            dialect.placeholder(3),
                            dialect.placeholder(4),
                            dialect.placeholder(5),
                            dialect.placeholder(6),
                            dialect.placeholder(7),
                            dialect.placeholder(8)
                        );
                        sqlx::query(&update_membership)
                            .bind(membership)
                            .bind(membership)
                            .bind(joined_at)
                            .bind(membership)
                            .bind(left_at)
                            .bind(membership)
                            .bind(&chat_id)
                            .bind(participant_id)
                            .execute(&mut **$tx)
                            .await?;
                    }
                }
                EventKind::RoomName | EventKind::RoomTopic => {
                    let (column, field) = if event_kind(event) == EventKind::RoomName {
                        ("title", "name")
                    } else {
                        ("topic", "topic")
                    };
                    let update_room = format!(
                        "UPDATE chats SET {column} = {}, updated_at = {} WHERE chat_id = {}",
                        dialect.placeholder(1),
                        dialect.placeholder(2),
                        dialect.placeholder(3)
                    );
                    sqlx::query(&update_room)
                        .bind(event.content.get(field).and_then(Value::as_str))
                        .bind(now())
                        .bind(&chat_id)
                        .execute(&mut **$tx)
                        .await?;
                }
                EventKind::Message => {
                    let (msg_type, body, mxc) = message_fields(event);
                    let (reply, thread_root) = reply_and_thread(event);
                    let project_sql = format!(
                        "SELECT project_id FROM project_chats WHERE chat_id = {}",
                        dialect.placeholder(1)
                    );
                    let project_ids: Vec<String> = sqlx::query_scalar(&project_sql)
                        .bind(&chat_id)
                        .fetch_all(&mut **$tx)
                        .await?;
                    let project_id = (project_ids.len() == 1).then(|| project_ids[0].clone());
                    let metadata = metadata(event, mxc.as_deref());
                    let message_inserted = if dialect == Dialect::MySql {
                        let existing: Option<String> = sqlx::query_scalar(&format!(
                            "SELECT event_id FROM messages WHERE event_id = {} FOR UPDATE",
                            dialect.placeholder(1)
                        ))
                        .bind(&event.event_id)
                        .fetch_optional(&mut **$tx)
                        .await?;
                        if existing.is_some() {
                            false
                        } else {
                            let message_insert = format!(
                                "INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, reply_to_event_id, thread_root_id, is_edited, is_deleted, edit_ts, provenance, project_id, metadata) VALUES ({}, FALSE, FALSE, NULL, {})",
                                placeholders(dialect, 8),
                                placeholders_from(dialect, 9, 3)
                            );
                            match sqlx::query(&message_insert)
                                .bind(&event.event_id)
                                .bind(&chat_id)
                                .bind(sender_id.as_deref())
                                .bind(event.ts)
                                .bind(&msg_type)
                                .bind(body.as_deref())
                                .bind(reply.as_deref())
                                .bind(thread_root.as_deref())
                                .bind($provenance)
                                .bind(project_id.as_deref())
                                .bind(&metadata)
                                .execute(&mut **$tx)
                                .await
                            {
                                Ok(_) => true,
                                Err(error) if is_mysql_duplicate(&error) => false,
                                Err(error) => return Err(error.into()),
                            }
                        }
                    } else {
                        let message_insert = format!(
                            "INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, reply_to_event_id, thread_root_id, is_edited, is_deleted, edit_ts, provenance, project_id, metadata) VALUES ({}, FALSE, FALSE, NULL, {}) {} RETURNING event_id",
                            placeholders(dialect, 8),
                            placeholders_from(dialect, 9, 3),
                            conflict_nothing(dialect, "event_id")
                        );
                        let stored: Option<String> = sqlx::query_scalar(&message_insert)
                            .bind(&event.event_id)
                            .bind(&chat_id)
                            .bind(sender_id.as_deref())
                            .bind(event.ts)
                            .bind(&msg_type)
                            .bind(body.as_deref())
                            .bind(reply.as_deref())
                            .bind(thread_root.as_deref())
                            .bind($provenance)
                            .bind(project_id.as_deref())
                            .bind(&metadata)
                            .fetch_optional(&mut **$tx)
                            .await?;
                        stored.is_some()
                    };
                    if message_inserted {
                        report.projected_messages += 1;
                    }
                    if let Some(mentions) = event.content.get("mentions").and_then(Value::as_array) {
                        for mention in mentions {
                            let external_id = match mention {
                                Value::String(text) => {
                                    let trimmed = text.trim();
                                    (!trimmed.is_empty()).then(|| trimmed.to_string())
                                }
                                Value::Object(object) => object
                                    .get("id")
                                    .or_else(|| object.get("external_id"))
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|value| !value.is_empty())
                                    .map(str::to_string),
                                _ => None,
                            };
                            let Some(external_id) = external_id else {
                                continue;
                            };
                            let participant_id = if let Some(participant_id) =
                                participant_cache.get(&external_id)
                            {
                                participant_id.clone()
                            } else {
                                let participant_id = $resolve_participant(
                                    &mut **$tx,
                                    dialect,
                                    $source_id,
                                    &external_id,
                                )
                                .await?;
                                participant_cache.insert(external_id, participant_id.clone());
                                participant_id
                            };
                            let mention_insert = format!(
                                "INSERT INTO mentions (event_id, participant_id) VALUES ({}, {}) {}",
                                dialect.placeholder(1),
                                dialect.placeholder(2),
                                conflict_nothing(dialect, "event_id, participant_id")
                            );
                            sqlx::query(&mention_insert)
                                .bind(&event.event_id)
                                .bind(&participant_id)
                                .execute(&mut **$tx)
                                .await?;
                        }
                    }
                    // Imported events may carry an explicit list of
                    // attachments (multiple Discord files / Telegram media).
                    // The standard single-mxc path below stays unchanged for
                    // live Matrix events.
                    if let Some(import_attachments) = event
                        .content
                        .get("import_attachments")
                        .and_then(Value::as_array)
                    {
                        for (index, item) in import_attachments.iter().enumerate() {
                            let Some(mxc_uri) = item
                                .get("mxc")
                                .or_else(|| item.get("url"))
                                .and_then(Value::as_str)
                                .filter(|url| url.starts_with("mxc://"))
                            else {
                                continue;
                            };
                            let map_sql = format!(
                                "SELECT m.sha256, f.disk_path, f.mime_type FROM core_media_map m JOIN files f ON f.sha256 = m.sha256 WHERE m.mxc = {}",
                                dialect.placeholder(1)
                            );
                            let media: Option<(String, String, String)> = sqlx::query_as(&map_sql)
                                .bind(mxc_uri)
                                .fetch_optional(&mut **$tx)
                                .await?;
                            if let Some((sha256, disk_path, mime)) = media {
                                let role = item
                                    .get("role")
                                    .and_then(Value::as_str)
                                    .unwrap_or(if msg_type == "image" { "image" } else { "file" });
                                let filename = item
                                    .get("filename")
                                    .or_else(|| item.get("source_path"))
                                    .and_then(Value::as_str);
                                let attachment_id = format!("{}:att:{}", event.event_id, index);
                                let attachment_insert = format!(
                                    "INSERT INTO attachments (attachment_id, event_id, sha256, filename, role) VALUES ({}) {}",
                                    placeholders(dialect, 5),
                                    conflict_nothing(dialect, "attachment_id")
                                );
                                sqlx::query(&attachment_insert)
                                    .bind(&attachment_id)
                                    .bind(&event.event_id)
                                    .bind(&sha256)
                                    .bind(filename)
                                    .bind(role)
                                    .execute(&mut **$tx)
                                    .await?;
                                stored_attachments.push(StoredAttachment {
                                    attachment_id,
                                    event_id: event.event_id.clone(),
                                    sha256,
                                    disk_path,
                                    mime,
                                });
                            }
                        }
                    } else if let Some(mxc) = mxc {
                        let map_sql = format!(
                            "SELECT m.sha256, f.disk_path, f.mime_type FROM core_media_map m JOIN files f ON f.sha256 = m.sha256 WHERE m.mxc = {}",
                            dialect.placeholder(1)
                        );
                        let media: Option<(String, String, String)> = sqlx::query_as(&map_sql)
                            .bind(&mxc)
                            .fetch_optional(&mut **$tx)
                            .await?;
                        if let Some((sha256, disk_path, mime)) = media {
                            let role = if msg_type == "image" { "image" } else { "file" };
                            let filename = event
                                .content
                                .get("filename")
                                .or_else(|| event.content.get("body"))
                                .and_then(Value::as_str);
                            let attachment_id = format!("{}:{role}", event.event_id);
                            let attachment_insert = format!(
                                "INSERT INTO attachments (attachment_id, event_id, sha256, filename, role) VALUES ({}) {}",
                                placeholders(dialect, 5),
                                conflict_nothing(dialect, "attachment_id")
                            );
                            sqlx::query(&attachment_insert)
                                .bind(&attachment_id)
                                .bind(&event.event_id)
                                .bind(&sha256)
                                .bind(filename)
                                .bind(role)
                                .execute(&mut **$tx)
                                .await?;
                            stored_attachments.push(StoredAttachment {
                                attachment_id,
                                event_id: event.event_id.clone(),
                                sha256,
                                disk_path,
                                mime,
                            });
                        }
                    }
                }
                EventKind::Replacement => {
                    let target = event
                        .content
                        .get("m.relates_to")
                        .and_then(|rel| rel.get("event_id"))
                        .and_then(Value::as_str);
                    if let Some(target) = target {
                        let (_, body, _) = message_fields(event);
                        let update = format!(
                            "UPDATE messages SET text_body = {}, is_edited = TRUE, edit_ts = {} WHERE event_id = {} AND chat_id = {}",
                            dialect.placeholder(1),
                            dialect.placeholder(2),
                            dialect.placeholder(3),
                            dialect.placeholder(4)
                        );
                        sqlx::query(&update)
                            .bind(body.as_deref())
                            .bind(event.ts)
                            .bind(target)
                            .bind(&chat_id)
                            .execute(&mut **$tx)
                            .await?;
                    }
                }
                EventKind::Redaction => {
                    if let Some(target) = redacts(event) {
                        let update = format!(
                            "UPDATE messages SET is_deleted = TRUE WHERE event_id = {} AND chat_id = {}",
                            dialect.placeholder(1),
                            dialect.placeholder(2)
                        );
                        sqlx::query(&update)
                            .bind(target)
                            .bind(&chat_id)
                            .execute(&mut **$tx)
                            .await?;
                    }
                }
                EventKind::Reaction => {
                    if let (Some(sender), Some(target), Some(emoji)) = (
                        sender_id.as_deref(),
                        event
                            .content
                            .get("m.relates_to")
                            .and_then(|rel| rel.get("event_id"))
                            .and_then(Value::as_str),
                        event
                            .content
                            .get("m.relates_to")
                            .and_then(|rel| rel.get("key"))
                            .and_then(Value::as_str),
                    ) {
                        let reaction_insert = format!(
                            "INSERT INTO reactions (event_id, participant_id, emoji, created_at) VALUES ({}) {}",
                            placeholders(dialect, 4),
                            conflict_nothing(dialect, "event_id, participant_id, emoji")
                        );
                        sqlx::query(&reaction_insert)
                            .bind(target)
                            .bind(sender)
                            .bind(emoji)
                            .bind(now())
                            .execute(&mut **$tx)
                            .await?;
                    }
                }
                EventKind::Other => {}
            }
        }
        (report, stored_attachments)
    }};
}

type BatchWriteResult = Result<(IngestReport, Vec<StoredAttachment>), IngestError>;

async fn write_batch_sqlite(
    tx: &mut Transaction<'_, Sqlite>,
    dialect: Dialect,
    source_id: &str,
    provenance: &str,
    events: &[NormalizedEvent],
) -> BatchWriteResult {
    Ok(write_batch!(
        tx,
        dialect,
        source_id,
        provenance,
        events,
        resolve_chat_sqlite,
        resolve_participant_sqlite
    ))
}

async fn write_batch_postgres(
    tx: &mut Transaction<'_, Postgres>,
    dialect: Dialect,
    source_id: &str,
    provenance: &str,
    events: &[NormalizedEvent],
) -> BatchWriteResult {
    Ok(write_batch!(
        tx,
        dialect,
        source_id,
        provenance,
        events,
        resolve_chat_postgres,
        resolve_participant_postgres
    ))
}

async fn write_batch_mysql(
    tx: &mut Transaction<'_, MySql>,
    dialect: Dialect,
    source_id: &str,
    provenance: &str,
    events: &[NormalizedEvent],
) -> BatchWriteResult {
    Ok(write_batch!(
        tx,
        dialect,
        source_id,
        provenance,
        events,
        resolve_chat_mysql,
        resolve_participant_mysql
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn normalized(event_type: &str, content: Value) -> NormalizedEvent {
        NormalizedEvent::from_matrix(
            "source",
            "live",
            json!({
                "event_id":"$event",
                "room_id":"!room:example.org",
                "sender":"@alice:example.org",
                "type":event_type,
                "origin_server_ts":123_i64,
                "content":content
            }),
            None,
        )
        .unwrap()
    }

    #[test]
    fn matrix_event_parser_validates_envelope_and_generates_import_ids() {
        let event = NormalizedEvent::from_matrix(
            "claude",
            "import",
            json!({
                "room_id":"!room:example.org",
                "sender":"@alice:example.org",
                "type":"m.room.message",
                "origin_server_ts":42,
                "content":{"body":"hello"}
            }),
            Some("session-1"),
        )
        .unwrap();
        assert_eq!(event.event_id, "import:claude:session-1");
        assert_eq!(event.chat, "!room:example.org");
        assert_eq!(event.sender.as_deref(), Some("@alice:example.org"));
        assert_eq!(event.ts, 42);
        assert_eq!(event.content["body"], "hello");
        assert_eq!(
            deterministic_import_event_id("claude", "session-1"),
            event.event_id
        );
        let imported_matrix_event = NormalizedEvent::from_matrix(
            "claude",
            "import",
            json!({
                "event_id":"$matrix-id",
                "room_id":"!room:example.org",
                "type":"m.room.message",
                "origin_server_ts":42
            }),
            Some("different-external-id"),
        )
        .unwrap();
        assert_eq!(
            imported_matrix_event.event_id,
            "import:claude:different-external-id"
        );

        assert!(
            NormalizedEvent::from_matrix(
                "claude",
                "import",
                json!({"room_id":"!r", "type":"m.room.message", "origin_server_ts":1}),
                None
            )
            .is_err()
        );
        assert!(
            NormalizedEvent::from_matrix(
                "source",
                "live",
                json!({"room_id":"!r", "type":"m.room.message", "origin_server_ts":1}),
                None
            )
            .is_err()
        );
        assert!(
            NormalizedEvent::from_matrix(
                "source",
                "live",
                json!({"event_id":"$e", "type":"m.room.message", "origin_server_ts":1}),
                None
            )
            .is_err()
        );
        assert!(
            NormalizedEvent::from_matrix(
                "source",
                "live",
                json!({"event_id":"$e", "room_id":"!r", "origin_server_ts":1}),
                None
            )
            .is_err()
        );
        assert!(
            NormalizedEvent::from_matrix(
                "source",
                "live",
                json!({"event_id":"$e", "room_id":"!r", "type":"m.room.message"}),
                None
            )
            .is_err()
        );
        assert!(NormalizedEvent::from_matrix("s", "live", json!(null), None).is_err());
    }

    #[test]
    fn classifies_matrix_events_and_extracts_message_relations_and_media() {
        let message = normalized(
            "m.room.message",
            json!({
                "msgtype":"m.image",
                "body":"picture.png",
                "url":"mxc://example.org/media",
                "m.relates_to":{"m.in_reply_to":{"event_id":"$reply"}}
            }),
        );
        assert_eq!(event_kind(&message), EventKind::Message);
        assert_eq!(
            message_fields(&message),
            (
                "image".to_owned(),
                Some("picture.png".to_owned()),
                Some("mxc://example.org/media".to_owned())
            )
        );
        assert_eq!(reply_and_thread(&message).0.as_deref(), Some("$reply"));
        assert_eq!(
            metadata(&message, Some("mxc://example.org/media")),
            r#"{"content":{"body":"picture.png","m.relates_to":{"m.in_reply_to":{"event_id":"$reply"}},"msgtype":"m.image","url":"mxc://example.org/media"},"mxc":"mxc://example.org/media"}"#
        );

        let encrypted_file = normalized(
            "m.room.message",
            json!({"msgtype":"m.file", "file":{"url":"mxc://example.org/file"}}),
        );
        assert_eq!(message_fields(&encrypted_file).0, "file");
        assert_eq!(
            message_fields(&encrypted_file).2.as_deref(),
            Some("mxc://example.org/file")
        );
        let remote_file = normalized(
            "m.room.message",
            json!({"msgtype":"m.video", "url":"https://example.org/file"}),
        );
        assert_eq!(message_fields(&remote_file).0, "video");
        assert_eq!(message_fields(&remote_file).2, None);
        assert_eq!(
            message_fields(&normalized("m.room.message", json!({"msgtype":"m.audio"}))).0,
            "audio"
        );
        assert_eq!(
            message_fields(&normalized("m.room.message", json!({"msgtype":"m.custom"}))).0,
            "custom"
        );
        assert_eq!(
            message_fields(&normalized("m.room.message", json!({}))).0,
            "text"
        );

        for (event_type, expected) in [
            ("m.room.member", EventKind::Member),
            ("m.room.name", EventKind::RoomName),
            ("m.room.topic", EventKind::RoomTopic),
            ("m.reaction", EventKind::Reaction),
            ("m.room.encrypted", EventKind::Other),
        ] {
            assert_eq!(
                event_kind(&normalized(event_type, json!({}))),
                expected,
                "{event_type}"
            );
        }
        let edit = normalized(
            "m.room.message",
            json!({"m.relates_to":{"rel_type":"m.replace"}}),
        );
        assert_eq!(event_kind(&edit), EventKind::Replacement);
        let reaction = normalized(
            "m.reaction",
            json!({"m.relates_to":{"rel_type":"m.annotation"}}),
        );
        assert_eq!(event_kind(&reaction), EventKind::Reaction);
    }

    #[test]
    fn membership_redaction_and_portable_sql_helpers_cover_edges() {
        let member = NormalizedEvent {
            state_key: Some("@target:example.org".into()),
            content: json!({"membership":"join"}),
            ..normalized("m.room.member", json!({}))
        };
        assert_eq!(event_subject(&member), Some("@target:example.org"));
        assert!(is_membership_join(&member));
        let leave = NormalizedEvent {
            content: json!({"membership":"leave"}),
            ..member.clone()
        };
        assert!(!is_membership_join(&leave));
        assert_eq!(
            redacts(&NormalizedEvent {
                content: json!({"redacts":"$content"}),
                ..normalized("m.room.redaction", json!({}))
            }),
            Some("$content")
        );
        assert_eq!(
            redacts(&NormalizedEvent {
                json: json!({"redacts":"$top-level"}),
                ..normalized("m.room.redaction", json!({}))
            }),
            Some("$top-level")
        );
        assert_eq!(
            conflict_nothing(Dialect::Sqlite, "a, b"),
            "ON CONFLICT (a, b) DO NOTHING"
        );
        assert_eq!(
            conflict_nothing(Dialect::MySql, "a, b"),
            "ON DUPLICATE KEY UPDATE a = a"
        );
        assert_eq!(placeholders(Dialect::Postgres, 3), "$1, $2, $3");
        assert_eq!(placeholders_from(Dialect::MySql, 4, 2), "?, ?");
        assert_eq!(ts_to_iso(0), "1970-01-01T00:00:00+00:00");
        assert_eq!(ts_to_iso(i64::MAX), i64::MAX.to_string());
    }
}
