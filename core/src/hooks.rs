//! Typed, in-process hook engine layered over the stable ingest dispatcher.
//!
//! Only Rust handlers compiled into `core` are executable. Declarative AI
//! preprocessors are represented as metadata for the task-13 queue; plugin
//! directories never provide executable code.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::HooksConfig;
use crate::db::DbPool;
use crate::ingest::{
    HookDispatcher, HookError, HookFailure, HookOutcome, HookTx, NormalizedEvent, StoredAttachment,
};

/// Hook lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookPhase {
    /// Runs within the ingest transaction and can only use DB APIs.
    PreCommit,
    /// Runs after a successful commit and has no transaction handle.
    PostCommit,
}

/// Handler failure policy from the config or plugin manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnError {
    Rollback,
    Continue,
}

impl OnError {
    fn from_config(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "continue" => Self::Continue,
            _ => Self::Rollback,
        }
    }
}

/// Subscription specification. `None` values inherit `HooksConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookRegistration {
    pub plugin: String,
    /// Exact event name or a trailing `.*` namespace wildcard.
    pub event: String,
    pub phase: HookPhase,
    pub on_error: Option<OnError>,
    pub timeout_ms: Option<u64>,
}

impl HookRegistration {
    pub fn new(plugin: impl Into<String>, event: impl Into<String>, phase: HookPhase) -> Self {
        Self {
            plugin: plugin.into(),
            event: event.into(),
            phase,
            on_error: None,
            timeout_ms: None,
        }
    }

    pub fn on_error(mut self, on_error: OnError) -> Self {
        self.on_error = Some(on_error);
        self
    }

    pub fn timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }
}

/// Event delivered to handlers. Payloads stay JSON to preserve the event
/// contract and permit new event fields without coupling plugins to structs.
#[derive(Debug, Clone, PartialEq)]
pub struct HookEvent {
    pub name: String,
    pub event_id: Option<String>,
    pub payload: Value,
}

impl HookEvent {
    pub fn new(name: impl Into<String>, payload: Value) -> Self {
        Self {
            name: name.into(),
            event_id: None,
            payload,
        }
    }

    pub fn with_event_id(mut self, event_id: impl Into<String>) -> Self {
        self.event_id = Some(event_id.into());
        self
    }
}

/// Built-in handler API. Pre-commit receives only the transaction handle and
/// event; no AI client or queue API is available at this phase.
#[async_trait]
pub trait InternalHandler: Send + Sync {
    async fn pre_commit(&self, _tx: &mut HookTx<'_>, _event: &HookEvent) -> Result<(), HookError> {
        Ok(())
    }

    async fn post_commit(&self, _event: &HookEvent) -> Result<(), HookError> {
        Ok(())
    }
}

/// Declarative AI hook binding placeholder. Execution is owned by task 13.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreprocessorBinding {
    pub registration: HookRegistration,
    pub config_ref: String,
}

#[derive(Clone)]
struct Subscriber {
    registration: HookRegistration,
    on_error: OnError,
    timeout_ms: u64,
    handler: Arc<dyn InternalHandler>,
}

/// In-process hook registry and dispatcher.
#[derive(Clone)]
pub struct HookEngine {
    pool: DbPool,
    default_on_error: OnError,
    pre_commit_timeout_ms: u64,
    subscribers: Arc<RwLock<Vec<Subscriber>>>,
    preprocessors: Arc<RwLock<Vec<PreprocessorBinding>>>,
}

impl HookEngine {
    /// Create an engine using the configured global failure policy and
    /// pre-commit timeout. Invalid policy strings default to `rollback`.
    pub fn new(pool: DbPool, config: HooksConfig) -> Self {
        Self {
            pool,
            default_on_error: OnError::from_config(&config.default_on_error),
            pre_commit_timeout_ms: config.pre_commit_timeout_ms,
            subscribers: Arc::default(),
            preprocessors: Arc::default(),
        }
    }

    /// Register a compiled-in Rust handler (e.g. a builtin plugin).
    pub fn register_internal(
        &self,
        registration: HookRegistration,
        handler: impl InternalHandler + 'static,
    ) {
        self.register_shared(registration, Arc::new(handler));
    }

    /// Register a shared compiled-in handler for an event subscription.
    pub fn register_shared(
        &self,
        registration: HookRegistration,
        handler: Arc<dyn InternalHandler>,
    ) {
        let on_error = registration.on_error.unwrap_or(self.default_on_error);
        let timeout_ms = registration
            .timeout_ms
            .unwrap_or(self.pre_commit_timeout_ms);
        self.subscribers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Subscriber {
                registration,
                on_error,
                timeout_ms,
                handler,
            });
    }

    /// Reserve a declarative AI binding without executing it. AI queue
    /// scheduling and execution are deliberately deferred to task 13.
    pub fn register_preprocessor(&self, binding: PreprocessorBinding) {
        self.preprocessors
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(binding);
    }

    /// Remove all executable subscriptions and declarative bindings owned by
    /// a plugin. Used by the plugin lifecycle when disabling/uninstalling.
    pub fn unregister_plugin(&self, plugin: &str) {
        self.subscribers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|subscriber| subscriber.registration.plugin != plugin);
        self.preprocessors
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|binding| binding.registration.plugin != plugin);
    }

    pub fn preprocessor_bindings(&self) -> Vec<PreprocessorBinding> {
        self.preprocessors
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Return the event names currently subscribed to. Ordering is
    /// intentionally unspecified and is not part of the dispatch contract.
    pub fn subscribed_events(&self) -> Vec<String> {
        self.subscribers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|subscriber| subscriber.registration.event.clone())
            .collect()
    }

    /// Emit any supported system event in pre-commit phase.
    pub async fn emit_pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        events: &[HookEvent],
    ) -> Result<(), HookError> {
        self.dispatch_pre_commit(tx, events, false).await
    }

    /// Emit a committed system event. It cannot change the result of the
    /// already committed transaction.
    pub async fn emit_post_commit(&self, events: &[HookEvent]) {
        self.dispatch_post_commit(events).await;
    }

    /// Emit an event in the caller's plugin namespace:
    /// `plugin.<plugin>.<event_suffix>`.
    pub async fn emit_plugin_event(&self, plugin: &str, event_suffix: &str, payload: Value) {
        let event = HookEvent::new(format!("plugin.{plugin}.{event_suffix}"), payload);
        self.emit_post_commit(&[event]).await;
    }

    /// Emit a plugin-namespaced event inside an existing transaction.
    pub async fn emit_plugin_event_pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        plugin: &str,
        event_suffix: &str,
        payload: Value,
    ) -> Result<(), HookError> {
        let event = HookEvent::new(format!("plugin.{plugin}.{event_suffix}"), payload);
        self.emit_pre_commit(tx, &[event]).await
    }

    /// Emit the reserved Session Memory approval gate. Any failing subscriber
    /// is fail-closed regardless of its configured `on_error` policy.
    pub async fn approval_required(
        &self,
        tx: &mut HookTx<'_>,
        request: ApprovalRequired,
    ) -> Result<(), HookError> {
        let payload = serde_json::to_value(request)
            .expect("ApprovalRequired contains only serializable fields");
        self.dispatch_pre_commit(tx, &[HookEvent::new("approval.required", payload)], true)
            .await
    }

    /// Run `approval.required` in a short standalone transaction, rolling it
    /// back and persisting the failure audit before returning a denial.
    pub async fn require_approval(&self, request: ApprovalRequired) -> Result<(), HookError> {
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await.map_err(|error| {
                    HookError::new(format!("begin approval transaction: {error}"))
                })?;
                let result = {
                    let mut hook_tx = HookTx::Sqlite(&mut tx);
                    self.approval_required(&mut hook_tx, request).await
                };
                finish_approval_transaction(&self.pool, tx, result).await
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await.map_err(|error| {
                    HookError::new(format!("begin approval transaction: {error}"))
                })?;
                let result = {
                    let mut hook_tx = HookTx::Postgres(&mut tx);
                    self.approval_required(&mut hook_tx, request).await
                };
                finish_approval_transaction(&self.pool, tx, result).await
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await.map_err(|error| {
                    HookError::new(format!("begin approval transaction: {error}"))
                })?;
                let result = {
                    let mut hook_tx = HookTx::MySql(&mut tx);
                    self.approval_required(&mut hook_tx, request).await
                };
                finish_approval_transaction(&self.pool, tx, result).await
            }
        }
    }

    async fn dispatch_pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        events: &[HookEvent],
        force_fail_closed: bool,
    ) -> Result<(), HookError> {
        let mut events = events.to_vec();
        let subscribers = self
            .subscribers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if subscribers.iter().any(|subscriber| {
            subscriber.registration.phase == HookPhase::PreCommit
                && event_matches(&subscriber.registration.event, "message.created")
                && events.iter().any(|event| event.name == "message.created")
        }) {
            hydrate_project_ids_in_tx(tx, &mut events).await?;
        }
        for event in &events {
            if event.name == "project.assigned"
                && let Some(chat_id) = event.payload.get("chat_id").and_then(Value::as_str)
            {
                crate::projects::recalculate_chat_messages_in_tx(tx, chat_id).await?;
            }
        }

        for event in &events {
            for subscriber in subscribers.iter().filter(|subscriber| {
                subscriber.registration.phase == HookPhase::PreCommit
                    && event_matches(&subscriber.registration.event, &event.name)
            }) {
                let result = tokio::time::timeout(
                    Duration::from_millis(subscriber.timeout_ms),
                    subscriber.handler.pre_commit(tx, event),
                )
                .await;
                let error = match result {
                    Ok(Ok(())) => continue,
                    Ok(Err(error)) => error.to_string(),
                    Err(_) => format!("handler timed out after {}ms", subscriber.timeout_ms),
                };
                let failure = failure_for(subscriber, event, error.clone());
                let policy = if force_fail_closed {
                    OnError::Rollback
                } else {
                    subscriber.on_error
                };
                log_failure(&failure, policy == OnError::Rollback);

                match policy {
                    OnError::Rollback => {
                        return Err(HookError::new(error).with_failure(failure));
                    }
                    OnError::Continue => {
                        if let Err(audit_error) = insert_failure_in_tx(tx, &failure, false).await {
                            let audit_failure = failure_for(
                                subscriber,
                                event,
                                format!("failed to audit hook failure: {audit_error}"),
                            );
                            return Err(HookError::new(audit_failure.error.clone())
                                .with_failure(audit_failure));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn dispatch_post_commit(&self, events: &[HookEvent]) {
        let mut events = events.to_vec();
        let subscribers = self
            .subscribers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if subscribers.iter().any(|subscriber| {
            subscriber.registration.phase == HookPhase::PostCommit
                && event_matches(&subscriber.registration.event, "message.created")
                && events.iter().any(|event| event.name == "message.created")
        }) && let Err(error) = hydrate_project_ids(&self.pool, &mut events).await
        {
            tracing::warn!(
                plugin = "core",
                hook = "message.created",
                error = %error,
                "failed to hydrate hook event project ids"
            );
        }

        for event in &events {
            for subscriber in subscribers.iter().filter(|subscriber| {
                subscriber.registration.phase == HookPhase::PostCommit
                    && event_matches(&subscriber.registration.event, &event.name)
            }) {
                let result = tokio::time::timeout(
                    Duration::from_millis(subscriber.timeout_ms),
                    subscriber.handler.post_commit(event),
                )
                .await;
                let error = match result {
                    Ok(Ok(())) => continue,
                    Ok(Err(error)) => error.to_string(),
                    Err(_) => format!("handler timed out after {}ms", subscriber.timeout_ms),
                };
                let failure = failure_for(subscriber, event, error);
                log_failure(&failure, false);
                if let Err(audit_error) = insert_failure(&self.pool, &failure, false).await {
                    tracing::error!(
                        plugin = %failure.plugin,
                        hook = %failure.hook,
                        event_id = ?failure.event_id,
                        error = %audit_error,
                        "failed to persist post-commit hook failure"
                    );
                }
            }
        }
    }
}

/// Payload for the reserved `approval.required` gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRequired {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub action: String,
    pub resource: String,
    pub actor: String,
    pub plugin: String,
}

#[async_trait]
impl HookDispatcher for HookEngine {
    async fn pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        events: &[NormalizedEvent],
    ) -> Result<HookOutcome, HookError> {
        let hook_events = ingest_hook_events(events);
        self.dispatch_pre_commit(tx, &hook_events, false).await?;
        Ok(HookOutcome::Continue)
    }

    async fn post_commit(&self, events: &[NormalizedEvent]) {
        self.dispatch_post_commit(&ingest_hook_events(events)).await;
    }

    async fn post_commit_attachments(&self, attachments: &[StoredAttachment]) {
        let events: Vec<HookEvent> = attachments
            .iter()
            .map(attachment_stored_hook_event)
            .collect();
        if !events.is_empty() {
            self.dispatch_post_commit(&events).await;
        }
    }

    async fn after_rollback(&self, failure: &HookFailure) {
        if let Err(error) = insert_failure(&self.pool, failure, true).await {
            tracing::error!(
                plugin = %failure.plugin,
                hook = %failure.hook,
                event_id = ?failure.event_id,
                error = %error,
                "failed to persist rollback hook failure"
            );
        }
    }
}

fn attachment_stored_hook_event(attachment: &StoredAttachment) -> HookEvent {
    HookEvent::new(
        "attachment.stored",
        json!({
            "attachment_id": &attachment.attachment_id,
            "event_id": &attachment.event_id,
            "sha256": &attachment.sha256,
            "disk_path": &attachment.disk_path,
            "mime": &attachment.mime,
        }),
    )
    .with_event_id(attachment.event_id.clone())
}

fn ingest_hook_events(events: &[NormalizedEvent]) -> Vec<HookEvent> {
    events
        .iter()
        .map(|event| {
            let is_replacement = event.event_type == "m.room.message"
                && event
                    .content
                    .get("m.relates_to")
                    .and_then(|relation| relation.get("rel_type"))
                    .and_then(Value::as_str)
                    == Some("m.replace");
            let relation_target = event
                .content
                .get("m.relates_to")
                .and_then(|relation| relation.get("event_id"))
                .and_then(Value::as_str);
            let redacted_event = event
                .json
                .get("redacts")
                .or_else(|| event.content.get("redacts"))
                .and_then(Value::as_str);
            let (name, payload) = if event.event_type == "m.room.redaction" {
                (
                    "message.deleted",
                    json!({
                        "event_id": redacted_event.unwrap_or(&event.event_id),
                        "delete_ts": event.ts,
                    }),
                )
            } else if is_replacement {
                (
                    "message.updated",
                    json!({
                        "event_id": relation_target.unwrap_or(&event.event_id),
                        "new_text_body": event.content
                            .get("m.new_content")
                            .unwrap_or(&event.content)
                            .get("body")
                            .and_then(Value::as_str),
                        "edit_ts": event.ts,
                    }),
                )
            } else if event.event_type == "m.room.message" {
                let content = event.content.get("m.new_content").unwrap_or(&event.content);
                let matrix_msg_type = content
                    .get("msgtype")
                    .and_then(Value::as_str)
                    .unwrap_or("m.text");
                let msg_type = match matrix_msg_type {
                    "m.text" | "m.notice" | "m.emote" => "text",
                    "m.image" => "image",
                    "m.file" => "file",
                    "m.audio" => "audio",
                    "m.video" => "video",
                    other => other.strip_prefix("m.").unwrap_or(other),
                };
                let relation = event.content.get("m.relates_to");
                let reply_to_event_id = relation
                    .and_then(|rel| rel.get("m.in_reply_to"))
                    .and_then(|reply| reply.get("event_id"))
                    .and_then(Value::as_str)
                    .or_else(|| {
                        (relation
                            .and_then(|rel| rel.get("rel_type"))
                            .and_then(Value::as_str)
                            == Some("m.thread"))
                        .then(|| relation.and_then(|rel| rel.get("event_id")))
                        .flatten()
                        .and_then(Value::as_str)
                    });
                (
                    "message.created",
                    json!({
                        "event_id": &event.event_id,
                        "chat_id": &event.chat,
                        "sender_id": &event.sender,
                        "project_ids": [],
                        "msg_type": msg_type,
                        "text_body": content.get("body").and_then(Value::as_str),
                        "origin_server_ts": event.ts,
                        "reply_to_event_id": reply_to_event_id,
                        "json": &event.json,
                    }),
                )
            } else {
                ("", Value::Null)
            };
            HookEvent::new(name, payload).with_event_id(event.event_id.clone())
        })
        .filter(|event| !event.name.is_empty())
        .collect()
}

async fn hydrate_project_ids_in_tx(
    tx: &mut HookTx<'_>,
    events: &mut [HookEvent],
) -> Result<(), HookError> {
    for event in events
        .iter_mut()
        .filter(|event| event.name == "message.created" && event.payload["chat_id"].is_string())
    {
        let chat_id = event.payload["chat_id"].as_str().unwrap_or_default();
        let project_ids = match tx {
            HookTx::Sqlite(connection) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = ?",
                )
                .bind(chat_id)
                .fetch_all(&mut **connection)
                .await
            }
            HookTx::Postgres(connection) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = $1",
                )
                .bind(chat_id)
                .fetch_all(&mut **connection)
                .await
            }
            HookTx::MySql(connection) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = ?",
                )
                .bind(chat_id)
                .fetch_all(&mut **connection)
                .await
            }
        }
        .map_err(|error| HookError::new(format!("load message project ids: {error}")))?;
        event.payload["project_ids"] = json!(project_ids);
    }
    Ok(())
}

async fn hydrate_project_ids(pool: &DbPool, events: &mut [HookEvent]) -> Result<(), sqlx::Error> {
    for event in events
        .iter_mut()
        .filter(|event| event.name == "message.created" && event.payload["chat_id"].is_string())
    {
        let chat_id = event.payload["chat_id"].as_str().unwrap_or_default();
        let project_ids = match pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = ?",
                )
                .bind(chat_id)
                .fetch_all(pool)
                .await
            }
            DbPool::Postgres(pool) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = $1",
                )
                .bind(chat_id)
                .fetch_all(pool)
                .await
            }
            DbPool::MySql(pool) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT project_id FROM project_chats WHERE chat_id = ?",
                )
                .bind(chat_id)
                .fetch_all(pool)
                .await
            }
        }?;
        event.payload["project_ids"] = json!(project_ids);
    }
    Ok(())
}

fn event_matches(subscription: &str, event: &str) -> bool {
    if subscription == event {
        return true;
    }
    subscription
        .strip_suffix('*')
        .is_some_and(|prefix| subscription.ends_with(".*") && event.starts_with(prefix))
        && subscription
            .strip_suffix('*')
            .is_some_and(|prefix| event.len() > prefix.len())
}

fn failure_for(subscriber: &Subscriber, event: &HookEvent, error: String) -> HookFailure {
    HookFailure {
        hook: event.name.clone(),
        plugin: subscriber.registration.plugin.clone(),
        event_id: event.event_id.clone(),
        error,
    }
}

fn log_failure(failure: &HookFailure, rolled_back: bool) {
    tracing::error!(
        plugin = %failure.plugin,
        hook = %failure.hook,
        event_id = ?failure.event_id,
        rolled_back,
        error = %failure.error,
        "hook handler failed"
    );
}

async fn finish_approval_transaction<DB>(
    pool: &DbPool,
    tx: sqlx::Transaction<'_, DB>,
    result: Result<(), HookError>,
) -> Result<(), HookError>
where
    DB: sqlx::Database,
    for<'c> &'c mut DB::Connection: sqlx::Executor<'c, Database = DB>,
{
    match result {
        Ok(()) => tx
            .commit()
            .await
            .map_err(|error| HookError::new(format!("commit approval transaction: {error}"))),
        Err(error) => {
            tx.rollback().await.map_err(|rollback| {
                HookError::new(format!("rollback approval transaction: {rollback}"))
            })?;
            if let Some(failure) = &error.failure
                && let Err(audit_error) = insert_failure(pool, failure, true).await
            {
                tracing::error!(
                    plugin = %failure.plugin,
                    hook = %failure.hook,
                    event_id = ?failure.event_id,
                    error = %audit_error,
                    "failed to persist approval failure audit"
                );
            }
            Err(error)
        }
    }
}

async fn insert_failure_in_tx(
    tx: &mut HookTx<'_>,
    failure: &HookFailure,
    rolled_back: bool,
) -> Result<(), sqlx::Error> {
    let id = crate::new_ulid();
    let created_at = chrono::Utc::now().to_rfc3339();
    match tx {
        HookTx::Sqlite(connection) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(&mut **connection)
                .await?;
        }
        HookTx::Postgres(connection) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(&mut **connection)
                .await?;
        }
        HookTx::MySql(connection) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(&mut **connection)
                .await?;
        }
    }
    Ok(())
}

async fn insert_failure(
    pool: &DbPool,
    failure: &HookFailure,
    rolled_back: bool,
) -> Result<(), sqlx::Error> {
    let id = crate::new_ulid();
    let created_at = chrono::Utc::now().to_rfc3339();
    match pool {
        DbPool::Sqlite(pool) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(pool)
                .await?;
        }
        DbPool::Postgres(pool) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(pool)
                .await?;
        }
        DbPool::MySql(pool) => {
            sqlx::query("INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .bind(id)
                .bind(&failure.hook)
                .bind(&failure.plugin)
                .bind(&failure.event_id)
                .bind(&failure.error)
                .bind(rolled_back)
                .bind(created_at)
                .execute(pool)
                .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_policy_and_event_matching_cover_invalid_and_wildcard_inputs() {
        assert_eq!(OnError::from_config(" continue "), OnError::Continue);
        assert_eq!(OnError::from_config("ROLLBACK"), OnError::Rollback);
        assert_eq!(OnError::from_config("invalid"), OnError::Rollback);

        assert!(event_matches("message.created", "message.created"));
        assert!(event_matches("plugin.demo.*", "plugin.demo.task.created"));
        assert!(!event_matches("plugin.demo.*", "plugin.demo."));
        assert!(!event_matches("plugin.demo*", "plugin.demo.task"));
        assert!(!event_matches("*", "message.created"));
    }

    #[test]
    fn ingest_hook_mapping_ignores_non_message_events() {
        let event = NormalizedEvent {
            event_id: "$room-name".into(),
            chat: "!room:example.org".into(),
            sender: Some("@alice:example.org".into()),
            event_type: "m.room.name".into(),
            ts: 1,
            state_key: None,
            json: json!({"type":"m.room.name"}),
            content: json!({"name":"chat"}),
        };
        assert!(ingest_hook_events(&[event]).is_empty());
    }

    #[test]
    fn message_hook_payloads_map_media_types_threads_edits_and_redactions() {
        let message = |event_id: &str, msgtype: &str, relation: Value| NormalizedEvent {
            event_id: event_id.into(),
            chat: "!room:example.org".into(),
            sender: Some("@alice:example.org".into()),
            event_type: "m.room.message".into(),
            ts: 5,
            state_key: None,
            json: json!({"event_id":event_id}),
            content: json!({
                "msgtype":msgtype,
                "body":"body",
                "m.relates_to":relation,
            }),
        };
        let media = ["m.image", "m.file", "m.audio", "m.video", "m.custom"]
            .into_iter()
            .enumerate()
            .map(|(index, msgtype)| message(&format!("$media-{index}"), msgtype, Value::Null))
            .collect::<Vec<_>>();
        let mapped = ingest_hook_events(&media);
        assert_eq!(
            mapped
                .iter()
                .map(|event| event.payload["msg_type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["image", "file", "audio", "video", "custom"]
        );

        let threaded = message(
            "$thread",
            "m.text",
            json!({"rel_type":"m.thread", "event_id":"$thread-root"}),
        );
        assert_eq!(
            ingest_hook_events(&[threaded])[0].payload["reply_to_event_id"],
            "$thread-root"
        );

        let edit = NormalizedEvent {
            content: json!({
                "m.relates_to":{"rel_type":"m.replace", "event_id":"$original"},
                "m.new_content":{"body":"edited"}
            }),
            ..message("$edit", "m.text", Value::Null)
        };
        let deleted = NormalizedEvent {
            event_type: "m.room.redaction".into(),
            json: json!({"redacts":"$original"}),
            ..message("$redaction", "m.text", Value::Null)
        };
        let mapped = ingest_hook_events(&[edit, deleted]);
        assert_eq!(mapped[0].payload["event_id"], "$original");
        assert_eq!(mapped[0].payload["new_text_body"], "edited");
        assert_eq!(mapped[1].payload["event_id"], "$original");
        assert_eq!(mapped[1].payload["delete_ts"], 5);
    }
}
