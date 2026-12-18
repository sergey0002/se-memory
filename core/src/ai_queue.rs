//! Persistent AI task queue and workers (task 13, spec §11.2, FR-5.2/FR-5.3).
//!
//! Tasks live in `core_ai_tasks` and survive process restarts. Active dedup
//! uses `core_ai_active_dedup` (audit A3 — no `UNIQUE(prompt_hash,status)`),
//! claims are dialect-atomic (PostgreSQL/MySQL `FOR UPDATE SKIP LOCKED`,
//! SQLite `BEGIN IMMEDIATE` with one worker by default), batching state is
//! persisted in task rows (audit A4), and a simple async token bucket enforces
//! `ai.queue.rate_limit_rpm` without blocking hook enqueue.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use sqlx::{MySql, Postgres, Sqlite};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::ai::{
    AiClient, AiError, AiRequest, AiResponse, AiScope, PromptContext, prepare_request,
};
use crate::config::{AiBatchConfig, AiConfig, AiQueueConfig, AppConfig};
use crate::db::{DbPool, Dialect};
use crate::hooks::{HookEngine, HookEvent, HookPhase};
use crate::ingest::HookError;
use crate::knowledge::{
    ExistingDomainParents, GraphEdgeSpec, KnowledgeLimits, KnowledgeMeta,
    normalize_document_with_existing,
};
use crate::plugin_api::{ApiError, EnqueueOpts, PluginApi, TaskContext, TaskId};
use crate::plugins::{self, PluginDescriptor, load_manifest};

const DEFAULT_PRIORITY: i64 = 50;

/// Queue-level errors. `Api(ApiError)` is preserved so callers/tests can
/// distinguish mapper validation/database failures.
#[derive(Debug, thiserror::Error)]
pub enum AiQueueError {
    #[error("invalid AI queue parameters: {0}")]
    InvalidParams(String),
    #[error(transparent)]
    Ai(#[from] AiError),
    #[error(transparent)]
    Api(#[from] ApiError),
    #[error("AI queue plugin error: {0}")]
    Plugin(String),
    #[error("AI queue database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("AI queue JSON error: {0}")]
    Json(String),
    #[error("AI queue I/O error: {0}")]
    Io(String),
}

/// Convert queue errors into the public Plugin API error type.
pub(crate) fn ai_queue_error_to_api(error: AiQueueError) -> ApiError {
    match error {
        AiQueueError::Api(error) => error,
        AiQueueError::InvalidParams(message) => ApiError::InvalidParams(message),
        AiQueueError::Ai(error) => ApiError::Config(error.to_string()),
        AiQueueError::Plugin(message) | AiQueueError::Io(message) => ApiError::Config(message),
        AiQueueError::Db(error) => ApiError::Db(error),
        AiQueueError::Json(message) => ApiError::InvalidJson(message),
    }
}

/// Result of an enqueue attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueOutcome {
    pub task_id: TaskId,
    /// Result was served synchronously from `core_ai_cache` (no HTTP).
    pub cached: bool,
    /// An existing pending/running task with the same active dedup hash was
    /// returned instead of inserting a new row.
    pub deduplicated: bool,
}

/// Persisted task row (the subset needed by workers/tests).
#[derive(Debug, Clone, PartialEq)]
pub struct TaskRow {
    pub task_id: String,
    pub plugin: String,
    pub preprocessor: String,
    pub hook: Option<String>,
    pub chat_id: Option<String>,
    pub project_id: Option<String>,
    pub payload: String,
    pub prompt_hash: String,
    pub priority: i64,
    pub status: String,
    pub attempts: i64,
    pub next_attempt_at: Option<String>,
    pub error: Option<String>,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub updated_at: Option<String>,
    pub claimed_at: Option<String>,
    pub claim_token: Option<String>,
    pub batch_key: Option<String>,
    pub model: Option<String>,
    pub result_schema: Option<String>,
    pub mode: Option<String>,
    pub window_start: Option<i64>,
}

/// Persistent AI queue runtime. Clone via `Arc`.
pub struct AiQueue {
    pool: DbPool,
    ai_config: AiConfig,
    queue_config: AiQueueConfig,
    cache_config: crate::config::AiCacheConfig,
    plugins_dir: std::path::PathBuf,
    client: Option<Arc<AiClient>>,
    hooks: Option<HookEngine>,
    descriptors: RwLock<HashMap<String, PluginDescriptor>>,
    hook_cache: RwLock<HashMap<(String, String), RawHookFile>>,
    limiter: Arc<TokenBucket>,
    notify: Arc<Notify>,
    #[cfg(feature = "graph")]
    graph_store: Option<Arc<dyn crate::graph::GraphStore>>,
}

impl AiQueue {
    /// Build a queue from the application config, hook engine and optional
    /// already constructed AI client (the `serve` entry point passes the
    /// client built from env; tests pass a client pointed at a mock server).
    pub fn from_config(
        pool: DbPool,
        config: &AppConfig,
        client: Option<AiClient>,
        hooks: Option<HookEngine>,
    ) -> Self {
        #[cfg(feature = "graph")]
        let graph_store: Option<Arc<dyn crate::graph::GraphStore>> = if config
            .graph
            .is_enabled(&config.modules)
        {
            match crate::graph::SqlGraphStore::from_config(pool.clone(), config) {
                Ok(store) => Some(Arc::new(store)),
                Err(error) => {
                    tracing::warn!(
                        plugin = "core",
                        module = "graph",
                        error = %error,
                        "graph module configured but unavailable; knowledge relations stay SQL-only"
                    );
                    None
                }
            }
        } else {
            None
        };
        Self {
            pool,
            ai_config: config.ai.clone(),
            queue_config: config.ai.queue.clone(),
            cache_config: config.ai.cache.clone(),
            plugins_dir: std::path::PathBuf::from(&config.plugins_dir),
            client: client.map(Arc::new),
            hooks,
            descriptors: RwLock::new(HashMap::new()),
            hook_cache: RwLock::new(HashMap::new()),
            limiter: Arc::new(TokenBucket::new(config.ai.queue.rate_limit_rpm)),
            notify: Arc::new(Notify::new()),
            #[cfg(feature = "graph")]
            graph_store,
        }
    }

    /// True only when AI is enabled by config and a usable client (API key
    /// resolved) is attached. Disabled queues refuse new enqueue and do not
    /// schedule cron work instead of accumulating permanent pending rows.
    fn operational(&self) -> Result<(), AiQueueError> {
        if !self.ai_config.enabled {
            return Err(AiQueueError::Ai(AiError::Disabled(
                "ai.enabled=false".to_string(),
            )));
        }
        match &self.client {
            Some(client) if client.is_enabled() => Ok(()),
            Some(_) => Err(AiQueueError::Ai(AiError::Disabled(
                "AI client is disabled (missing API key or ai.enabled=false)".to_string(),
            ))),
            None => Err(AiQueueError::Ai(AiError::Disabled(
                "AI client is not configured".to_string(),
            ))),
        }
    }

    fn is_operational(&self) -> bool {
        self.operational().is_ok()
    }

    /// True only when AI is enabled by config and a usable client (API key
    /// resolved) is attached. Used by lifecycle triggers (task 20 summaries)
    /// to choose between the AI queue path and the deterministic fallback.
    pub fn is_ready(&self) -> bool {
        self.is_operational()
    }

    fn heartbeat_interval(&self) -> Duration {
        let millis = self.queue_config.claim_timeout_s.saturating_mul(1000) / 3;
        Duration::from_millis(millis.clamp(50, 60_000))
    }

    fn cached_hook_file(
        &self,
        descriptor: &PluginDescriptor,
        handler_path: &str,
    ) -> Result<RawHookFile, AiQueueError> {
        let key = (descriptor.manifest.name.clone(), handler_path.to_string());
        if let Some(file) = self
            .hook_cache
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key)
            .cloned()
        {
            return Ok(file);
        }
        let file = read_hook_file(descriptor, handler_path)?;
        self.hook_cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, file.clone());
        Ok(file)
    }

    async fn lookup_active_dedup_task(
        &self,
        prompt_hash: &str,
    ) -> Result<Option<String>, AiQueueError> {
        let mut tx = begin_tx(&self.pool).await?;
        let result = tx
            .fetch_optional_string(
                "SELECT task_id FROM core_ai_active_dedup WHERE prompt_hash = ?",
                &[Bind::Text(prompt_hash.to_string())],
            )
            .await;
        match result {
            Ok(row) => {
                commit_tx(tx).await?;
                Ok(row)
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error.into())
            }
        }
    }

    pub fn queue_config(&self) -> &AiQueueConfig {
        &self.queue_config
    }

    pub fn ai_config(&self) -> &AiConfig {
        &self.ai_config
    }

    pub fn cache_config(&self) -> &crate::config::AiCacheConfig {
        &self.cache_config
    }

    pub fn register_plugin(&self, descriptor: &PluginDescriptor) {
        self.descriptors
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(descriptor.manifest.name.clone(), descriptor.clone());
    }

    pub fn ensure_descriptor(&self, plugin: &str) -> Result<PluginDescriptor, AiQueueError> {
        if let Some(descriptor) = self
            .descriptors
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(plugin)
            .cloned()
        {
            return Ok(descriptor);
        }
        let path = self.plugins_dir.join(plugin);
        let descriptor = load_manifest(&path).map_err(|error| {
            AiQueueError::Plugin(format!(
                "failed to load plugin '{plugin}' from '{}': {error}",
                path.display()
            ))
        })?;
        self.register_plugin(&descriptor);
        Ok(descriptor)
    }

    /// Enqueue from the Plugin API (trusted context identifiers) or a
    /// declarative hook handler. Never performs HTTP or mapper writes except
    /// on a synchronous cache hit, where `insert_mapped` runs without AI.
    pub async fn enqueue_for_plugin(
        &self,
        descriptor: &PluginDescriptor,
        preprocessor: &str,
        payload: Value,
        opts: EnqueueOpts,
        context_chat: Option<String>,
        context_project: Option<String>,
    ) -> Result<EnqueueOutcome, AiQueueError> {
        self.register_plugin(descriptor);
        if preprocessor.trim().is_empty() {
            return Err(AiQueueError::InvalidParams(
                "preprocessor name must not be empty".into(),
            ));
        }
        self.operational()?;
        let plan = self.enqueue_plan(
            descriptor,
            preprocessor,
            &opts,
            context_chat,
            context_project,
        )?;
        let outcome = self
            .enqueue_internal(descriptor, preprocessor, payload, plan)
            .await?;
        tracing::info!(
            plugin = %descriptor.manifest.name,
            module = "ai_queue",
            hook = opts.hook.as_deref().unwrap_or(""),
            preprocessor = %preprocessor,
            task_id = %outcome.task_id,
            cached = outcome.cached,
            deduplicated = outcome.deduplicated,
            "AI task enqueued"
        );
        self.notify.notify_waiters();
        Ok(outcome)
    }

    fn enqueue_plan(
        &self,
        descriptor: &PluginDescriptor,
        preprocessor: &str,
        opts: &EnqueueOpts,
        context_chat: Option<String>,
        context_project: Option<String>,
    ) -> Result<EnqueuePlan, AiQueueError> {
        let extra = opts.extra.as_ref().and_then(Value::as_object);
        let chat_id = context_chat
            .or_else(|| opts.chat_id.clone())
            .or_else(|| extra_string(extra, "chat_id"));
        let project_id = context_project
            .or_else(|| opts.project_id.clone())
            .or_else(|| extra_string(extra, "project_id"));
        let source_id = extra_string(extra, "source_id");
        let config = effective_plugin_config(
            descriptor,
            source_id.as_deref(),
            chat_id.as_deref(),
            project_id.as_deref(),
        );
        let hook = opts.hook.clone().or_else(|| extra_string(extra, "hook"));
        let schema = opts
            .schema
            .clone()
            .or_else(|| extra_string(extra, "schema"))
            .or_else(|| {
                extra
                    .and_then(|e| e.get("result_schema"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        let priority = opts
            .priority
            .or_else(|| {
                extra
                    .and_then(|e| e.get("priority"))
                    .and_then(Value::as_i64)
            })
            .or_else(|| config.get("priority").and_then(Value::as_i64))
            .unwrap_or(DEFAULT_PRIORITY);
        let model_override = opts
            .model
            .as_ref()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty())
            .or_else(|| {
                extra
                    .and_then(|e| e.get("model"))
                    .and_then(Value::as_str)
                    .map(|m| m.trim().to_string())
                    .filter(|m| !m.is_empty())
            });
        let mode = extra_string(extra, "mode")
            .or_else(|| {
                config
                    .get("mode")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "per_message".to_string())
            .to_ascii_lowercase();
        if !matches!(mode.as_str(), "per_message" | "batch" | "cron") {
            return Err(AiQueueError::InvalidParams(format!(
                "unknown AI queue mode '{mode}' (expected per_message|batch|cron)"
            )));
        }
        let batch = batch_spec(
            extra.and_then(|e| e.get("batch")),
            &config,
            &self.queue_config.batch,
        )?;
        let cron_key = extra_string(extra, "cron_key");
        let _ = preprocessor;
        Ok(EnqueuePlan {
            priority,
            model_override,
            hook,
            schema: schema.map(|s| normalize_schema_name(&s)),
            chat_id,
            project_id,
            mode,
            batch,
            cron_key,
            prepared_batch: extra
                .and_then(|e| e.get("prepared_batch"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_prepared_batch(
        &self,
        descriptor: &PluginDescriptor,
        plugin: &str,
        preprocessor: &str,
        payload: Value,
        plan: &EnqueuePlan,
        chat_id: Option<String>,
        project_id: Option<String>,
    ) -> Result<EnqueueOutcome, AiQueueError> {
        if !payload.is_array() {
            return Err(AiQueueError::InvalidParams(
                "prepared batch payload must be a JSON array".into(),
            ));
        }
        let config = effective_plugin_config(
            descriptor,
            payload_source_id(&payload).as_deref(),
            chat_id.as_deref(),
            project_id.as_deref(),
        );
        let request = self.build_request(
            descriptor,
            preprocessor,
            &payload,
            plan,
            plan.model_override.as_deref(),
            &config,
        )?;
        let prompt_hash = request.prompt_hash();
        let model = request.model.clone();
        const MAX_TX_RETRIES: usize = 5;
        for attempt in 0..MAX_TX_RETRIES {
            let now = Utc::now();
            let now_str = format_ts(now);
            let mut tx = begin_tx(&self.pool).await?;
            let prompt_hash_clone = prompt_hash.clone();
            let model_clone = model.clone();
            let tx_result: Result<PerMessageTxResult, AiQueueError> = async {
                if let Some(existing_id) = tx
                    .fetch_optional_string(
                        "SELECT task_id FROM core_ai_active_dedup WHERE prompt_hash = ?",
                        &[Bind::Text(prompt_hash_clone.clone())],
                    )
                    .await?
                {
                    return Ok(PerMessageTxResult::Deduplicated(existing_id));
                }
                let task_id = crate::new_ulid();
                let window_start =
                    payload_window_start(&payload).unwrap_or_else(|| now.timestamp());
                let new_task = NewTask {
                    task_id: task_id.clone(),
                    plugin: plugin.to_string(),
                    preprocessor: preprocessor.to_string(),
                    hook: plan.hook.clone(),
                    chat_id: chat_id.clone(),
                    project_id: project_id.clone(),
                    payload: payload.to_string(),
                    prompt_hash: prompt_hash_clone.clone(),
                    priority: plan.priority,
                    created_at: now_str.clone(),
                    next_attempt_at: now_str.clone(),
                    batch_key: None,
                    active_batch_key: None,
                    cron_key: None,
                    model: Some(model_clone),
                    result_schema: plan.schema.clone(),
                    mode: Some("batch".to_string()),
                    window_start: Some(window_start),
                };
                insert_task_tx(&mut tx, &new_task).await?;
                if !tx.insert_dedup(&prompt_hash_clone, &task_id).await? {
                    return Ok(PerMessageTxResult::DedupConflict);
                }
                Ok(PerMessageTxResult::Created(task_id))
            }
            .await;
            match tx_result {
                Ok(PerMessageTxResult::Deduplicated(task_id)) => {
                    commit_tx(tx).await?;
                    return Ok(EnqueueOutcome {
                        task_id,
                        cached: false,
                        deduplicated: true,
                    });
                }
                Ok(PerMessageTxResult::Created(task_id)) => {
                    commit_tx(tx).await?;
                    return Ok(EnqueueOutcome {
                        task_id,
                        cached: false,
                        deduplicated: false,
                    });
                }
                Ok(PerMessageTxResult::CacheHit(_)) => unreachable!("prepared batch skips cache"),
                Ok(PerMessageTxResult::DedupConflict) => {
                    rollback_tx(tx).await;
                    if let Some(existing_id) = self.lookup_active_dedup_task(&prompt_hash).await? {
                        return Ok(EnqueueOutcome {
                            task_id: existing_id,
                            cached: false,
                            deduplicated: true,
                        });
                    }
                    if attempt + 1 < MAX_TX_RETRIES {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    return Err(AiQueueError::InvalidParams(
                        "prepared batch active dedup conflict without winning task".into(),
                    ));
                }
                Err(error) => {
                    rollback_tx(tx).await;
                    if error_is_unique_violation(&error) && attempt + 1 < MAX_TX_RETRIES {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Err(AiQueueError::InvalidParams(
            "prepared batch enqueue retry budget exhausted".into(),
        ))
    }

    async fn enqueue_internal(
        &self,
        descriptor: &PluginDescriptor,
        preprocessor: &str,
        payload: Value,
        plan: EnqueuePlan,
    ) -> Result<EnqueueOutcome, AiQueueError> {
        let plugin = descriptor.manifest.name.clone();
        let chat_id = plan.chat_id.clone();
        let project_id = plan.project_id.clone();
        let source_id = payload_source_id(&payload);
        let config = effective_plugin_config(
            descriptor,
            source_id.as_deref(),
            chat_id.as_deref(),
            project_id.as_deref(),
        );
        const MAX_TX_RETRIES: usize = 5;
        if plan.mode == "batch" && plan.prepared_batch {
            return self
                .enqueue_prepared_batch(
                    descriptor,
                    &plugin,
                    preprocessor,
                    payload,
                    &plan,
                    chat_id,
                    project_id,
                )
                .await;
        }
        if plan.mode == "batch" {
            let batch_key = stable_key(
                "batch",
                &[
                    &plugin,
                    preprocessor,
                    plan.hook.as_deref().unwrap_or(""),
                    chat_id.as_deref().unwrap_or(""),
                ],
            );
            for attempt in 0..MAX_TX_RETRIES {
                let now = Utc::now();
                let now_str = format_ts(now);
                let mut tx = begin_tx(&self.pool).await?;
                let tx_result: Result<BatchTxResult, AiQueueError> = async {
                    // Active unexpired persistent batch window for this
                    // plugin/preprocessor/hook/chat. Deadline is persisted in
                    // next_attempt_at (and window start in created_at/window_start).
                    let lock_suffix = if self.pool.dialect() == Dialect::Sqlite {
                        ""
                    } else {
                        " FOR UPDATE"
                    };
                    let select_sql = format!(
                        "SELECT task_id, plugin, preprocessor, hook, chat_id, project_id, payload, prompt_hash, priority, status, attempts, next_attempt_at, error, created_at, finished_at, updated_at, claimed_at, claim_token, batch_key, model, result_schema, mode, window_start FROM core_ai_tasks WHERE active_batch_key = ? AND status = 'pending' AND next_attempt_at > ? ORDER BY created_at DESC LIMIT 1{lock_suffix}"
                    );
                    let existing = tx
                        .fetch_optional_task(
                            &select_sql,
                            &[Bind::Text(batch_key.clone()), Bind::Text(now_str.clone())],
                        )
                        .await?;
                    if let Some(mut task) = existing {
                        let mut messages: Vec<Value> =
                            serde_json::from_str(&task.payload).map_err(|error| {
                                AiQueueError::Json(format!("invalid batch payload: {error}"))
                            })?;
                        let duplicate_event = payload_event_id(&payload).is_some_and(|event_id| {
                            messages
                                .iter()
                                .any(|item| payload_event_id(item) == Some(event_id))
                        });
                        if duplicate_event {
                            return Ok(BatchTxResult::Existing(task.task_id, true));
                        }
                        messages.push(payload.clone());
                        let combined = Value::Array(messages);
                        let model_override = task
                            .model
                            .clone()
                            .filter(|m| !m.trim().is_empty())
                            .or_else(|| plan.model_override.clone());
                        let request = self.build_request(
                            descriptor,
                            preprocessor,
                            &combined,
                            &plan,
                            model_override.as_deref(),
                            &config,
                        )?;
                        let prompt_hash = request.prompt_hash();
                        let count = combined.as_array().map_or(0, Vec::len) as u32;
                        let due_now = count >= plan.batch.max_messages;
                        let next_attempt_at = if due_now {
                            now_str.clone()
                        } else {
                            task.next_attempt_at
                                .clone()
                                .unwrap_or_else(|| now_str.clone())
                        };
                        tx.execute(
                            "UPDATE core_ai_tasks SET payload = ?, prompt_hash = ?, next_attempt_at = ?, updated_at = ? WHERE task_id = ?",
                            &[
                                Bind::Text(combined.to_string()),
                                Bind::Text(prompt_hash.clone()),
                                Bind::Text(next_attempt_at),
                                Bind::Text(now_str.clone()),
                                Bind::Text(task.task_id.clone()),
                            ],
                        )
                        .await?;
                        // Keep active dedup keyed by the current payload hash.
                        tx.execute(
                            "DELETE FROM core_ai_active_dedup WHERE task_id = ? AND prompt_hash <> ?",
                            &[
                                Bind::Text(task.task_id.clone()),
                                Bind::Text(prompt_hash.clone()),
                            ],
                        )
                        .await?;
                        let dedup_exists = tx
                            .fetch_optional_string(
                                "SELECT task_id FROM core_ai_active_dedup WHERE prompt_hash = ?",
                                &[Bind::Text(prompt_hash.clone())],
                            )
                            .await?;
                        if dedup_exists.is_none() {
                            let _ = tx
                                .insert_dedup(&prompt_hash, &task.task_id)
                                .await?;
                        }
                        task.payload = combined.to_string();
                        task.prompt_hash = prompt_hash;
                        task.updated_at = Some(now_str);
                        return Ok(BatchTxResult::Existing(task.task_id, false));
                    }

                    // The previous window may have expired but not been
                    // claimed yet; detach its unique lock before opening a new
                    // window in the same TX.
                    tx.execute(
                        "UPDATE core_ai_tasks SET active_batch_key = NULL WHERE active_batch_key = ? AND status = 'pending' AND next_attempt_at <= ?",
                        &[Bind::Text(batch_key.clone()), Bind::Text(now_str.clone())],
                    )
                    .await?;

                    let combined = Value::Array(vec![payload.clone()]);
                    let request = self.build_request(
                        descriptor,
                        preprocessor,
                        &combined,
                        &plan,
                        plan.model_override.as_deref(),
                        &config,
                    )?;
                    let prompt_hash = request.prompt_hash();
                    if let Some(cached) =
                        self.lookup_cache_in_tx(&mut tx, &prompt_hash, now).await?
                    {
                        return Ok(BatchTxResult::CacheHit(prompt_hash, cached));
                    }
                    if let Some(existing_id) = tx
                        .fetch_optional_string(
                            "SELECT task_id FROM core_ai_active_dedup WHERE prompt_hash = ?",
                            &[Bind::Text(prompt_hash.clone())],
                        )
                        .await?
                    {
                        return Ok(BatchTxResult::Existing(existing_id, true));
                    }
                    let task_id = crate::new_ulid();
                    let deadline = if plan.batch.max_messages <= 1
                        || plan.batch.max_window_seconds == 0
                    {
                        now_str.clone()
                    } else {
                        format_ts(
                            now + chrono::Duration::seconds(
                                plan.batch.max_window_seconds as i64,
                            ),
                        )
                    };
                    let window_start =
                        payload_window_start(&payload).unwrap_or_else(|| now.timestamp());
                    let new_task = NewTask {
                        task_id: task_id.clone(),
                        plugin: plugin.clone(),
                        preprocessor: preprocessor.to_string(),
                        hook: plan.hook.clone(),
                        chat_id: chat_id.clone(),
                        project_id: project_id.clone(),
                        payload: combined.to_string(),
                        prompt_hash: prompt_hash.clone(),
                        priority: plan.priority,
                        created_at: now_str.clone(),
                        next_attempt_at: deadline,
                        batch_key: Some(batch_key.clone()),
                        active_batch_key: Some(batch_key.clone()),
                        cron_key: None,
                        model: Some(request.model.clone()),
                        result_schema: plan.schema.clone(),
                        mode: Some("batch".to_string()),
                        window_start: Some(window_start),
                    };
                    insert_task_tx(&mut tx, &new_task).await?;
                    if !tx
                        .insert_dedup(&prompt_hash, &task_id)
                        .await?
                    {
                        return Ok(BatchTxResult::DedupConflict(prompt_hash));
                    }
                    Ok(BatchTxResult::Created(task_id, request))
                }
                .await;
                match tx_result {
                    Ok(BatchTxResult::Existing(task_id, dedup)) => {
                        commit_tx(tx).await?;
                        return Ok(EnqueueOutcome {
                            task_id,
                            cached: false,
                            deduplicated: dedup,
                        });
                    }
                    Ok(BatchTxResult::CacheHit(prompt_hash, cached)) => {
                        commit_tx(tx).await?;
                        let request = self.build_request(
                            descriptor,
                            preprocessor,
                            &Value::Array(vec![payload.clone()]),
                            &plan,
                            plan.model_override.as_deref(),
                            &config,
                        )?;
                        return self
                            .serve_cache_hit(
                                descriptor,
                                &plugin,
                                preprocessor,
                                &prompt_hash,
                                &cached,
                                &request,
                                plan.chat_id.as_deref(),
                                plan.project_id.as_deref(),
                                plan.schema.as_deref(),
                                plan.hook.as_deref(),
                                plan.priority,
                            )
                            .await;
                    }
                    Ok(BatchTxResult::Created(task_id, _request)) => {
                        commit_tx(tx).await?;
                        return Ok(EnqueueOutcome {
                            task_id,
                            cached: false,
                            deduplicated: false,
                        });
                    }
                    Ok(BatchTxResult::DedupConflict(prompt_hash)) => {
                        rollback_tx(tx).await;
                        if let Some(existing_id) =
                            self.lookup_active_dedup_task(&prompt_hash).await?
                        {
                            return Ok(EnqueueOutcome {
                                task_id: existing_id,
                                cached: false,
                                deduplicated: true,
                            });
                        }
                        if attempt + 1 < MAX_TX_RETRIES {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                        return Err(AiQueueError::InvalidParams(
                            "batch active dedup conflict without winning task".into(),
                        ));
                    }
                    Err(error) => {
                        rollback_tx(tx).await;
                        if error_is_unique_violation(&error) && attempt + 1 < MAX_TX_RETRIES {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                        return Err(error);
                    }
                }
            }
            return Err(AiQueueError::InvalidParams(
                "batch enqueue retry budget exhausted".into(),
            ));
        }

        // per_message and cron tasks: one task row per payload.
        let request = self.build_request(
            descriptor,
            preprocessor,
            &payload,
            &plan,
            plan.model_override.as_deref(),
            &config,
        )?;
        let prompt_hash = request.prompt_hash();
        for attempt in 0..MAX_TX_RETRIES {
            let now = Utc::now();
            let now_str = format_ts(now);
            let mut tx = begin_tx(&self.pool).await?;
            let tx_result: Result<PerMessageTxResult, AiQueueError> = async {
                if let Some(cron_key) = &plan.cron_key
                    && let Some(existing_id) = tx
                        .fetch_optional_string(
                            "SELECT task_id FROM core_ai_tasks WHERE cron_key = ?",
                            &[Bind::Text(cron_key.clone())],
                        )
                        .await?
                {
                    return Ok(PerMessageTxResult::Deduplicated(existing_id));
                }
                if let Some(cached) = self.lookup_cache_in_tx(&mut tx, &prompt_hash, now).await? {
                    return Ok(PerMessageTxResult::CacheHit(cached));
                }
                if let Some(existing_id) = tx
                    .fetch_optional_string(
                        "SELECT task_id FROM core_ai_active_dedup WHERE prompt_hash = ?",
                        &[Bind::Text(prompt_hash.clone())],
                    )
                    .await?
                {
                    return Ok(PerMessageTxResult::Deduplicated(existing_id));
                }
                let task_id = crate::new_ulid();
                let new_task = NewTask {
                    task_id: task_id.clone(),
                    plugin: plugin.clone(),
                    preprocessor: preprocessor.to_string(),
                    hook: plan.hook.clone(),
                    chat_id: chat_id.clone(),
                    project_id: project_id.clone(),
                    payload: payload.to_string(),
                    prompt_hash: prompt_hash.clone(),
                    priority: plan.priority,
                    created_at: now_str.clone(),
                    next_attempt_at: now_str.clone(),
                    batch_key: None,
                    active_batch_key: None,
                    cron_key: plan.cron_key.clone(),
                    model: Some(request.model.clone()),
                    result_schema: plan.schema.clone(),
                    mode: Some(plan.mode.clone()),
                    window_start: payload_window_start(&payload).or(Some(now.timestamp())),
                };
                insert_task_tx(&mut tx, &new_task).await?;
                if !tx.insert_dedup(&prompt_hash, &task_id).await? {
                    return Ok(PerMessageTxResult::DedupConflict);
                }
                Ok(PerMessageTxResult::Created(task_id))
            }
            .await;
            match tx_result {
                Ok(PerMessageTxResult::Created(task_id)) => {
                    commit_tx(tx).await?;
                    return Ok(EnqueueOutcome {
                        task_id,
                        cached: false,
                        deduplicated: false,
                    });
                }
                Ok(PerMessageTxResult::Deduplicated(task_id)) => {
                    commit_tx(tx).await?;
                    return Ok(EnqueueOutcome {
                        task_id,
                        cached: false,
                        deduplicated: true,
                    });
                }
                Ok(PerMessageTxResult::CacheHit(cached)) => {
                    commit_tx(tx).await?;
                    return self
                        .serve_cache_hit(
                            descriptor,
                            &plugin,
                            preprocessor,
                            &prompt_hash,
                            &cached,
                            &request,
                            plan.chat_id.as_deref(),
                            plan.project_id.as_deref(),
                            plan.schema.as_deref(),
                            plan.hook.as_deref(),
                            plan.priority,
                        )
                        .await;
                }
                Ok(PerMessageTxResult::DedupConflict) => {
                    rollback_tx(tx).await;
                    if let Some(existing_id) = self.lookup_active_dedup_task(&prompt_hash).await? {
                        return Ok(EnqueueOutcome {
                            task_id: existing_id,
                            cached: false,
                            deduplicated: true,
                        });
                    }
                    if attempt + 1 < MAX_TX_RETRIES {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    return Err(AiQueueError::InvalidParams(
                        "active dedup conflict without winning task".into(),
                    ));
                }
                Err(error) => {
                    rollback_tx(tx).await;
                    if error_is_unique_violation(&error) && attempt + 1 < MAX_TX_RETRIES {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Err(AiQueueError::InvalidParams(
            "enqueue retry budget exhausted".into(),
        ))
    }

    fn build_request(
        &self,
        descriptor: &PluginDescriptor,
        preprocessor: &str,
        payload: &Value,
        plan: &EnqueuePlan,
        model_override: Option<&str>,
        plugin_config: &Value,
    ) -> Result<AiRequest, AiQueueError> {
        let context = prompt_context(
            payload,
            &plan.mode,
            plan.chat_id.as_deref(),
            plan.project_id.as_deref(),
            plugin_config.clone(),
        );
        let source_id = payload_source_id(payload);
        let mut request = prepare_request(
            &self.ai_config,
            descriptor,
            preprocessor,
            &context,
            payload.clone(),
            AiScope {
                source: source_id.as_deref(),
                chat: plan.chat_id.as_deref(),
                project: plan.project_id.as_deref(),
            },
        )?;
        if let Some(model) = model_override.map(str::trim).filter(|m| !m.is_empty()) {
            request.model = model.to_string();
        }
        Ok(request)
    }

    async fn lookup_cache_in_tx(
        &self,
        tx: &mut Tx,
        prompt_hash: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<CachedResponse>, AiQueueError> {
        if !self.cache_config.enabled {
            return Ok(None);
        }
        let Some(row) = tx
            .fetch_optional_cache(
                "SELECT prompt_hash, model, response, created_at FROM core_ai_cache WHERE prompt_hash = ?",
                &[Bind::Text(prompt_hash.to_string())],
            )
            .await?
        else {
            return Ok(None);
        };
        let fresh = DateTime::parse_from_rfc3339(&row.created_at)
            .map(|created| {
                now.signed_duration_since(created.with_timezone(&Utc))
                    <= chrono::Duration::days(i64::from(self.cache_config.ttl_days))
            })
            .unwrap_or(false);
        if !fresh {
            return Ok(None);
        }
        let Ok(response) = serde_json::from_str::<Value>(&row.response) else {
            return Ok(None);
        };
        Ok(Some(CachedResponse {
            response,
            model: row.model,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn serve_cache_hit(
        &self,
        descriptor: &PluginDescriptor,
        plugin: &str,
        preprocessor: &str,
        prompt_hash: &str,
        cached: &CachedResponse,
        request: &AiRequest,
        chat_id: Option<&str>,
        project_id: Option<&str>,
        schema: Option<&str>,
        hook: Option<&str>,
        priority: i64,
    ) -> Result<EnqueueOutcome, AiQueueError> {
        let plugin_api = self.plugin_api(descriptor)?;
        let task_id = crate::new_ulid();
        let now = format_ts(Utc::now());
        let mut tx = begin_tx(&self.pool).await?;
        let result: Result<(String, Vec<GraphEdgeSpec>), AiQueueError> = async {
            let existing = tx
                .fetch_optional_string(
                    "SELECT task_id FROM core_ai_tasks WHERE prompt_hash = ? AND status = 'done' ORDER BY finished_at DESC, created_at DESC LIMIT 1",
                    &[Bind::Text(prompt_hash.to_string())],
                )
                .await?;
            let (returned_id, created_task) = match existing {
                Some(existing) => (existing, false),
                None => {
                    let new_task = NewTask {
                        task_id: task_id.clone(),
                        plugin: plugin.to_string(),
                        preprocessor: preprocessor.to_string(),
                        hook: hook.map(str::to_owned),
                        chat_id: chat_id.map(str::to_owned),
                        project_id: project_id.map(str::to_owned),
                        payload: serde_json::to_string(&request.payload)
                            .unwrap_or_else(|_| "null".to_string()),
                        prompt_hash: prompt_hash.to_string(),
                        priority,
                        created_at: now.clone(),
                        next_attempt_at: now.clone(),
                        batch_key: None,
                        active_batch_key: None,
                        cron_key: None,
                        model: Some(cached.model.clone()),
                        result_schema: schema.map(str::to_owned),
                        mode: Some("per_message".to_string()),
                        window_start: Some(Utc::now().timestamp()),
                    };
                    insert_task_tx(&mut tx, &new_task).await?;
                    (task_id.clone(), true)
                }
            };
            let context = mapper_context(
                chat_id,
                project_id,
                &cached.model,
                Utc::now().timestamp(),
                Some(&returned_id),
                plugin,
                preprocessor,
                hook,
                prompt_hash,
                &request.payload,
            );
            let api = plugin_api.with_context(context);
            // Mapping/pipeline write and the done transition share one TX:
            // a cache-hit failure never leaves a done task without rows or
            // partial mapper rows behind.
            let mut knowledge_edges = Vec::new();
            if let Some((schema_name, table)) = resolve_mapper_target(&plugin_api, schema)? {
                if api
                    .schema(&schema_name)
                    .and_then(|compiled| compiled.pipeline())
                    == Some("knowledge_graph")
                {
                    knowledge_edges = tx
                        .apply_knowledge_document(
                            &api,
                            descriptor,
                            &schema_name,
                            &cached.response,
                            &request.payload,
                            chat_id,
                            project_id,
                            &cached.model,
                            prompt_hash,
                        )
                        .await?;
                } else {
                    tx.insert_mapped_in_tx(&api, &schema_name, &table, &cached.response)
                        .await?;
                }
            }
            if created_task {
                let affected = tx
                    .execute(
                        "UPDATE core_ai_tasks SET status = 'done', error = NULL, finished_at = ?, updated_at = ? WHERE task_id = ? AND status = 'pending'",
                        &[
                            Bind::Text(now.clone()),
                            Bind::Text(now.clone()),
                            Bind::Text(returned_id.clone()),
                        ],
                    )
                    .await?;
                if affected == 0 {
                    return Err(AiQueueError::InvalidParams(
                        "cache-hit task was not pending before done transition".into(),
                    ));
                }
            }
            Ok((returned_id, knowledge_edges))
        }
        .await;
        let (returned_id, knowledge_edges) = match result {
            Ok(value) => {
                commit_tx(tx).await?;
                value
            }
            Err(error) => {
                rollback_tx(tx).await;
                // Drop the poisoned cache entry so the next attempt retries
                // through the model instead of repeating the same failure.
                self.invalidate_cached_response(prompt_hash).await;
                tracing::warn!(
                    plugin = %plugin,
                    module = "ai_queue",
                    prompt_hash = %prompt_hash,
                    error = %error,
                    "AI cache-hit mapping failed; task/rows rolled back and cache entry invalidated"
                );
                return Err(error);
            }
        };
        if !knowledge_edges.is_empty() {
            self.project_knowledge_edges(descriptor, &knowledge_edges)
                .await;
        }
        let payload = result_event_payload(
            &returned_id,
            plugin,
            preprocessor,
            hook,
            chat_id,
            project_id,
            prompt_hash,
            &cached.model,
            &cached.response,
            true,
        );
        self.emit_plugin_result(&plugin_api, payload).await;
        Ok(EnqueueOutcome {
            task_id: returned_id,
            cached: true,
            deduplicated: false,
        })
    }

    async fn invalidate_cached_response(&self, prompt_hash: &str) {
        let Ok(mut tx) = begin_tx(&self.pool).await else {
            return;
        };
        if tx
            .execute(
                "DELETE FROM core_ai_cache WHERE prompt_hash = ?",
                &[Bind::Text(prompt_hash.to_string())],
            )
            .await
            .is_ok()
        {
            let _ = commit_tx(tx).await;
        } else {
            rollback_tx(tx).await;
        }
    }

    fn plugin_api(&self, descriptor: &PluginDescriptor) -> Result<PluginApi, AiQueueError> {
        let api = PluginApi::from_descriptor(descriptor, self.pool.clone(), self.hooks.clone())?;
        Ok(api)
    }

    /// Project plugin relations into the core SQL graph table when the graph
    /// module is compiled and enabled. Best effort: SQL plugin relations are
    /// the source of truth, so a projection error is logged and the task
    /// still completes.
    async fn project_knowledge_edges(
        &self,
        descriptor: &PluginDescriptor,
        edges: &[GraphEdgeSpec],
    ) {
        #[cfg(feature = "graph")]
        {
            let Some(store) = &self.graph_store else {
                return;
            };
            for spec in edges {
                let mut edge = crate::graph::Edge::new(
                    &spec.project_id,
                    &spec.source_type,
                    &spec.source_id,
                    &spec.target_type,
                    &spec.target_id,
                    &spec.relation_type,
                )
                .with_evidence_event_id(spec.evidence_event_id.clone())
                .with_metadata(spec.metadata.clone());
                if let Some(weight) = spec.weight {
                    edge = edge.with_weight(weight);
                }
                if let Err(error) = store.upsert_edge(edge).await {
                    tracing::warn!(
                        plugin = %descriptor.manifest.name,
                        module = "graph",
                        relation_type = %spec.relation_type,
                        error = %error,
                        "knowledge relation graph projection failed; SQL plugin relation remains authoritative"
                    );
                }
            }
        }
        #[cfg(not(feature = "graph"))]
        {
            let _ = (descriptor, edges);
        }
    }

    async fn emit_plugin_result(&self, plugin_api: &PluginApi, payload: Value) {
        plugin_api.emit("result", &payload).await;
    }

    /// Return running tasks whose claim is older than `claim_timeout_s` (or
    /// missing claim metadata) to pending. Returns the number requeued.
    pub async fn requeue_expired_claims(&self) -> Result<u64, AiQueueError> {
        let now = Utc::now();
        let cutoff =
            format_ts(now - chrono::Duration::seconds(self.queue_config.claim_timeout_s as i64));
        let now_str = format_ts(now);
        let mut tx = begin_tx(&self.pool).await?;
        let result: Result<(u64, Vec<String>), AiQueueError> = async {
            let ids = tx
                .fetch_all_strings(
                    "SELECT task_id FROM core_ai_tasks WHERE status = 'running' AND (claimed_at IS NULL OR claimed_at < ?)",
                    &[Bind::Text(cutoff.clone())],
                )
                .await?;
            let affected = tx
                .execute(
                    "UPDATE core_ai_tasks SET status = 'pending', claim_token = NULL, claimed_at = NULL, active_batch_key = NULL, next_attempt_at = ?, updated_at = ? WHERE status = 'running' AND (claimed_at IS NULL OR claimed_at < ?)",
                    &[
                        Bind::Text(now_str.clone()),
                        Bind::Text(now_str.clone()),
                        Bind::Text(cutoff.clone()),
                    ],
                )
                .await?;
            Ok((affected, ids))
        }
        .await;
        match result {
            Ok((affected, ids)) => {
                commit_tx(tx).await?;
                for task_id in &ids {
                    tracing::warn!(
                        plugin = "core",
                        module = "ai_queue",
                        task_id = %task_id,
                        "expired AI task claim returned to pending"
                    );
                }
                Ok(affected)
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error)
            }
        }
    }

    /// Atomically claim one due pending task (dialect-specific strategy:
    /// SQLite `BEGIN IMMEDIATE`, PostgreSQL/MySQL `FOR UPDATE SKIP LOCKED`).
    pub async fn claim_next_task(&self) -> Result<Option<ClaimedTask>, AiQueueError> {
        let now_str = format_ts(Utc::now());
        let claim_token = format!("{}-{}", crate::new_ulid(), crate::new_ulid());
        let dialect = self.pool.dialect();
        let mut tx = begin_tx(&self.pool).await?;
        let result: Result<Option<ClaimedTask>, AiQueueError> = async {
            let select_sql = match dialect {
                Dialect::Sqlite => "SELECT task_id FROM core_ai_tasks WHERE status = 'pending' AND next_attempt_at <= ? ORDER BY priority ASC, created_at ASC LIMIT 1",
                Dialect::Postgres | Dialect::MySql => "SELECT task_id FROM core_ai_tasks WHERE status = 'pending' AND next_attempt_at <= ? ORDER BY priority ASC, created_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED",
            };
            let Some(task_id) = tx
                .fetch_optional_string(
                    select_sql,
                    &[Bind::Text(now_str.clone())],
                )
                .await?
            else {
                return Ok(None);
            };
            let affected = tx
                .execute(
                    "UPDATE core_ai_tasks SET status = 'running', claim_token = ?, claimed_at = ?, updated_at = ?, active_batch_key = NULL WHERE task_id = ? AND status = 'pending'",
                    &[
                        Bind::Text(claim_token.clone()),
                        Bind::Text(now_str.clone()),
                        Bind::Text(now_str.clone()),
                        Bind::Text(task_id.clone()),
                    ],
                )
                .await?;
            if affected != 1 {
                return Ok(None);
            }
            let row = tx
                .fetch_optional_task(
                    "SELECT task_id, plugin, preprocessor, hook, chat_id, project_id, payload, prompt_hash, priority, status, attempts, next_attempt_at, error, created_at, finished_at, updated_at, claimed_at, claim_token, batch_key, model, result_schema, mode, window_start FROM core_ai_tasks WHERE task_id = ?",
                    &[Bind::Text(task_id)],
                )
                .await?;
            Ok(row.map(|task| ClaimedTask {
                task,
                claim_token: claim_token.clone(),
            }))
        }
        .await;
        match result {
            Ok(Some(claimed)) => {
                commit_tx(tx).await?;
                Ok(Some(claimed))
            }
            Ok(None) => {
                rollback_tx(tx).await;
                Ok(None)
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error)
            }
        }
    }

    /// Cancel a pending/running task, release its active dedup hash and mark
    /// it terminal (`cancelled`). Returns `true` when a task was cancelled.
    pub async fn cancel_task(&self, task_id: &str) -> Result<bool, AiQueueError> {
        let now = format_ts(Utc::now());
        let mut tx = begin_tx(&self.pool).await?;
        let result: Result<bool, AiQueueError> = async {
            let task = tx
                .fetch_optional_task(
                    "SELECT task_id, plugin, preprocessor, hook, chat_id, project_id, payload, prompt_hash, priority, status, attempts, next_attempt_at, error, created_at, finished_at, updated_at, claimed_at, claim_token, batch_key, model, result_schema, mode, window_start FROM core_ai_tasks WHERE task_id = ?",
                    &[Bind::Text(task_id.to_string())],
                )
                .await?;
            let Some(task) = task else {
                return Ok(false);
            };
            if !matches!(task.status.as_str(), "pending" | "running") {
                return Ok(false);
            }
            let affected = tx
                .execute(
                    "UPDATE core_ai_tasks SET status = 'cancelled', finished_at = ?, updated_at = ?, claim_token = NULL, claimed_at = NULL, active_batch_key = NULL WHERE task_id = ? AND status IN ('pending', 'running')",
                    &[
                        Bind::Text(now.clone()),
                        Bind::Text(now.clone()),
                        Bind::Text(task_id.to_string()),
                    ],
                )
                .await?;
            if affected == 0 {
                return Ok(false);
            }
            tx.execute(
                "DELETE FROM core_ai_active_dedup WHERE prompt_hash = ? AND task_id = ?",
                &[
                    Bind::Text(task.prompt_hash.clone()),
                    Bind::Text(task.task_id.clone()),
                ],
            )
            .await?;
            Ok(true)
        }
        .await;
        match result {
            Ok(cancelled) => {
                commit_tx(tx).await?;
                Ok(cancelled)
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error)
            }
        }
    }

    /// Load one task row by id (used by diagnostics and deterministic tests).
    pub async fn get_task(&self, task_id: &str) -> Result<Option<TaskRow>, AiQueueError> {
        let mut tx = begin_tx(&self.pool).await?;
        let result = tx
            .fetch_optional_task(
                "SELECT task_id, plugin, preprocessor, hook, chat_id, project_id, payload, prompt_hash, priority, status, attempts, next_attempt_at, error, created_at, finished_at, updated_at, claimed_at, claim_token, batch_key, model, result_schema, mode, window_start FROM core_ai_tasks WHERE task_id = ?",
                &[Bind::Text(task_id.to_string())],
            )
            .await;
        match result {
            Ok(row) => {
                commit_tx(tx).await?;
                Ok(row)
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error.into())
            }
        }
    }

    /// Try to process one available task outside a worker loop (used by
    /// workers and by deterministic tests). Returns `true` when a task was
    /// claimed and handled (executed, retried or failed).
    pub async fn run_once(&self) -> Result<bool, AiQueueError> {
        self.run_once_inner(None).await
    }

    async fn run_once_inner(
        &self,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<bool, AiQueueError> {
        if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            return Ok(false);
        }
        self.requeue_expired_claims().await?;
        let Some(claimed) = self.claim_next_task().await? else {
            return Ok(false);
        };
        let task_id = claimed.task.task_id.clone();
        let claim_token = claimed.claim_token.clone();
        let limiter = self.limiter.clone();
        let execute_fut = async {
            limiter.acquire().await;
            self.execute_claimed_task(claimed).await
        };
        tokio::pin!(execute_fut);

        // Lease heartbeat: extends claimed_at while the worker waits for a
        // rate-limit token or a slow HTTP/mapper operation completes.
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let (lost_tx, mut lost_rx) = watch::channel(false);
        let hb_pool = self.pool.clone();
        let hb_task_id = task_id.clone();
        let hb_token = claim_token.clone();
        let hb_every = self.heartbeat_interval();
        let hb_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    change = stop_rx.changed() => {
                        let _ = change;
                        break;
                    }
                    _ = tokio::time::sleep(hb_every) => {
                        match extend_claim_with_pool(&hb_pool, &hb_task_id, &hb_token).await {
                            Ok(true) => {}
                            Ok(false) => {
                                let _ = lost_tx.send(true);
                                break;
                            }
                            Err(error) => {
                                tracing::warn!(
                                    plugin = "core",
                                    module = "ai_queue",
                                    task_id = %hb_task_id,
                                    error = %error,
                                    "failed to extend AI task claim heartbeat"
                                );
                            }
                        }
                    }
                }
            }
        });

        let mut shutdown_triggered = false;
        let mut claim_lost = false;
        if let Some(rx) = shutdown {
            tokio::select! {
                biased;
                change = rx.changed() => {
                    let _ = change;
                    shutdown_triggered = true;
                }
                change = lost_rx.changed() => {
                    let _ = change;
                    claim_lost = true;
                }
                result = &mut execute_fut => {
                    if let Err(error) = result {
                        tracing::error!(plugin = "core", module = "ai_queue", task_id = %task_id, error = %error, "AI task execution failed; requeueing");
                        self.requeue_claim(&task_id, &claim_token).await.ok();
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                change = lost_rx.changed() => {
                    let _ = change;
                    claim_lost = true;
                }
                result = &mut execute_fut => {
                    if let Err(error) = result {
                        tracing::error!(plugin = "core", module = "ai_queue", task_id = %task_id, error = %error, "AI task execution failed; requeueing");
                        self.requeue_claim(&task_id, &claim_token).await.ok();
                    }
                }
            }
        }
        let _ = stop_tx.send(true);
        let _ = hb_handle.await;
        if shutdown_triggered {
            self.requeue_claim(&task_id, &claim_token).await?;
            tracing::info!(
                plugin = "core",
                module = "ai_queue",
                task_id = %task_id,
                "AI task returned to pending on graceful shutdown"
            );
        }
        if claim_lost {
            tracing::debug!(
                plugin = "core",
                module = "ai_queue",
                task_id = %task_id,
                "AI task claim lost/cancelled during execution; result discarded"
            );
        }
        Ok(true)
    }

    async fn requeue_claim(&self, task_id: &str, claim_token: &str) -> Result<(), AiQueueError> {
        let now_str = format_ts(Utc::now());
        let mut tx = begin_tx(&self.pool).await?;
        let result = tx
            .execute(
                "UPDATE core_ai_tasks SET status = 'pending', claim_token = NULL, claimed_at = NULL, active_batch_key = NULL, next_attempt_at = ?, updated_at = ? WHERE task_id = ? AND status = 'running' AND claim_token = ?",
                &[
                    Bind::Text(now_str.clone()),
                    Bind::Text(now_str.clone()),
                    Bind::Text(task_id.to_string()),
                    Bind::Text(claim_token.to_string()),
                ],
            )
            .await;
        match result {
            Ok(_) => {
                commit_tx(tx).await?;
                Ok(())
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error.into())
            }
        }
    }

    async fn execute_claimed_task(&self, claimed: ClaimedTask) -> Result<(), AiQueueError> {
        let task = claimed.task;
        let claim_token = claimed.claim_token;
        let plugin = task.plugin.clone();
        let preprocessor = task.preprocessor.clone();
        let max_attempts = self.queue_config.max_attempts;
        let result: Result<(Value, String, String, PluginDescriptor), QueueTaskError> = async {
            let descriptor = self
                .ensure_descriptor(&task.plugin)
                .map_err(QueueTaskError::Queue)?;
            let payload: Value = serde_json::from_str(&task.payload)
                .map_err(|error| QueueTaskError::Json(format!("invalid task payload: {error}")))?;
            let mode = task.mode.clone().unwrap_or_else(|| {
                if task.batch_key.is_some() {
                    "batch".to_string()
                } else {
                    "per_message".to_string()
                }
            });
            let plan = EnqueuePlan {
                priority: task.priority,
                model_override: task.model.clone().filter(|m| !m.trim().is_empty()),
                hook: task.hook.clone(),
                schema: task.result_schema.clone(),
                chat_id: task.chat_id.clone(),
                project_id: task.project_id.clone(),
                mode,
                batch: BatchSpec {
                    max_messages: self.queue_config.batch.max_messages,
                    max_window_seconds: self.queue_config.batch.max_window_seconds,
                },
                cron_key: None,
                prepared_batch: false,
            };
            let source_id = payload_source_id(&payload);
            let plugin_config = effective_plugin_config(
                &descriptor,
                source_id.as_deref(),
                task.chat_id.as_deref(),
                task.project_id.as_deref(),
            );
            let request = self
                .build_request(
                    &descriptor,
                    &preprocessor,
                    &payload,
                    &plan,
                    plan.model_override.as_deref(),
                    &plugin_config,
                )
                .map_err(|error| match error {
                    AiQueueError::Ai(ai) => QueueTaskError::Ai(ai),
                    other => QueueTaskError::Queue(other),
                })?;
            let model = request.model.clone();
            let prompt_hash = request.prompt_hash();
            let client = self.client.as_ref().ok_or_else(|| {
                QueueTaskError::Ai(AiError::Disabled(
                    "AI client is not configured for queue workers".to_string(),
                ))
            })?;
            let response = client
                .complete(&request)
                .await
                .map_err(QueueTaskError::Ai)?;
            self.apply_and_finish(&descriptor, &task, &response, &payload, &claim_token)
                .await?;
            Ok((response.json, model, prompt_hash, descriptor))
        }
        .await;
        match result {
            Ok((json, model, prompt_hash, descriptor)) => {
                let plugin_api = self.plugin_api(&descriptor)?;
                let event_payload = result_event_payload(
                    &task.task_id,
                    &plugin,
                    &preprocessor,
                    task.hook.as_deref(),
                    task.chat_id.as_deref(),
                    task.project_id.as_deref(),
                    &prompt_hash,
                    &model,
                    &json,
                    false,
                );
                self.emit_plugin_result(&plugin_api, event_payload).await;
                Ok(())
            }
            Err(QueueTaskError::ClaimLost) => {
                tracing::debug!(
                    plugin = %plugin,
                    module = "ai_queue",
                    task_id = %task.task_id,
                    "AI task claim lost/cancelled before completion; result discarded"
                );
                Ok(())
            }
            Err(error) => {
                self.handle_task_failure(&task, &claim_token, &error, max_attempts)
                    .await
            }
        }
    }

    async fn apply_and_finish(
        &self,
        descriptor: &PluginDescriptor,
        task: &TaskRow,
        response: &AiResponse,
        payload: &Value,
        claim_token: &str,
    ) -> Result<(), QueueTaskError> {
        let plugin_api = self.plugin_api(descriptor).map_err(QueueTaskError::Queue)?;
        let window_start = task.window_start.unwrap_or_else(|| {
            chrono::DateTime::parse_from_rfc3339(&task.created_at)
                .map(|d| d.timestamp())
                .unwrap_or_else(|_| Utc::now().timestamp())
        });
        let is_session_summary = task
            .hook
            .as_deref()
            .is_some_and(|hook| hook.starts_with("session.summary"));
        let mapper_target = if is_session_summary {
            None
        } else {
            resolve_mapper_target(&plugin_api, task.result_schema.as_deref())
                .map_err(|error| QueueTaskError::Queue(AiQueueError::Api(error)))?
        };
        let context = mapper_context(
            task.chat_id.as_deref(),
            task.project_id.as_deref(),
            &response.model,
            window_start,
            Some(&task.task_id),
            &task.plugin,
            &task.preprocessor,
            task.hook.as_deref(),
            &task.prompt_hash,
            payload,
        );
        let api = plugin_api.with_context(context);
        let now = format_ts(Utc::now());
        let response_text = serde_json::to_string(&response.json)
            .map_err(|error| QueueTaskError::Json(error.to_string()))?;
        let mut tx = begin_tx(&self.pool)
            .await
            .map_err(|error| QueueTaskError::Queue(error.into()))?;
        let mut knowledge_edges: Vec<GraphEdgeSpec> = Vec::new();
        let result: Result<(), QueueTaskError> = async {
            // Lock/verify the claim BEFORE any mapper write; mapper write,
            // done transition, dedup cleanup and cache update share one TX.
            if !tx
                .lock_claim(&task.task_id, claim_token)
                .await
                .map_err(|error| QueueTaskError::Queue(error.into()))?
            {
                return Err(QueueTaskError::ClaimLost);
            }
            if is_session_summary {
                let target = parse_ai_summary_target(payload)
                    .map_err(|error| QueueTaskError::Queue(AiQueueError::InvalidParams(error)))?;
                let summary = crate::session_mcp::validate_ai_summary_response(&response.json)
                    .map_err(|error| QueueTaskError::Ai(AiError::InvalidJson(error)))?;
                tx.store_ai_summary(&target, &summary, response, &now)
                    .await
                    .map_err(|error| QueueTaskError::Queue(AiQueueError::Db(error)))?;
            }
            if let Some((schema_name, table)) = &mapper_target {
                if api
                    .schema(schema_name)
                    .and_then(|compiled| compiled.pipeline())
                    == Some("knowledge_graph")
                {
                    knowledge_edges = tx
                        .apply_knowledge_document(
                            &api,
                            descriptor,
                            schema_name,
                            &response.json,
                            payload,
                            task.chat_id.as_deref(),
                            task.project_id.as_deref(),
                            &response.model,
                            &task.prompt_hash,
                        )
                        .await
                        .map_err(|error| QueueTaskError::Queue(AiQueueError::Api(error)))?;
                } else {
                    tx.insert_mapped_in_tx(&api, schema_name, table, &response.json)
                        .await
                        .map_err(|error| QueueTaskError::Queue(AiQueueError::Api(error)))?;
                }
            }
            let affected = tx
                .execute(
                    "UPDATE core_ai_tasks SET status = 'done', error = NULL, finished_at = ?, updated_at = ?, claim_token = NULL, claimed_at = NULL, active_batch_key = NULL WHERE task_id = ? AND status = 'running' AND claim_token = ?",
                    &[
                        Bind::Text(now.clone()),
                        Bind::Text(now.clone()),
                        Bind::Text(task.task_id.clone()),
                        Bind::Text(claim_token.to_string()),
                    ],
                )
                .await
                .map_err(|error| QueueTaskError::Queue(error.into()))?;
            if affected == 0 {
                return Err(QueueTaskError::ClaimLost);
            }
            tx.execute(
                "DELETE FROM core_ai_active_dedup WHERE prompt_hash = ? AND task_id = ?",
                &[
                    Bind::Text(task.prompt_hash.clone()),
                    Bind::Text(task.task_id.clone()),
                ],
            )
            .await
            .map_err(|error| QueueTaskError::Queue(error.into()))?;
            if self.cache_config.enabled {
                tx.execute(
                    "DELETE FROM core_ai_cache WHERE prompt_hash = ?",
                    &[Bind::Text(task.prompt_hash.clone())],
                )
                .await
                .map_err(|error| QueueTaskError::Queue(error.into()))?;
                tx.execute(
                    "INSERT INTO core_ai_cache (prompt_hash, model, response, created_at) VALUES (?, ?, ?, ?)",
                    &[
                        Bind::Text(task.prompt_hash.clone()),
                        Bind::Text(response.model.clone()),
                        Bind::Text(response_text),
                        Bind::Text(now.clone()),
                    ],
                )
                .await
                .map_err(|error| QueueTaskError::Queue(error.into()))?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                commit_tx(tx)
                    .await
                    .map_err(|error| QueueTaskError::Queue(error.into()))?;
                if !knowledge_edges.is_empty() {
                    self.project_knowledge_edges(descriptor, &knowledge_edges)
                        .await;
                }
                Ok(())
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error)
            }
        }
    }

    async fn handle_task_failure(
        &self,
        task: &TaskRow,
        claim_token: &str,
        error: &QueueTaskError,
        max_attempts: u32,
    ) -> Result<(), AiQueueError> {
        let retryable = error.is_retryable();
        let attempts = task.attempts + 1;
        let exhausted = !retryable || attempts >= i64::from(max_attempts);
        let now = Utc::now();
        let now_str = format_ts(now);
        let error_text = error.to_string();
        let mut tx = begin_tx(&self.pool).await?;
        let result: Result<bool, AiQueueError> = async {
            if exhausted {
                let affected = tx
                    .execute(
                        "UPDATE core_ai_tasks SET status = 'failed', attempts = ?, error = ?, finished_at = ?, updated_at = ?, claim_token = NULL, claimed_at = NULL, active_batch_key = NULL WHERE task_id = ? AND status = 'running' AND claim_token = ?",
                        &[
                            Bind::Int32(i32::try_from(attempts).unwrap_or(i32::MAX)),
                            Bind::Text(error_text.clone()),
                            Bind::Text(now_str.clone()),
                            Bind::Text(now_str.clone()),
                            Bind::Text(task.task_id.clone()),
                            Bind::Text(claim_token.to_string()),
                        ],
                    )
                    .await?;
                if affected == 0 {
                    return Ok(false);
                }
                tx.execute(
                    "DELETE FROM core_ai_active_dedup WHERE prompt_hash = ? AND task_id = ?",
                    &[
                        Bind::Text(task.prompt_hash.clone()),
                        Bind::Text(task.task_id.clone()),
                    ],
                )
                .await?;
                if let Some(hook) = task.hook.as_deref().filter(|h| !h.trim().is_empty()) {
                    let payload: Value =
                        serde_json::from_str(&task.payload).unwrap_or(Value::Null);
                    let event_id = payload_event_id(&payload).map(str::to_owned);
                    tx.execute(
                        "INSERT INTO core_hook_failures (id, hook, plugin, event_id, error, rolled_back, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        &[
                            Bind::Text(crate::new_ulid()),
                            Bind::Text(hook.to_string()),
                            Bind::Text(task.plugin.clone()),
                            Bind::OptText(event_id),
                            Bind::Text(error_text.clone()),
                            Bind::Bool(false),
                            Bind::Text(now_str.clone()),
                        ],
                    )
                    .await?;
                }
            } else {
                let delay = self.backoff_delay(attempts as u32);
                let next_attempt_at = format_ts(
                    now + chrono::Duration::from_std(delay)
                        .unwrap_or_else(|_| chrono::Duration::seconds(0)),
                );
                let affected = tx
                    .execute(
                        "UPDATE core_ai_tasks SET status = 'pending', attempts = ?, error = ?, next_attempt_at = ?, updated_at = ?, claim_token = NULL, claimed_at = NULL, active_batch_key = NULL WHERE task_id = ? AND status = 'running' AND claim_token = ?",
                        &[
                            Bind::Int32(i32::try_from(attempts).unwrap_or(i32::MAX)),
                            Bind::Text(error_text.clone()),
                            Bind::Text(next_attempt_at),
                            Bind::Text(now_str.clone()),
                            Bind::Text(task.task_id.clone()),
                            Bind::Text(claim_token.to_string()),
                        ],
                    )
                    .await?;
                if affected == 0 {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        .await;
        match result {
            Ok(true) => {
                commit_tx(tx).await?;
                if exhausted {
                    tracing::error!(
                        plugin = %task.plugin,
                        module = "ai_queue",
                        task_id = %task.task_id,
                        preprocessor = %task.preprocessor,
                        attempts,
                        max_attempts,
                        error = %error_text,
                        "AI task failed permanently"
                    );
                } else {
                    tracing::warn!(
                        plugin = %task.plugin,
                        module = "ai_queue",
                        task_id = %task.task_id,
                        preprocessor = %task.preprocessor,
                        attempts,
                        max_attempts,
                        error = %error_text,
                        "AI task failed; scheduled retry"
                    );
                }
                Ok(())
            }
            Ok(false) => {
                rollback_tx(tx).await;
                tracing::debug!(
                    plugin = %task.plugin,
                    module = "ai_queue",
                    task_id = %task.task_id,
                    "AI task claim lost/cancelled before failure update; task not modified"
                );
                Ok(())
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error)
            }
        }
    }

    /// Exponential backoff from `base_s` capped at `max_s`; base 0 means an
    /// immediate retry (used by deterministic tests with short intervals).
    pub fn backoff_delay(&self, attempts: u32) -> Duration {
        let base = self.queue_config.backoff.base_s;
        let max = self.queue_config.backoff.max_s;
        if base == 0 || max == 0 {
            return Duration::ZERO;
        }
        let exponent = attempts.saturating_sub(1).min(31);
        let seconds = base.saturating_mul(1u64 << exponent).min(max);
        Duration::from_secs(seconds)
    }

    /// Persistent cron tick: scans declarative hook YAMLs registered for known
    /// plugins, and for `mode: cron` schedules creates a task when the last
    /// stored cron task for that plugin/preprocessor/hook is older than the
    /// configured interval. Restart-safe because the anchor is read from DB.
    pub async fn tick_cron(&self) -> Result<Vec<TaskId>, AiQueueError> {
        if !self.is_operational() {
            return Ok(Vec::new());
        }
        let descriptors: Vec<PluginDescriptor> = self
            .descriptors
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect();
        let mut created = Vec::new();
        for descriptor in descriptors {
            for hook in &descriptor.manifest.hooks {
                if hook.handler == "internal" {
                    continue;
                }
                let Ok(file) = self.cached_hook_file(&descriptor, &hook.handler) else {
                    continue;
                };
                for handler in hook_handlers(&file) {
                    let Some(preprocessor) = handler.preprocessor.clone() else {
                        continue;
                    };
                    let config = effective_plugin_config(&descriptor, None, None, None);
                    let mode = config
                        .get("mode")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| handler.mode.clone())
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    if mode != "cron" {
                        continue;
                    }
                    let interval = cron_interval_from(handler.cron.as_ref(), &config).unwrap_or(60);
                    let now = Utc::now();
                    let last = {
                        let mut tx = begin_tx(&self.pool).await?;
                        let last = tx
                            .fetch_optional_string(
                                "SELECT created_at FROM core_ai_tasks WHERE plugin = ? AND preprocessor = ? AND hook = ? AND mode = 'cron' ORDER BY created_at DESC LIMIT 1",
                                &[
                                    Bind::Text(descriptor.manifest.name.clone()),
                                    Bind::Text(preprocessor.clone()),
                                    Bind::Text(hook.event.clone()),
                                ],
                            )
                            .await;
                        match last {
                            Ok(value) => {
                                commit_tx(tx).await?;
                                value
                            }
                            Err(error) => {
                                rollback_tx(tx).await;
                                return Err(error.into());
                            }
                        }
                    };
                    let due = match last
                        .as_deref()
                        .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
                    {
                        Some(previous) => {
                            now.signed_duration_since(previous.with_timezone(&Utc))
                                >= chrono::Duration::seconds(interval as i64)
                        }
                        None => true,
                    };
                    if !due {
                        continue;
                    }
                    let cron_key = stable_key(
                        "cron",
                        &[
                            &descriptor.manifest.name,
                            &preprocessor,
                            &hook.event,
                            last.as_deref().unwrap_or("initial"),
                        ],
                    );
                    let mut opts = EnqueueOpts {
                        priority: handler.priority,
                        model: handler.model.clone(),
                        hook: Some(hook.event.clone()),
                        schema: handler.schema.clone(),
                        ..EnqueueOpts::default()
                    };
                    opts.extra = Some(json!({
                        "mode": "cron",
                        "cron": {"interval_s": interval},
                        "cron_key": cron_key,
                    }));
                    let outcome = self
                        .enqueue_for_plugin(
                            &descriptor,
                            &preprocessor,
                            json!({"cron": true, "scheduled_at": format_ts(now)}),
                            opts,
                            None,
                            None,
                        )
                        .await?;
                    if !outcome.deduplicated {
                        created.push(outcome.task_id);
                    }
                }
            }
        }
        Ok(created)
    }

    /// Handle one declarative hook binding (`preprocessors/hook/*.yaml`).
    pub async fn handle_hook_event(
        &self,
        plugin: &str,
        handler_path: &str,
        event: &HookEvent,
    ) -> Result<Vec<EnqueueOutcome>, AiQueueError> {
        self.operational()?;
        let descriptor = self.ensure_descriptor(plugin)?;
        let file = self.cached_hook_file(&descriptor, handler_path)?;
        let mut payload = event.payload.clone();
        if let Some(object) = payload.as_object_mut() {
            let chat_id = object
                .get("chat_id")
                .and_then(Value::as_str)
                .or(event.event_id.as_deref());
            if let Some(chat_id) = chat_id
                && !object.contains_key("chat")
                && let Some(chat) = self.fetch_chat_context(chat_id).await?
            {
                object.insert("chat".to_string(), chat);
            }
        }
        let chat_id = payload
            .get("chat_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        // A queue task carries one project id. For a chat linked to multiple
        // projects only the first hydrated project_id is used for this task
        // (documented task-27 limitation; no per-project fan-out yet).
        let project_id = payload
            .get("project_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                payload
                    .get("project_ids")
                    .and_then(Value::as_array)
                    .and_then(|ids| ids.iter().filter_map(Value::as_str).next())
                    .map(str::to_owned)
            });
        let source_id = payload_source_id(&payload);
        let config = effective_plugin_config(
            &descriptor,
            source_id.as_deref(),
            chat_id.as_deref(),
            project_id.as_deref(),
        );
        if config.get("enabled").and_then(Value::as_bool) == Some(false) {
            tracing::debug!(
                plugin = %plugin,
                module = "ai_queue",
                handler = %handler_path,
                chat_id = chat_id.as_deref().unwrap_or(""),
                "AI preprocessor handler disabled by plugin config"
            );
            return Ok(Vec::new());
        }
        let mut outcomes = Vec::new();
        for handler in hook_handlers(&file) {
            let Some(preprocessor) = handler.preprocessor.clone() else {
                tracing::warn!(
                    plugin = %plugin,
                    module = "ai_queue",
                    handler = %handler_path,
                    "preprocessor hook handler without 'preprocessor' ignored"
                );
                continue;
            };
            if let Some(condition) = handler.condition.as_deref() {
                match eval_condition(condition, &payload, &config) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => {
                        tracing::warn!(
                            plugin = %plugin,
                            module = "ai_queue",
                            handler = %handler_path,
                            condition = %condition,
                            error = %error,
                            "AI preprocessor condition failed; skipping handler"
                        );
                        continue;
                    }
                }
            }
            // Effective plugin config overrides the hook YAML default, so
            // per-source/chat/project `mode` overrides are honored; plugins
            // without a config `mode` keep the hook handler's declared mode.
            let mode = config
                .get("mode")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| handler.mode.clone())
                .unwrap_or_else(|| "per_message".to_string());
            let batch = handler
                .batch
                .as_ref()
                .map(|b| {
                    json!({
                        "max_messages": b.max_messages,
                        "max_window_seconds": b.max_window_seconds,
                    })
                })
                .or_else(|| {
                    config
                        .get("batch")
                        .filter(|value| value.is_object())
                        .cloned()
                });
            let cron = handler.cron.as_ref().map(|c| {
                json!({
                    "interval_s": c.interval_s,
                })
            });
            let schema = handler.schema.as_deref().map(normalize_schema_name);
            let priority = handler
                .priority
                .or_else(|| config.get("priority").and_then(Value::as_i64));
            let model = handler.model.clone().or_else(|| {
                config
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
            });
            let mut extra = Map::new();
            extra.insert("mode".to_string(), Value::String(mode));
            if let Some(source_id) = source_id.as_deref() {
                extra.insert(
                    "source_id".to_string(),
                    Value::String(source_id.to_string()),
                );
            }
            if let Some(batch) = batch {
                extra.insert("batch".to_string(), batch);
            }
            if let Some(cron) = cron {
                extra.insert("cron".to_string(), cron);
            }
            let opts = EnqueueOpts {
                priority,
                model,
                schema,
                hook: Some(event.name.clone()),
                extra: Some(Value::Object(extra)),
                ..EnqueueOpts::default()
            };
            let outcome = self
                .enqueue_for_plugin(
                    &descriptor,
                    &preprocessor,
                    payload.clone(),
                    opts,
                    chat_id.clone(),
                    project_id.clone(),
                )
                .await?;
            outcomes.push(outcome);
        }
        Ok(outcomes)
    }

    async fn fetch_chat_context(&self, chat_id: &str) -> Result<Option<Value>, AiQueueError> {
        let mut tx = begin_tx(&self.pool).await?;
        let result = tx
            .fetch_optional_chat(
                "SELECT chat_type, title, source_id FROM chats WHERE chat_id = ?",
                &[Bind::Text(chat_id.to_string())],
            )
            .await;
        match result {
            Ok(row) => {
                commit_tx(tx).await.ok();
                Ok(row.map(|(chat_type, title, source_id)| {
                    json!({
                        "chat_id": chat_id,
                        "type": chat_type,
                        "title": title,
                        "source_id": source_id,
                    })
                }))
            }
            Err(error) => {
                rollback_tx(tx).await;
                Err(error.into())
            }
        }
    }

    /// Start configured worker tasks. Returns a handle that triggers graceful
    /// shutdown; running tasks are returned to pending on shutdown.
    pub fn start_workers(self: &Arc<Self>) -> WorkerHandle {
        let workers = self.queue_config.effective_workers(self.pool.driver());
        self.start_workers_with(workers)
    }

    pub fn start_workers_with(self: &Arc<Self>, workers: u32) -> WorkerHandle {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::new();
        for worker_id in 0..workers.max(1) {
            let queue = self.clone();
            let rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                queue.worker_loop(worker_id, rx).await;
            }));
        }
        tracing::info!(
            plugin = "core",
            module = "ai_queue",
            workers = workers.max(1),
            "AI queue workers started"
        );
        WorkerHandle { shutdown_tx, tasks }
    }

    async fn worker_loop(self: Arc<Self>, worker_id: u32, mut shutdown: watch::Receiver<bool>) {
        let poll = Duration::from_millis(self.queue_config.poll_interval_ms.max(1));
        let cron_every = Duration::from_secs(1);
        let mut last_cron_tick: Option<Instant> = None;
        loop {
            if *shutdown.borrow() || shutdown.has_changed().is_err() {
                break;
            }
            if last_cron_tick.is_none_or(|at| at.elapsed() >= cron_every) {
                last_cron_tick = Some(Instant::now());
                if let Err(error) = self.tick_cron().await {
                    tracing::warn!(
                        plugin = "core",
                        module = "ai_queue",
                        worker = worker_id,
                        error = %error,
                        "AI queue cron tick failed"
                    );
                }
            }
            let processed = self.run_once_inner(Some(&mut shutdown)).await;
            match processed {
                Ok(true) => continue,
                Ok(false) => {
                    tokio::select! {
                        _ = shutdown.changed() => break,
                        _ = self.notify.notified() => {},
                        _ = tokio::time::sleep(poll) => {},
                    }
                }
                Err(error) => {
                    tracing::error!(
                        plugin = "core",
                        module = "ai_queue",
                        worker = worker_id,
                        error = %error,
                        "AI queue worker iteration failed"
                    );
                    tokio::select! {
                        _ = shutdown.changed() => break,
                        _ = tokio::time::sleep(poll) => {},
                    }
                }
            }
        }
    }
}

/// Handle returned by [`AiQueue::start_workers`].
pub struct WorkerHandle {
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl WorkerHandle {
    /// Trigger graceful shutdown and wait until running tasks are returned to
    /// pending and workers exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

impl Drop for WorkerHandle {
    fn drop(&mut self) {
        // Dropping the handle without calling shutdown must still stop the
        // workers (and return in-flight tasks to pending), not leave them in a
        // closed-channel busy loop.
        let _ = self.shutdown_tx.send(true);
    }
}

/// Claimed task plus its unique claim token.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaimedTask {
    pub task: TaskRow,
    pub claim_token: String,
}

/// Register post-commit handlers for declarative plugin preprocessor bindings
/// and register their descriptors in the queue.
#[cfg(feature = "ai")]
pub fn register_declarative_hooks(hooks: &HookEngine, queue: Arc<AiQueue>, plugins_dir: &Path) {
    for binding in hooks.preprocessor_bindings() {
        if binding.registration.phase != HookPhase::PostCommit {
            tracing::warn!(
                plugin = %binding.registration.plugin,
                hook = %binding.registration.event,
                module = "ai_queue",
                "pre-commit declarative AI hooks are not supported; use post_commit"
            );
            continue;
        }
        let plugin = binding.registration.plugin.clone();
        let path = plugins_dir.join(&plugin);
        match load_manifest(&path) {
            Ok(descriptor) => queue.register_plugin(&descriptor),
            Err(error) => {
                tracing::warn!(
                    plugin = %plugin,
                    module = "ai_queue",
                    error = %error,
                    "failed to load plugin descriptor for declarative AI hook"
                );
                continue;
            }
        }
        let handler = Arc::new(DeclarativeHookHandler {
            queue: queue.clone(),
            plugin: plugin.clone(),
            handler_path: binding.config_ref.clone(),
        });
        hooks.register_shared(binding.registration, handler);
    }
}

struct DeclarativeHookHandler {
    queue: Arc<AiQueue>,
    plugin: String,
    handler_path: String,
}

#[async_trait::async_trait]
impl crate::hooks::InternalHandler for DeclarativeHookHandler {
    async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
        self.queue
            .handle_hook_event(&self.plugin, &self.handler_path, event)
            .await
            .map(|_| ())
            .map_err(|error| HookError::new(error.to_string()))
    }
}

// ---------------------------------------------------------------------------
// Token bucket (documented deviation: no external `governor` crate)
// ---------------------------------------------------------------------------

struct TokenBucket {
    rpm: u32,
    rate_per_sec: f64,
    capacity: f64,
    state: Mutex<BucketState>,
}

struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(rpm: u32) -> Self {
        let rate_per_sec = f64::from(rpm) / 60.0;
        Self {
            rpm,
            rate_per_sec,
            capacity: 1.0,
            state: Mutex::new(BucketState {
                tokens: 1.0,
                last_refill: Instant::now(),
            }),
        }
    }

    fn refill(state: &mut BucketState, rate_per_sec: f64, capacity: f64) {
        let now = Instant::now();
        let elapsed = now.duration_since(state.last_refill).as_secs_f64();
        state.last_refill = now;
        state.tokens = (state.tokens + elapsed * rate_per_sec).min(capacity);
    }

    /// Consume one token, sleeping until available when the bucket is empty.
    /// `rate_limit_rpm == 0` means unlimited.
    async fn acquire(&self) {
        if self.rpm == 0 {
            return;
        }
        loop {
            let wait = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                Self::refill(&mut state, self.rate_per_sec, self.capacity);
                if state.tokens >= 1.0 {
                    state.tokens -= 1.0;
                    return;
                }
                let missing = 1.0 - state.tokens;
                Duration::from_secs_f64((missing / self.rate_per_sec).max(0.001))
            };
            tokio::time::sleep(wait).await;
        }
    }
}

// ---------------------------------------------------------------------------
// Queue plan/context types
// ---------------------------------------------------------------------------

struct EnqueuePlan {
    priority: i64,
    model_override: Option<String>,
    hook: Option<String>,
    schema: Option<String>,
    chat_id: Option<String>,
    project_id: Option<String>,
    mode: String,
    batch: BatchSpec,
    cron_key: Option<String>,
    prepared_batch: bool,
}

#[derive(Debug, Clone, Copy)]
struct BatchSpec {
    max_messages: u32,
    max_window_seconds: u64,
}

enum BatchTxResult {
    Existing(String, bool),
    CacheHit(String, CachedResponse),
    Created(String, AiRequest),
    DedupConflict(String),
}

enum PerMessageTxResult {
    Created(String),
    Deduplicated(String),
    CacheHit(CachedResponse),
    DedupConflict,
}

struct CachedResponse {
    response: Value,
    model: String,
}

struct NewTask {
    task_id: String,
    plugin: String,
    preprocessor: String,
    hook: Option<String>,
    chat_id: Option<String>,
    project_id: Option<String>,
    payload: String,
    prompt_hash: String,
    priority: i64,
    created_at: String,
    next_attempt_at: String,
    batch_key: Option<String>,
    active_batch_key: Option<String>,
    cron_key: Option<String>,
    model: Option<String>,
    result_schema: Option<String>,
    mode: Option<String>,
    window_start: Option<i64>,
}

#[derive(Debug)]
enum QueueTaskError {
    Ai(AiError),
    Queue(AiQueueError),
    Json(String),
    /// The running claim was cancelled/reassigned; result must be discarded
    /// without writing mapper/cache/failure state.
    ClaimLost,
}

impl std::fmt::Display for QueueTaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueueTaskError::Ai(error) => write!(f, "{error}"),
            QueueTaskError::Queue(error) => write!(f, "{error}"),
            QueueTaskError::Json(error) => write!(f, "JSON error: {error}"),
            QueueTaskError::ClaimLost => write!(f, "task claim lost"),
        }
    }
}

impl std::error::Error for QueueTaskError {}

impl QueueTaskError {
    fn is_retryable(&self) -> bool {
        match self {
            QueueTaskError::Ai(error) => error.is_retryable(),
            QueueTaskError::Queue(error) => match error {
                AiQueueError::Ai(ai) => ai.is_retryable(),
                AiQueueError::Api(api) => matches!(
                    api,
                    ApiError::InvalidJson(_)
                        | ApiError::SchemaValidation(_)
                        | ApiError::TypeMismatch { .. }
                        | ApiError::MissingRequired { .. }
                        | ApiError::ContextMissing { .. }
                        | ApiError::Transform { .. }
                        | ApiError::Conflict { .. }
                        | ApiError::Db(_)
                ),
                _ => false,
            },
            QueueTaskError::Json(_) | QueueTaskError::ClaimLost => false,
        }
    }
}

impl From<AiError> for QueueTaskError {
    fn from(error: AiError) -> Self {
        QueueTaskError::Ai(error)
    }
}

impl From<AiQueueError> for QueueTaskError {
    fn from(error: AiQueueError) -> Self {
        QueueTaskError::Queue(error)
    }
}

// ---------------------------------------------------------------------------
// Hook YAML parsing and condition evaluation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
struct RawHookFile {
    #[serde(default)]
    preprocessor: Option<String>,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    condition: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    priority: Option<i64>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    batch: Option<RawBatch>,
    #[serde(default)]
    cron: Option<RawCron>,
    #[serde(default)]
    handlers: Vec<RawHookHandler>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawHookHandler {
    #[serde(default)]
    preprocessor: Option<String>,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    condition: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    priority: Option<i64>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    batch: Option<RawBatch>,
    #[serde(default)]
    cron: Option<RawCron>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawBatch {
    #[serde(default)]
    max_messages: Option<u32>,
    #[serde(default)]
    max_window_seconds: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawCron {
    #[serde(default, alias = "seconds", alias = "interval_seconds")]
    interval_s: Option<u64>,
}

fn hook_handlers(file: &RawHookFile) -> Vec<RawHookHandler> {
    if !file.handlers.is_empty() {
        return file.handlers.clone();
    }
    if let Some(preprocessor) = &file.preprocessor {
        return vec![RawHookHandler {
            preprocessor: Some(preprocessor.clone()),
            schema: file.schema.clone(),
            condition: file.condition.clone(),
            mode: file.mode.clone(),
            priority: file.priority,
            model: file.model.clone(),
            batch: file.batch.clone(),
            cron: file.cron.clone(),
        }];
    }
    Vec::new()
}

fn read_hook_file(
    descriptor: &PluginDescriptor,
    handler_path: &str,
) -> Result<RawHookFile, AiQueueError> {
    let path = descriptor.root.join(handler_path);
    let text = std::fs::read_to_string(&path).map_err(|error| {
        AiQueueError::Io(format!("failed to read '{}': {error}", path.display()))
    })?;
    let raw: Value = serde_yaml::from_str(&text).map_err(|error| {
        AiQueueError::Json(format!("invalid hook YAML '{}': {error}", path.display()))
    })?;
    if raw.get("handlers").is_some() {
        let file: RawHookFile = serde_json::from_value(raw).map_err(|error| {
            AiQueueError::Json(format!(
                "invalid hook definition '{}': {error}",
                path.display()
            ))
        })?;
        return Ok(file);
    }
    let handler: RawHookHandler = serde_json::from_value(raw).map_err(|error| {
        AiQueueError::Json(format!(
            "invalid hook definition '{}': {error}",
            path.display()
        ))
    })?;
    Ok(RawHookFile {
        preprocessor: handler.preprocessor.clone(),
        schema: handler.schema.clone(),
        condition: handler.condition.clone(),
        mode: handler.mode.clone(),
        priority: handler.priority,
        model: handler.model.clone(),
        batch: handler.batch.clone(),
        cron: handler.cron.clone(),
        handlers: if handler.preprocessor.is_some() {
            Vec::new()
        } else {
            vec![handler]
        },
    })
}

fn extra_string(extra: Option<&Map<String, Value>>, key: &str) -> Option<String> {
    extra
        .and_then(|map| map.get(key))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn normalize_schema_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let without_prefix = trimmed.strip_prefix("schemas/").unwrap_or(trimmed);
    let without_ext = without_prefix
        .strip_suffix(".yaml")
        .unwrap_or(without_prefix);
    without_ext.to_string()
}

fn batch_spec(
    extra: Option<&Value>,
    plugin_config: &Value,
    defaults: &AiBatchConfig,
) -> Result<BatchSpec, AiQueueError> {
    let value = extra
        .filter(|value| value.is_object())
        .or_else(|| plugin_config.get("batch").filter(|value| value.is_object()));
    let max_messages = value
        .and_then(|v| v.get("max_messages"))
        .and_then(Value::as_u64)
        .map(|v| v as u32)
        .unwrap_or(defaults.max_messages);
    let max_window_seconds = value
        .and_then(|v| v.get("max_window_seconds"))
        .and_then(Value::as_u64)
        .unwrap_or(defaults.max_window_seconds);
    if max_messages == 0 {
        return Err(AiQueueError::InvalidParams(
            "batch.max_messages must be greater than zero".into(),
        ));
    }
    Ok(BatchSpec {
        max_messages,
        max_window_seconds,
    })
}

fn cron_interval_from(cron: Option<&RawCron>, plugin_config: &Value) -> Option<u64> {
    cron.and_then(|c| c.interval_s).or_else(|| {
        plugin_config
            .get("cron")
            .and_then(|v| v.get("interval_s"))
            .and_then(Value::as_u64)
    })
}

fn effective_plugin_config(
    descriptor: &PluginDescriptor,
    source_id: Option<&str>,
    chat_id: Option<&str>,
    project_id: Option<&str>,
) -> Value {
    plugins::config_get(descriptor, source_id, chat_id, project_id).unwrap_or_else(|_| json!({}))
}

fn payload_source_id(payload: &Value) -> Option<String> {
    match payload {
        Value::Array(items) => items.iter().find_map(payload_source_id),
        Value::Object(map) => map
            .get("source_id")
            .and_then(Value::as_str)
            .or_else(|| {
                map.get("chat")
                    .and_then(|chat| chat.get("source_id"))
                    .and_then(Value::as_str)
            })
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        _ => None,
    }
}

fn payload_event_id(payload: &Value) -> Option<&str> {
    payload.get("event_id").and_then(Value::as_str).or_else(|| {
        payload
            .get("message_json")
            .and_then(|inner| inner.get("event_id"))
            .and_then(Value::as_str)
    })
}

fn payload_window_start(payload: &Value) -> Option<i64> {
    if let Some(ts) = payload.get("origin_server_ts").and_then(Value::as_i64) {
        return Some(if ts > 10_000_000_000 { ts / 1000 } else { ts });
    }
    payload
        .as_array()
        .and_then(|items| items.iter().filter_map(payload_window_start).min())
}

fn prompt_context(
    payload: &Value,
    mode: &str,
    chat_id: Option<&str>,
    project_id: Option<&str>,
    plugin_config: Value,
) -> PromptContext {
    let last_item = payload
        .as_array()
        .and_then(|items| items.last())
        .cloned()
        .unwrap_or_else(|| payload.clone());
    let source_value = if mode == "batch" { &last_item } else { payload };
    let chat = source_value
        .get("chat")
        .cloned()
        .or_else(|| chat_id.map(|id| Value::String(id.to_string())))
        .unwrap_or(Value::Null);
    let project = source_value
        .get("project")
        .cloned()
        .or_else(|| project_id.map(|id| Value::String(id.to_string())))
        .unwrap_or(Value::Null);
    let (message_json, batch) = if mode == "batch" {
        (
            payload
                .as_array()
                .and_then(|items| items.last())
                .cloned()
                .unwrap_or(Value::Null),
            payload.clone(),
        )
    } else {
        (
            payload.clone(),
            payload.get("batch").cloned().unwrap_or(Value::Null),
        )
    };
    PromptContext::new()
        .with_message_json(message_json)
        .with_chat(chat)
        .with_project(project)
        .with_batch(batch)
        .with_config(plugin_config)
}

#[allow(clippy::too_many_arguments)]
fn mapper_context(
    chat_id: Option<&str>,
    project_id: Option<&str>,
    model: &str,
    window_start: i64,
    task_id: Option<&str>,
    plugin: &str,
    preprocessor: &str,
    hook: Option<&str>,
    prompt_hash: &str,
    payload: &Value,
) -> TaskContext {
    let mut context = TaskContext::new();
    if let Some(object) = payload.as_object() {
        for (key, value) in object {
            if matches!(
                key.as_str(),
                "chat_id" | "project_id" | "model" | "window_start"
            ) {
                continue;
            }
            context = context.insert(key.clone(), value.clone());
        }
    }
    if let Some(chat_id) = chat_id.filter(|v| !v.is_empty()) {
        context = context.insert("chat_id", chat_id.to_string());
    }
    if let Some(project_id) = project_id.filter(|v| !v.is_empty()) {
        context = context.insert("project_id", project_id.to_string());
    }
    context = context
        .insert("model", model.to_string())
        .insert("window_start", window_start)
        .insert("plugin", plugin.to_string())
        .insert("preprocessor", preprocessor.to_string())
        .insert("prompt_hash", prompt_hash.to_string());
    if let Some(task_id) = task_id {
        context = context.insert("task_id", task_id.to_string());
    }
    if let Some(hook) = hook {
        context = context.insert("hook", hook.to_string());
    }
    context
}

#[allow(clippy::too_many_arguments)]
fn result_event_payload(
    task_id: &str,
    plugin: &str,
    preprocessor: &str,
    hook: Option<&str>,
    chat_id: Option<&str>,
    project_id: Option<&str>,
    prompt_hash: &str,
    model: &str,
    result: &Value,
    cached: bool,
) -> Value {
    json!({
        "task_id": task_id,
        "plugin": plugin,
        "preprocessor": preprocessor,
        "hook": hook,
        "chat_id": chat_id,
        "project_id": project_id,
        "prompt_hash": prompt_hash,
        "model": model,
        "cached": cached,
        "result": result,
    })
}

fn format_ts(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn now_iso() -> String {
    format_ts(Utc::now())
}

fn resolve_mapper_target(
    plugin_api: &PluginApi,
    schema: Option<&str>,
) -> Result<Option<(String, String)>, ApiError> {
    let schema_name = match schema {
        Some(name) => Some(name.to_string()),
        None => {
            let names = plugin_api.schema_names();
            if names.len() == 1 {
                Some(names[0].to_string())
            } else {
                None
            }
        }
    };
    let Some(schema_name) = schema_name else {
        return Ok(None);
    };
    let Some(compiled) = plugin_api.schema(&schema_name) else {
        return Err(ApiError::UnknownSchema(schema_name));
    };
    Ok(Some((schema_name, compiled.table().to_string())))
}

fn stable_key(prefix: &str, parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prefix.as_bytes());
    for part in parts {
        hasher.update([0]);
        hasher.update(part.as_bytes());
    }
    format!("{prefix}:{}", hex::encode(hasher.finalize()))
}

fn is_sqlx_unique_violation(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(database) => {
            let code = database.code().unwrap_or_default();
            matches!(code.as_ref(), "23505" | "23000" | "1062" | "1555" | "2067")
                || database.message().to_ascii_lowercase().contains("unique")
                || database
                    .message()
                    .to_ascii_lowercase()
                    .contains("duplicate")
        }
        _ => false,
    }
}

fn error_is_unique_violation(error: &AiQueueError) -> bool {
    match error {
        AiQueueError::Db(error) => is_sqlx_unique_violation(error),
        _ => false,
    }
}

async fn extend_claim_with_pool(
    pool: &DbPool,
    task_id: &str,
    claim_token: &str,
) -> Result<bool, AiQueueError> {
    let now = format_ts(Utc::now());
    let mut tx = begin_tx(pool).await?;
    let result = tx
        .execute(
            "UPDATE core_ai_tasks SET claimed_at = ?, updated_at = ? WHERE task_id = ? AND status = 'running' AND claim_token = ?",
            &[
                Bind::Text(now.clone()),
                Bind::Text(now),
                Bind::Text(task_id.to_string()),
                Bind::Text(claim_token.to_string()),
            ],
        )
        .await;
    match result {
        Ok(affected) => {
            commit_tx(tx).await?;
            Ok(affected == 1)
        }
        Err(error) => {
            rollback_tx(tx).await;
            Err(error.into())
        }
    }
}

// ---------------------------------------------------------------------------
// Dialect-unified SQL transaction helper (single place for placeholders/binds)
// ---------------------------------------------------------------------------

enum Bind {
    Text(String),
    OptText(Option<String>),
    Int32(i32),
    OptInt64(Option<i64>),
    Bool(bool),
}

fn fix_placeholders(dialect: Dialect, sql: &str) -> String {
    if dialect != Dialect::Postgres {
        return sql.to_string();
    }
    let mut result = String::with_capacity(sql.len() + 8);
    let mut index = 1;
    for ch in sql.chars() {
        if ch == '?' {
            result.push('$');
            result.push_str(&index.to_string());
            index += 1;
        } else {
            result.push(ch);
        }
    }
    result
}

macro_rules! apply_binds {
    ($query:expr, $binds:expr) => {{
        let mut query = $query;
        for bind in $binds.iter() {
            query = match bind {
                Bind::Text(value) => query.bind(value.as_str()),
                Bind::OptText(value) => query.bind(value.as_deref()),
                Bind::Int32(value) => query.bind(*value),
                Bind::OptInt64(value) => query.bind(*value),
                Bind::Bool(value) => query.bind(*value),
            };
        }
        query
    }};
}

macro_rules! task_from_row {
    ($row:expr, $int:ty, $big:ty) => {{
        Ok::<TaskRow, sqlx::Error>(TaskRow {
            task_id: $row.try_get("task_id")?,
            plugin: $row.try_get("plugin")?,
            preprocessor: $row.try_get("preprocessor")?,
            hook: $row.try_get("hook")?,
            chat_id: $row.try_get("chat_id")?,
            project_id: $row.try_get("project_id")?,
            payload: $row.try_get("payload")?,
            prompt_hash: $row.try_get("prompt_hash")?,
            priority: $row.try_get::<$int, _>("priority")? as i64,
            status: $row.try_get("status")?,
            attempts: $row.try_get::<$int, _>("attempts")? as i64,
            next_attempt_at: $row.try_get("next_attempt_at")?,
            error: $row.try_get("error")?,
            created_at: $row.try_get("created_at")?,
            finished_at: $row.try_get("finished_at")?,
            updated_at: $row.try_get("updated_at")?,
            claimed_at: $row.try_get("claimed_at")?,
            claim_token: $row.try_get("claim_token")?,
            batch_key: $row.try_get("batch_key")?,
            model: $row.try_get("model")?,
            result_schema: $row.try_get("result_schema")?,
            mode: $row.try_get("mode")?,
            window_start: $row
                .try_get::<Option<$big>, _>("window_start")?
                .map(|value| value as i64),
        })
    }};
}

struct AiSummaryTargetMeta {
    summary_id: String,
    scope_type: String,
    scope_id: String,
    level: i64,
    from_event_id: Option<String>,
    to_event_id: Option<String>,
}

fn parse_ai_summary_target(payload: &Value) -> Result<AiSummaryTargetMeta, String> {
    let target = payload
        .as_array()
        .and_then(|items| items.iter().find_map(|item| item.get("summary_target")))
        .or_else(|| payload.get("summary_target"))
        .ok_or_else(|| "AI summary payload is missing summary_target metadata".to_string())?;
    let target = target
        .as_object()
        .ok_or_else(|| "AI summary summary_target must be an object".to_string())?;
    let summary_id = target
        .get("summary_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "AI summary summary_target.summary_id is required".to_string())?
        .to_string();
    let scope_type = target
        .get("scope_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "AI summary summary_target.scope_type is required".to_string())?
        .to_string();
    if !matches!(scope_type.as_str(), "session" | "project" | "chat") {
        return Err(
            "AI summary summary_target.scope_type must be session|project|chat".to_string(),
        );
    }
    let scope_id = target
        .get("scope_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "AI summary summary_target.scope_id is required".to_string())?
        .to_string();
    let level = target
        .get("level")
        .and_then(Value::as_i64)
        .ok_or_else(|| "AI summary summary_target.level must be an integer".to_string())?;
    if !(0..=10).contains(&level) {
        return Err("AI summary summary_target.level is out of range".to_string());
    }
    let opt_string = |key: &str| -> Option<String> {
        target
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
    };
    Ok(AiSummaryTargetMeta {
        summary_id,
        scope_type,
        scope_id,
        level,
        from_event_id: opt_string("from_event_id"),
        to_event_id: opt_string("to_event_id"),
    })
}

enum Tx {
    Sqlite(sqlx::Transaction<'static, Sqlite>),
    Postgres(sqlx::Transaction<'static, Postgres>),
    MySql(sqlx::Transaction<'static, MySql>),
}

impl Tx {
    fn dialect(&self) -> Dialect {
        match self {
            Tx::Sqlite(_) => Dialect::Sqlite,
            Tx::Postgres(_) => Dialect::Postgres,
            Tx::MySql(_) => Dialect::MySql,
        }
    }

    async fn execute(&mut self, sql: &str, binds: &[Bind]) -> Result<u64, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                Ok(query.execute(&mut **conn).await?.rows_affected())
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                Ok(query.execute(&mut **conn).await?.rows_affected())
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                Ok(query.execute(&mut **conn).await?.rows_affected())
            }
        }
    }

    async fn fetch_optional_string(
        &mut self,
        sql: &str,
        binds: &[Bind],
    ) -> Result<Option<String>, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_optional(&mut **conn).await
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_optional(&mut **conn).await
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_optional(&mut **conn).await
            }
        }
    }

    async fn fetch_all_strings(
        &mut self,
        sql: &str,
        binds: &[Bind],
    ) -> Result<Vec<String>, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_all(&mut **conn).await
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_all(&mut **conn).await
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query_scalar::<_, String>(&sql), binds);
                query.fetch_all(&mut **conn).await
            }
        }
    }

    async fn fetch_domain_hierarchy(
        &mut self,
        project_id: &str,
    ) -> Result<Vec<(String, String, Option<String>)>, sqlx::Error> {
        let sql = fix_placeholders(
            self.dialect(),
            "SELECT domain_id, domain_key, parent_id FROM knowledge_extractor_domains WHERE project_id = ?",
        );
        let binds = [Bind::Text(project_id.to_string())];
        macro_rules! collect_rows {
            ($conn:expr) => {{
                let query = apply_binds!(sqlx::query(&sql), &binds);
                let rows = query.fetch_all(&mut **$conn).await?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    out.push((
                        row.try_get("domain_id")?,
                        row.try_get("domain_key")?,
                        row.try_get("parent_id")?,
                    ));
                }
                Ok(out)
            }};
        }
        match self {
            Tx::Sqlite(conn) => collect_rows!(conn),
            Tx::Postgres(conn) => collect_rows!(conn),
            Tx::MySql(conn) => collect_rows!(conn),
        }
    }

    async fn fetch_optional_task(
        &mut self,
        sql: &str,
        binds: &[Bind],
    ) -> Result<Option<TaskRow>, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| task_from_row!(row, i64, i64)).transpose()
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| task_from_row!(row, i32, i64)).transpose()
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| task_from_row!(row, i32, i64)).transpose()
            }
        }
    }

    async fn fetch_optional_cache(
        &mut self,
        sql: &str,
        binds: &[Bind],
    ) -> Result<Option<CachedRow>, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        macro_rules! cache_from_row {
            ($row:expr) => {{
                Ok::<CachedRow, sqlx::Error>(CachedRow {
                    prompt_hash: $row.try_get("prompt_hash")?,
                    model: $row.try_get("model")?,
                    response: $row.try_get("response")?,
                    created_at: $row.try_get("created_at")?,
                })
            }};
        }
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| cache_from_row!(row)).transpose()
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| cache_from_row!(row)).transpose()
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| cache_from_row!(row)).transpose()
            }
        }
    }

    async fn fetch_optional_chat(
        &mut self,
        sql: &str,
        binds: &[Bind],
    ) -> Result<Option<(String, Option<String>, Option<String>)>, sqlx::Error> {
        let dialect = self.dialect();
        let sql = fix_placeholders(dialect, sql);
        macro_rules! chat_from_row {
            ($row:expr) => {{
                Ok::<(String, Option<String>, Option<String>), sqlx::Error>((
                    $row.try_get("chat_type")?,
                    $row.try_get("title")?,
                    $row.try_get("source_id")?,
                ))
            }};
        }
        match self {
            Tx::Sqlite(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| chat_from_row!(row)).transpose()
            }
            Tx::Postgres(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| chat_from_row!(row)).transpose()
            }
            Tx::MySql(conn) => {
                let query = apply_binds!(sqlx::query(&sql), binds);
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| chat_from_row!(row)).transpose()
            }
        }
    }

    async fn insert_dedup(
        &mut self,
        prompt_hash: &str,
        task_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let sql = match self.dialect() {
            Dialect::Sqlite | Dialect::Postgres => {
                "INSERT INTO core_ai_active_dedup (prompt_hash, task_id) VALUES (?, ?) ON CONFLICT (prompt_hash) DO NOTHING"
            }
            Dialect::MySql => {
                "INSERT IGNORE INTO core_ai_active_dedup (prompt_hash, task_id) VALUES (?, ?)"
            }
        };
        let affected = self
            .execute(
                sql,
                &[
                    Bind::Text(prompt_hash.to_string()),
                    Bind::Text(task_id.to_string()),
                ],
            )
            .await?;
        Ok(affected == 1)
    }

    async fn lock_claim(&mut self, task_id: &str, claim_token: &str) -> Result<bool, sqlx::Error> {
        let sql = match self.dialect() {
            Dialect::Sqlite => {
                "SELECT task_id FROM core_ai_tasks WHERE task_id = ? AND status = 'running' AND claim_token = ?"
            }
            Dialect::Postgres | Dialect::MySql => {
                "SELECT task_id FROM core_ai_tasks WHERE task_id = ? AND status = 'running' AND claim_token = ? FOR UPDATE"
            }
        };
        Ok(self
            .fetch_optional_string(
                sql,
                &[
                    Bind::Text(task_id.to_string()),
                    Bind::Text(claim_token.to_string()),
                ],
            )
            .await?
            .is_some())
    }

    async fn store_ai_summary(
        &mut self,
        target: &AiSummaryTargetMeta,
        body: &str,
        response: &AiResponse,
        now: &str,
    ) -> Result<(), sqlx::Error> {
        let conflict = match self.dialect() {
            Dialect::MySql => {
                "ON DUPLICATE KEY UPDATE from_event_id = VALUES(from_event_id), to_event_id = VALUES(to_event_id), body = VALUES(body), token_count = VALUES(token_count), model = VALUES(model), prompt_hash = VALUES(prompt_hash), created_at = VALUES(created_at)"
            }
            _ => {
                "ON CONFLICT (summary_id) DO UPDATE SET from_event_id = excluded.from_event_id, to_event_id = excluded.to_event_id, body = excluded.body, token_count = excluded.token_count, model = excluded.model, prompt_hash = excluded.prompt_hash, created_at = excluded.created_at"
            }
        };
        let sql = format!(
            "INSERT INTO summary_nodes (summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) {conflict}"
        );
        let estimator = crate::tokens::HeuristicTokenEstimator::new();
        let token_count = crate::tokens::TokenEstimator::estimate(&estimator, body) as i64;
        self.execute(
            &sql,
            &[
                Bind::Text(target.summary_id.clone()),
                Bind::Text(target.scope_type.clone()),
                Bind::Text(target.scope_id.clone()),
                Bind::OptInt64(Some(target.level)),
                Bind::OptText(target.from_event_id.clone()),
                Bind::OptText(target.to_event_id.clone()),
                Bind::Text(body.to_string()),
                Bind::OptInt64(Some(token_count)),
                Bind::Text(response.model.clone()),
                Bind::Text(response.prompt_hash.clone()),
                Bind::Text(now.to_string()),
            ],
        )
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_knowledge_document(
        &mut self,
        api: &PluginApi,
        descriptor: &PluginDescriptor,
        schema_name: &str,
        response: &Value,
        payload: &Value,
        chat_id: Option<&str>,
        project_id: Option<&str>,
        model: &str,
        prompt_hash: &str,
    ) -> Result<Vec<GraphEdgeSpec>, ApiError> {
        let document = api.validate_document(schema_name, response)?;
        let config = plugins::config_get(
            descriptor,
            payload_source_id(payload).as_deref(),
            chat_id,
            project_id,
        )
        .unwrap_or_else(|_| json!({}));
        let limits = KnowledgeLimits::from_config(&config);
        let meta = KnowledgeMeta {
            project_id: project_id.map(str::to_owned),
            chat_id: chat_id.map(str::to_owned),
            model: model.to_string(),
            prompt_hash: prompt_hash.to_string(),
        };
        let existing_rows = match project_id.map(str::trim).filter(|id| !id.is_empty()) {
            Some(project_id) => self.fetch_domain_hierarchy(project_id).await?,
            None => Vec::new(),
        };
        let id_to_key: std::collections::HashMap<String, String> = existing_rows
            .iter()
            .map(|(domain_id, domain_key, _)| (domain_id.clone(), domain_key.clone()))
            .collect();
        let mut existing_parents = ExistingDomainParents::new();
        for (_, domain_key, parent_id) in &existing_rows {
            let parent_key = parent_id
                .as_ref()
                .and_then(|parent_id| id_to_key.get(parent_id).cloned());
            existing_parents.insert(domain_key.clone(), parent_key);
        }
        let plan =
            normalize_document_with_existing(&document, payload, &meta, limits, &existing_parents)?;
        let table_for = |schema: &str| -> Result<String, ApiError> {
            api.schema(schema)
                .map(|compiled| compiled.table().to_string())
                .ok_or_else(|| ApiError::UnknownSchema(schema.to_string()))
        };
        let domains_table = table_for("domains")?;
        let facts_table = table_for("facts")?;
        let fact_domains_table = table_for("fact_domains")?;
        let relations_table = table_for("relations")?;
        let base_context = api.context().clone();
        let with_context = |context: &TaskContext, inserts: &[(&str, Value)]| -> TaskContext {
            let mut next = context.clone();
            for (key, value) in inserts {
                next = next.insert(*key, value.clone());
            }
            next
        };
        let opt_string = |value: Option<&str>| match value {
            Some(text) => Value::String(text.to_string()),
            None => Value::Null,
        };
        for row in &plan.domains {
            let context = with_context(
                &base_context,
                &[
                    ("domain_id", Value::String(row.domain_id.clone())),
                    ("domain_key", Value::String(row.domain_key.clone())),
                ],
            );
            let row_api = api.with_context(context);
            self.insert_mapped_in_tx(&row_api, "domains", &domains_table, &row.row_json())
                .await?;
        }
        for row in &plan.facts {
            let context = with_context(
                &base_context,
                &[
                    ("fact_id", Value::String(row.fact_id.clone())),
                    ("project_id", Value::String(row.project_id.clone())),
                    ("chat_id", opt_string(row.chat_id.as_deref())),
                    ("event_id", Value::String(row.event_id.clone())),
                    ("author_id", opt_string(row.author_id.as_deref())),
                    (
                        "event_ts",
                        match row.event_ts {
                            Some(ts) => json!(ts),
                            None => Value::Null,
                        },
                    ),
                ],
            );
            let row_api = api.with_context(context);
            self.insert_mapped_in_tx(&row_api, "facts", &facts_table, &row.row_json())
                .await?;
        }
        for row in &plan.fact_domains {
            let context = with_context(
                &base_context,
                &[
                    ("fact_id", Value::String(row.fact_id.clone())),
                    ("domain_id", Value::String(row.domain_id.clone())),
                ],
            );
            let row_api = api.with_context(context);
            self.insert_mapped_in_tx(&row_api, "fact_domains", &fact_domains_table, &json!({}))
                .await?;
        }
        for row in &plan.relations {
            let context = with_context(
                &base_context,
                &[
                    ("relation_id", Value::String(row.relation_id.clone())),
                    ("project_id", Value::String(row.project_id.clone())),
                    ("source_type", Value::String(row.source_type.clone())),
                    ("source_id", Value::String(row.source_id.clone())),
                    ("target_type", Value::String(row.target_type.clone())),
                    ("target_id", Value::String(row.target_id.clone())),
                    ("relation_type", Value::String(row.relation_type.clone())),
                    (
                        "weight",
                        match row.weight {
                            Some(weight) => serde_json::Number::from_f64(weight)
                                .map(Value::Number)
                                .unwrap_or(Value::Null),
                            None => Value::Null,
                        },
                    ),
                    (
                        "evidence_event_id",
                        Value::String(row.evidence_event_id.clone()),
                    ),
                    ("metadata", row.metadata.clone()),
                ],
            );
            let row_api = api.with_context(context);
            self.insert_mapped_in_tx(&row_api, "relations", &relations_table, &json!({}))
                .await?;
        }
        Ok(plan.graph_edges())
    }

    async fn insert_mapped_in_tx(
        &mut self,
        api: &PluginApi,
        schema: &str,
        table: &str,
        json: &Value,
    ) -> Result<(), ApiError> {
        match self {
            Tx::Sqlite(tx) => {
                let mut hook_tx = crate::ingest::HookTx::Sqlite(tx);
                api.insert_mapped_in_tx(&mut hook_tx, schema, table, json)
                    .await?;
            }
            Tx::Postgres(tx) => {
                let mut hook_tx = crate::ingest::HookTx::Postgres(tx);
                api.insert_mapped_in_tx(&mut hook_tx, schema, table, json)
                    .await?;
            }
            Tx::MySql(tx) => {
                let mut hook_tx = crate::ingest::HookTx::MySql(tx);
                api.insert_mapped_in_tx(&mut hook_tx, schema, table, json)
                    .await?;
            }
        }
        Ok(())
    }
}

struct CachedRow {
    #[allow(dead_code)]
    prompt_hash: String,
    model: String,
    response: String,
    created_at: String,
}

async fn begin_tx(pool: &DbPool) -> Result<Tx, sqlx::Error> {
    // sqlx Transaction owns rollback-on-drop, so cancellation of a future
    // holding Tx never returns a connection with a leaked open transaction.
    match pool {
        DbPool::Sqlite(pool) => Ok(Tx::Sqlite(pool.begin_with("BEGIN IMMEDIATE").await?)),
        DbPool::Postgres(pool) => Ok(Tx::Postgres(pool.begin().await?)),
        DbPool::MySql(pool) => Ok(Tx::MySql(pool.begin().await?)),
    }
}

async fn commit_tx(tx: Tx) -> Result<(), sqlx::Error> {
    match tx {
        Tx::Sqlite(tx) => tx.commit().await,
        Tx::Postgres(tx) => tx.commit().await,
        Tx::MySql(tx) => tx.commit().await,
    }
}

async fn rollback_tx(tx: Tx) {
    match tx {
        Tx::Sqlite(tx) => {
            let _ = tx.rollback().await;
        }
        Tx::Postgres(tx) => {
            let _ = tx.rollback().await;
        }
        Tx::MySql(tx) => {
            let _ = tx.rollback().await;
        }
    }
}

async fn insert_task_tx(tx: &mut Tx, task: &NewTask) -> Result<(), AiQueueError> {
    let now = now_iso();
    tx.execute(
        "INSERT INTO core_ai_tasks (task_id, plugin, preprocessor, hook, chat_id, project_id, payload, prompt_hash, priority, status, attempts, next_attempt_at, error, created_at, finished_at, updated_at, claimed_at, claim_token, batch_key, model, result_schema, mode, window_start, active_batch_key, cron_key) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, NULL, ?, NULL, ?, NULL, NULL, ?, ?, ?, ?, ?, ?, ?)",
        &[
            Bind::Text(task.task_id.clone()),
            Bind::Text(task.plugin.clone()),
            Bind::Text(task.preprocessor.clone()),
            Bind::OptText(task.hook.clone()),
            Bind::OptText(task.chat_id.clone()),
            Bind::OptText(task.project_id.clone()),
            Bind::Text(task.payload.clone()),
            Bind::Text(task.prompt_hash.clone()),
            Bind::Int32(i32::try_from(task.priority).unwrap_or(i32::MAX)),
            Bind::Text(task.next_attempt_at.clone()),
            Bind::Text(task.created_at.clone()),
            Bind::Text(now.clone()),
            Bind::OptText(task.batch_key.clone()),
            Bind::OptText(task.model.clone()),
            Bind::OptText(task.result_schema.clone()),
            Bind::OptText(task.mode.clone()),
            Bind::OptInt64(task.window_start),
            Bind::OptText(task.active_batch_key.clone()),
            Bind::OptText(task.cron_key.clone()),
        ],
    )
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Minimal safe condition evaluator for declarative hook YAML
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
struct CondValue(Value);

impl CondValue {
    fn truthy(&self) -> bool {
        match &self.0 {
            Value::Bool(value) => *value,
            Value::Null => false,
            Value::Number(number) => number.as_f64().is_some_and(|v| v != 0.0),
            Value::String(text) => !text.is_empty(),
            Value::Array(items) => !items.is_empty(),
            Value::Object(map) => !map.is_empty(),
        }
    }

    fn as_f64(&self) -> Option<f64> {
        self.0.as_f64()
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Num(f64),
    Op(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
}

fn tokenize_condition(input: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        match ch {
            '(' => {
                chars.next();
                tokens.push(Token::LParen);
            }
            ')' => {
                chars.next();
                tokens.push(Token::RParen);
            }
            '[' => {
                chars.next();
                tokens.push(Token::LBracket);
            }
            ']' => {
                chars.next();
                tokens.push(Token::RBracket);
            }
            ',' => {
                chars.next();
                tokens.push(Token::Comma);
            }
            '\'' | '"' => {
                let quote = ch;
                chars.next();
                let mut text = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        if let Some(escaped) = chars.next() {
                            text.push(escaped);
                        }
                    } else if c == quote {
                        closed = true;
                        break;
                    } else {
                        text.push(c);
                    }
                }
                if !closed {
                    return Err("unterminated string literal".into());
                }
                tokens.push(Token::Str(text));
            }
            '0'..='9' => {
                let mut text = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_ascii_digit() || c == '.' {
                        text.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                let number: f64 = text
                    .parse()
                    .map_err(|_| format!("invalid number '{text}'"))?;
                tokens.push(Token::Num(number));
            }
            'a'..='z' | 'A'..='Z' | '_' => {
                let mut text = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_ascii_alphanumeric() || c == '_' || c == '.' {
                        text.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Ident(text));
            }
            '=' | '!' | '<' | '>' => {
                chars.next();
                let mut op = ch.to_string();
                if let Some(&next) = chars.peek()
                    && (next == '=' || (ch == '<' && next == '>'))
                {
                    op.push(next);
                    chars.next();
                }
                if !matches!(op.as_str(), "==" | "!=" | "<" | ">" | "<=" | ">=") {
                    return Err(format!("invalid operator '{op}'"));
                }
                tokens.push(Token::Op(op));
            }
            other => return Err(format!("unexpected character '{other}'")),
        }
    }
    Ok(tokens)
}

struct ConditionParser<'a> {
    tokens: Vec<Token>,
    pos: usize,
    payload: &'a Value,
    config: &'a Value,
}

impl<'a> ConditionParser<'a> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }

    fn is_keyword(&self, keyword: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(name)) if name == keyword)
    }

    fn parse_or(&mut self) -> Result<CondValue, String> {
        let mut left = self.parse_and()?;
        while self.is_keyword("or") {
            self.pos += 1;
            let right = self.parse_and()?;
            left = CondValue(Value::Bool(left.truthy() || right.truthy()));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<CondValue, String> {
        let mut left = self.parse_not()?;
        while self.is_keyword("and") {
            self.pos += 1;
            let right = self.parse_not()?;
            left = CondValue(Value::Bool(left.truthy() && right.truthy()));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<CondValue, String> {
        if self.is_keyword("not") {
            self.pos += 1;
            let value = self.parse_not()?;
            return Ok(CondValue(Value::Bool(!value.truthy())));
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<CondValue, String> {
        let left = self.parse_primary()?;
        if self.is_keyword("in") {
            self.pos += 1;
            let right = self.parse_primary()?;
            let found = match &right.0 {
                Value::Array(items) => items.iter().any(|item| item == &left.0),
                _ => false,
            };
            return Ok(CondValue(Value::Bool(found)));
        }
        if let Some(Token::Op(op)) = self.peek().cloned() {
            self.pos += 1;
            let right = self.parse_primary()?;
            let result = match op.as_str() {
                "==" => left.0 == right.0,
                "!=" => left.0 != right.0,
                "<" | ">" | "<=" | ">=" => match (left.as_f64(), right.as_f64()) {
                    (Some(a), Some(b)) => match op.as_str() {
                        "<" => a < b,
                        ">" => a > b,
                        "<=" => a <= b,
                        _ => a >= b,
                    },
                    _ => match (left.0.as_str(), right.0.as_str()) {
                        (Some(a), Some(b)) => match op.as_str() {
                            "<" => a < b,
                            ">" => a > b,
                            "<=" => a <= b,
                            _ => a >= b,
                        },
                        _ => false,
                    },
                },
                _ => false,
            };
            return Ok(CondValue(Value::Bool(result)));
        }
        Ok(left)
    }

    fn parse_primary(&mut self) -> Result<CondValue, String> {
        match self.next() {
            Some(Token::Str(text)) => Ok(CondValue(Value::String(text))),
            Some(Token::Num(number)) => Ok(CondValue(json!(number))),
            Some(Token::Ident(name)) => match name.as_str() {
                "true" => Ok(CondValue(Value::Bool(true))),
                "false" => Ok(CondValue(Value::Bool(false))),
                "null" => Ok(CondValue(Value::Null)),
                "len" => {
                    if !matches!(self.next(), Some(Token::LParen)) {
                        return Err("len expects '('".into());
                    }
                    let value = self.parse_or()?;
                    if !matches!(self.next(), Some(Token::RParen)) {
                        return Err("len expects ')'".into());
                    }
                    let length = match &value.0 {
                        Value::String(text) => text.chars().count(),
                        Value::Array(items) => items.len(),
                        Value::Object(map) => map.len(),
                        _ => 0,
                    };
                    Ok(CondValue(json!(length)))
                }
                _ => Ok(CondValue(resolve_condition_path(
                    &name,
                    self.payload,
                    self.config,
                ))),
            },
            Some(Token::LParen) => {
                let value = self.parse_or()?;
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err("expected ')'".into());
                }
                Ok(value)
            }
            Some(Token::LBracket) => {
                let mut items = Vec::new();
                loop {
                    match self.peek() {
                        Some(Token::RBracket) => {
                            self.pos += 1;
                            break;
                        }
                        None => return Err("unterminated list literal".into()),
                        _ => {
                            let value = self.parse_primary()?;
                            items.push(value.0);
                            if matches!(self.peek(), Some(Token::Comma)) {
                                self.pos += 1;
                            } else if !matches!(self.peek(), Some(Token::RBracket)) {
                                return Err("expected ',' or ']' in list".into());
                            }
                        }
                    }
                }
                Ok(CondValue(Value::Array(items)))
            }
            other => Err(format!("unexpected token {other:?}")),
        }
    }
}

fn resolve_condition_path(path: &str, payload: &Value, config: &Value) -> Value {
    if let Some(rest) = path.strip_prefix("config.") {
        return resolve_dot_path(config, rest).unwrap_or(Value::Null);
    }
    if path == "config" {
        return config.clone();
    }
    resolve_dot_path(payload, path)
        .or_else(|| resolve_dot_path(config, path))
        .unwrap_or(Value::Null)
}

fn resolve_dot_path(root: &Value, path: &str) -> Option<Value> {
    let mut current = root;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current.clone())
}

fn eval_condition(condition: &str, payload: &Value, config: &Value) -> Result<bool, String> {
    let tokens = tokenize_condition(condition)?;
    if tokens.is_empty() {
        return Ok(true);
    }
    let mut parser = ConditionParser {
        tokens,
        pos: 0,
        payload,
        config,
    };
    let value = parser.parse_or()?;
    if parser.pos != parser.tokens.len() {
        return Err("unexpected trailing tokens in condition".into());
    }
    Ok(value.truthy())
}

// ---------------------------------------------------------------------------
// Small helper used by hook tests and external callers
// ---------------------------------------------------------------------------

/// Compute a stable SHA-256 hash for a JSON value (helper for tests/tools).
pub fn hash_json(value: &Value) -> String {
    let payload = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
    hex::encode(Sha256::digest(payload.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropped_transaction_rolls_back_and_connection_is_reusable() {
        let dir = std::env::temp_dir().join(format!(
            "se-memory-ai-tx-drop-{}",
            crate::new_ulid().to_lowercase()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut config = AppConfig::default();
        config.db.sqlite.path = dir.join("db.sqlite").display().to_string();
        let pool = crate::db::init(
            &config,
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        )
        .await
        .unwrap();
        let queue = AiQueue::from_config(pool.clone(), &config, None, None);

        // Simulate cancellation/shutdown while a DB operation holds a Tx:
        // sqlx Transaction must roll back on drop and not leak an open tx.
        {
            let mut tx = begin_tx(&queue.pool).await.unwrap();
            tx.execute(
                "INSERT INTO core_ai_cache (prompt_hash, model, response, created_at) VALUES (?, ?, ?, ?)",
                &[
                    Bind::Text("dropped-hash".into()),
                    Bind::Text("model".into()),
                    Bind::Text("{}".into()),
                    Bind::Text(now_iso()),
                ],
            )
            .await
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            queue
                .pool
                .fetch("SELECT COUNT(*) FROM core_ai_cache")
                .await
                .unwrap(),
            0
        );

        // The pool/connection is still usable for a fresh committed tx.
        let mut tx = begin_tx(&queue.pool).await.unwrap();
        tx.execute(
            "INSERT INTO core_ai_cache (prompt_hash, model, response, created_at) VALUES (?, ?, ?, ?)",
            &[
                Bind::Text("committed-hash".into()),
                Bind::Text("model".into()),
                Bind::Text("{}".into()),
                Bind::Text(now_iso()),
            ],
        )
        .await
        .unwrap();
        commit_tx(tx).await.unwrap();
        assert_eq!(
            queue
                .pool
                .fetch("SELECT COUNT(*) FROM core_ai_cache")
                .await
                .unwrap(),
            1
        );
        pool.close().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}
