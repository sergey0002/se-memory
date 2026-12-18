#![cfg(feature = "ai")]

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use se_memory_core::ai::{AiClient, AiError, PromptContext, render_prompt};
use se_memory_core::ai_queue::{AiQueue, AiQueueError, EnqueueOutcome};
use se_memory_core::config::{
    AiBackoffConfig, AiBatchConfig, AiQueueConfig, AppConfig, DbDriver, DbUrlConfig,
};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::HookError;
use se_memory_core::plugin_api::{EnqueueOpts, TaskContext};
use se_memory_core::plugins::{PluginDescriptor, PluginLoader, load_manifest};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tracing_subscriber::fmt::MakeWriter;

const SECRET_KEY: &str = "sk-queue-test-secret-key";
const KEY_ENV: &str = "SE_MEMORY_TEST_QUEUE_AI_KEY";

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogGuard(Arc<Mutex<Vec<u8>>>);

impl Write for LogGuard {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogGuard(Arc::clone(&self.0))
    }
}

static LOG_BUFFER: OnceLock<LogBuffer> = OnceLock::new();

fn logs() -> String {
    let buffer = LOG_BUFFER.get_or_init(|| {
        let buffer = LogBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(buffer.clone())
            .finish();
        use tracing_subscriber::util::SubscriberInitExt as _;
        let _ = subscriber.try_init();
        buffer
    });
    String::from_utf8(
        buffer
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone(),
    )
    .unwrap_or_default()
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    body: Value,
}

#[derive(Debug, Clone)]
struct MockReply {
    status: u16,
    content: String,
    delay: Option<Duration>,
}

impl MockReply {
    fn ok(content: impl Into<String>) -> Self {
        Self {
            status: 200,
            content: content.into(),
            delay: None,
        }
    }

    fn delayed(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            content: "error".to_string(),
            delay: None,
        }
    }
}

type Responder = Arc<dyn Fn(&RecordedRequest, usize) -> MockReply + Send + Sync>;

#[derive(Clone)]
struct MockArgs {
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    responder: Responder,
}

struct MockServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl MockServer {
    fn count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

async fn mock_handler(State(state): State<MockArgs>, Json(body): Json<Value>) -> Response {
    let recorded = RecordedRequest { body };
    let index = {
        let mut requests = state
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let index = requests.len();
        requests.push(recorded.clone());
        index
    };
    let reply = (state.responder)(&recorded, index);
    if let Some(delay) = reply.delay {
        tokio::time::sleep(delay).await;
    }
    let status =
        axum::http::StatusCode::from_u16(reply.status).unwrap_or(axum::http::StatusCode::OK);
    let raw = json!({
        "id": "mock-completion",
        "object": "chat.completion",
        "model": "mock-model",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": reply.content},
            "finish_reason": "stop"
        }]
    })
    .to_string();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(raw))
        .unwrap()
}

async fn spawn_mock(
    responder: impl Fn(&RecordedRequest, usize) -> MockReply + Send + Sync + 'static,
) -> MockServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock AI server");
    let addr = listener.local_addr().expect("mock AI server addr");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .fallback(any(mock_handler))
        .with_state(MockArgs {
            requests: requests.clone(),
            responder: Arc::new(responder),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockServer {
        base_url: format!("http://{addr}/v1"),
        requests,
    }
}

fn temp_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "se-memory-ai-queue-{label}-{}-{n}-{}",
        std::process::id(),
        se_memory_core::new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

const PLUGIN_NAME: &str = "ai_test";

fn test_queue_config(workers: u32, rate_limit_rpm: u32, max_attempts: u32) -> AiQueueConfig {
    AiQueueConfig {
        workers,
        sqlite_workers: workers,
        rate_limit_rpm,
        max_attempts,
        backoff: AiBackoffConfig {
            base_s: 0,
            max_s: 0,
        },
        claim_timeout_s: 60,
        poll_interval_ms: 10,
        batch: AiBatchConfig {
            max_messages: 2,
            max_window_seconds: 3600,
        },
    }
}

fn app_config(root: &Path, base_url: &str, queue: AiQueueConfig) -> AppConfig {
    let mut config = AppConfig::default();
    config.db.sqlite.path = root.join("db.sqlite").display().to_string();
    config.ai.base_url = base_url.to_string();
    config.ai.api_key_env = Some(KEY_ENV.to_string());
    config.ai.model = "core-model".to_string();
    config.ai.request_timeout_s = 5;
    config.ai.queue = queue;
    config.plugins_dir = root.join("plugins").display().to_string();
    config
}

async fn database(config: &AppConfig) -> DbPool {
    db::init(
        config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("init test database")
}

fn create_plugin(root: &Path, name: &str, hook_yaml: &str) -> (PathBuf, PluginDescriptor) {
    let plugin_dir = root.join("plugins").join(name);
    std::fs::create_dir_all(plugin_dir.join("preprocessors/summarize")).unwrap();
    std::fs::create_dir_all(plugin_dir.join("preprocessors/hook")).unwrap();
    std::fs::create_dir_all(plugin_dir.join("schemas")).unwrap();
    std::fs::write(
        plugin_dir.join("manifest.yaml"),
        format!(
            "name: {name}\nversion: 1.0.0\ndescription: ai queue test plugin\ncore_version: \">=0.1.0, <2.0.0\"\nrequires_modules: []\ndepends_on: []\ntables: [{name}_items]\nhooks:\n  - event: message.created\n    phase: post_commit\n    on_error: continue\n    handler: preprocessors/hook/message.yaml\n"
        ),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("preprocessors/summarize/prompt.md"),
        "Summarize chat={{chat}} project={{project}} message={{message_json}} batch={{batch}} config={{config}}",
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("preprocessors/hook/message.yaml"),
        hook_yaml,
    )
    .unwrap();
    std::fs::write(plugin_dir.join("config.yaml"), "defaults: {}\n").unwrap();
    std::fs::write(
        plugin_dir.join("schemas/summary.yaml"),
        format!(
            r#"table: {name}_items
on_conflict: upsert
conflict_key: [item_id]
validation:
  type: object
  required: [summary]
  properties:
    summary: {{type: string}}
mapping:
  item_id: {{from: context, key: task_id, type: text, required: true}}
  chat_id: {{from: context, key: chat_id, type: text}}
  summary: {{path: "$.summary", type: text, required: true}}
  created_at: {{from: system, key: now_iso, type: text}}
"#
        ),
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).expect("load test plugin manifest");
    (plugin_dir, descriptor)
}

async fn create_table(pool: &DbPool, name: &str) {
    pool.execute(&format!(
        "CREATE TABLE {name}_items (item_id TEXT PRIMARY KEY, chat_id TEXT, summary TEXT, created_at TEXT)"
    ))
    .await
    .unwrap();
}

fn build_queue(
    pool: &DbPool,
    config: &AppConfig,
    descriptor: &PluginDescriptor,
    hooks: Option<HookEngine>,
) -> Arc<AiQueue> {
    let client = AiClient::from_config(&config.ai, &|name| {
        (name == KEY_ENV).then(|| SECRET_KEY.to_string())
    })
    .expect("build mock AI client");
    let queue = Arc::new(AiQueue::from_config(
        pool.clone(),
        config,
        Some(client),
        hooks,
    ));
    queue.register_plugin(descriptor);
    queue
}

async fn enqueue(
    queue: &AiQueue,
    descriptor: &PluginDescriptor,
    payload: Value,
    extra: Option<Value>,
) -> Result<EnqueueOutcome, AiQueueError> {
    let opts = EnqueueOpts {
        hook: Some("message.created".to_string()),
        schema: Some("summary".to_string()),
        extra,
        ..EnqueueOpts::default()
    };
    queue
        .enqueue_for_plugin(
            descriptor,
            "summarize",
            payload,
            opts,
            Some("!room:test".to_string()),
            Some("project_test".to_string()),
        )
        .await
}

async fn scalar(pool: &DbPool, sql: &str) -> i64 {
    let DbPool::Sqlite(pool) = pool else {
        unreachable!("tests use SQLite")
    };
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn execute(pool: &DbPool, sql: &str) {
    let DbPool::Sqlite(pool) = pool else {
        unreachable!("tests use SQLite")
    };
    sqlx::query(sql).execute(pool).await.unwrap();
}

async fn scalar_string(pool: &DbPool, sql: &str) -> String {
    let DbPool::Sqlite(pool) = pool else {
        unreachable!("tests use SQLite")
    };
    sqlx::query_scalar::<_, String>(sql)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn hook_ok() -> &'static str {
    r#"handlers:
  - preprocessor: summarize
    schema: schemas/summary.yaml
    mode: per_message
"#
}

#[tokio::test]
async fn restart_with_pending_tasks_drains_without_loss() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"restart-ok"}"#)).await;
    let root = temp_dir("restart");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    let queue1 = build_queue(&pool, &config, &descriptor, None);
    let first = enqueue(
        &queue1,
        &descriptor,
        json!({"event_id": "e1", "text_body": "one"}),
        None,
    )
    .await
    .unwrap();
    let second = enqueue(
        &queue1,
        &descriptor,
        json!({"event_id": "e2", "text_body": "two"}),
        None,
    )
    .await
    .unwrap();
    let task = queue1.get_task(&first.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.hook.as_deref(), Some("message.created"));
    assert_eq!(task.chat_id.as_deref(), Some("!room:test"));
    assert_eq!(task.project_id.as_deref(), Some("project_test"));
    assert_eq!(task.priority, 50);
    assert_eq!(task.attempts, 0);
    drop(queue1);

    // New queue instance on the same DB simulates a process restart.
    let queue2 = build_queue(&pool, &config, &descriptor, None);
    assert!(queue2.run_once().await.unwrap());
    assert!(queue2.run_once().await.unwrap());
    assert!(!queue2.run_once().await.unwrap());
    assert_eq!(mock.count(), 2);
    for id in [first.task_id, second.task_id] {
        let row = queue2.get_task(&id).await.unwrap().unwrap();
        assert_eq!(row.status, "done");
        assert_eq!(row.attempts, 0);
    }
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 2);
}

#[tokio::test]
async fn thousand_messages_survive_restart_without_task_loss() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"thousand-ok"}"#)).await;
    let root = temp_dir("thousand-restart");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    let queue1 = build_queue(&pool, &config, &descriptor, None);
    for index in 0..1000usize {
        let outcome = enqueue(
            &queue1,
            &descriptor,
            json!({"event_id": format!("bulk-{index}"), "text_body": format!("message {index}")}),
            None,
        )
        .await
        .unwrap();
        assert!(!outcome.deduplicated, "distinct messages must not dedup");
    }
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1000
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'pending'"
        )
        .await,
        1000
    );
    drop(queue1);

    // New queue instance on the same DB simulates a process restart.
    let queue2 = build_queue(&pool, &config, &descriptor, None);
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'pending'"
        )
        .await,
        1000,
        "all 1000 pending tasks must survive restart"
    );
    let mut processed = 0usize;
    while queue2.run_once().await.unwrap() {
        processed += 1;
        assert!(processed <= 1000, "queue processed more than 1000 tasks");
    }
    assert_eq!(processed, 1000);
    assert_eq!(mock.count(), 1000);
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        1000
    );
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await,
        1000
    );
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn duplicate_enqueue_dedups_active_and_cache_hit_skips_http() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"dedup-ok"}"#)).await;
    let root = temp_dir("dedup");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    let queue = build_queue(&pool, &config, &descriptor, None);
    let payload = json!({"event_id": "dup-1", "text_body": "same"});

    // Sequential duplicate.
    let a = enqueue(&queue, &descriptor, payload.clone(), None)
        .await
        .unwrap();
    let b = enqueue(&queue, &descriptor, payload.clone(), None)
        .await
        .unwrap();
    assert_eq!(a.task_id, b.task_id);
    assert!(!a.deduplicated);
    assert!(b.deduplicated);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 1);
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        1
    );

    // Concurrent duplicate attempts still create one row.
    let payload2 = json!({"event_id": "dup-2", "text_body": "concurrent"});
    let queue_ref = &queue;
    let payload2_ref = &payload2;
    let (c, d) = tokio::join!(
        enqueue(queue_ref, &descriptor, payload2_ref.clone(), None),
        enqueue(queue_ref, &descriptor, payload2_ref.clone(), None)
    );
    let c = c.unwrap();
    let d = d.unwrap();
    assert_eq!(c.task_id, d.task_id);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 2);

    // Execute both pending tasks (one request each), then repeat first call:
    // cache serves it via insert_mapped without another HTTP request.
    assert!(queue.run_once().await.unwrap());
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 2);
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    let cached = enqueue(&queue, &descriptor, payload.clone(), None)
        .await
        .unwrap();
    assert!(cached.cached);
    assert_eq!(
        mock.count(),
        2,
        "cache hit must not call the model endpoint"
    );
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        2,
        "cache hit reuses existing done task without creating a new row"
    );
}

#[tokio::test]
async fn invalid_json_retries_with_backoff_then_fails_and_logs_audit() {
    let _ = logs();
    let mock = spawn_mock(|_, _| MockReply::ok("definitely not json GARBAGE_QUEUE")).await;
    let root = temp_dir("retry");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 2));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "e-bad", "text_body": "bad"}),
        None,
    )
    .await
    .unwrap();
    let task_id = outcome.task_id;

    assert!(queue.run_once().await.unwrap());
    let after_first = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(after_first.status, "pending");
    assert_eq!(after_first.attempts, 1);
    assert!(
        after_first
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("invalid JSON")
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_cache").await, 0);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 0);

    assert!(queue.run_once().await.unwrap());
    let failed = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.attempts, 2);
    assert!(failed.finished_at.is_some());
    assert_eq!(mock.count(), 2);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_cache").await, 0);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 0);
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_hook_failures WHERE hook = 'message.created' AND plugin = 'ai_test' AND rolled_back = FALSE"
        )
        .await,
        1
    );
    let output = logs();
    assert!(
        output.contains(&task_id) && output.contains("AI task failed permanently"),
        "log must contain task id and permanent failure reason: {output}"
    );
    assert!(
        output.contains("invalid JSON"),
        "log must include error reason"
    );
}

#[tokio::test]
async fn backoff_is_exponential_and_capped() {
    let root = temp_dir("backoff");
    let mut config = app_config(&root, "http://127.0.0.1:1/v1", test_queue_config(1, 0, 5));
    config.ai.queue.backoff = AiBackoffConfig {
        base_s: 5,
        max_s: 300,
    };
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    let queue = build_queue(&pool, &config, &descriptor, None);
    assert_eq!(queue.backoff_delay(1), Duration::from_secs(5));
    assert_eq!(queue.backoff_delay(2), Duration::from_secs(10));
    assert_eq!(queue.backoff_delay(3), Duration::from_secs(20));
    assert_eq!(queue.backoff_delay(7), Duration::from_secs(300));
}

#[tokio::test]
async fn atomic_claim_gives_distinct_tasks_and_sqlite_defaults_to_one_worker() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"claim-ok"}"#)).await;
    let root = temp_dir("claim");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    assert_eq!(
        AppConfig::default()
            .ai
            .queue
            .effective_workers(DbDriver::Sqlite),
        1
    );
    assert_eq!(
        AppConfig::default()
            .ai
            .queue
            .effective_workers(DbDriver::Postgres),
        2
    );
    assert_eq!(
        AppConfig::default()
            .ai
            .queue
            .effective_workers(DbDriver::Mysql),
        2
    );
    assert_eq!(config.ai.queue.effective_workers(DbDriver::Sqlite), 1);

    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let first = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "c1", "text_body": "one"}),
        None,
    )
    .await
    .unwrap();
    let second = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "c2", "text_body": "two"}),
        None,
    )
    .await
    .unwrap();

    // Two concurrent claim attempts serialize on SQLite BEGIN IMMEDIATE and
    // never receive the same task.
    let (claim_a, claim_b) = tokio::join!(queue.claim_next_task(), queue.claim_next_task());
    let claim_a = claim_a.unwrap().expect("first claim");
    let claim_b = claim_b.unwrap().expect("second claim");
    assert_ne!(claim_a.task.task_id, claim_b.task.task_id);
    let mut ids = vec![claim_a.task.task_id, claim_b.task.task_id];
    ids.sort();
    let mut expected = vec![first.task_id, second.task_id];
    expected.sort();
    assert_eq!(ids, expected);
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'running'"
        )
        .await,
        2
    );

    // Third claim has nothing left.
    assert!(queue.claim_next_task().await.unwrap().is_none());
}

#[tokio::test]
async fn graceful_shutdown_returns_running_task_to_pending() {
    let mock =
        spawn_mock(|_, _| MockReply::ok(r#"{"summary":"slow"}"#).delayed(Duration::from_secs(5)))
            .await;
    let root = temp_dir("shutdown");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "slow-1", "text_body": "slow"}),
        None,
    )
    .await
    .unwrap();
    let handle = queue.start_workers_with(1);

    // Wait until a worker has claimed the task.
    let mut running = false;
    for _ in 0..200 {
        let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
        if task.status == "running" {
            running = true;
            assert!(task.claim_token.is_some());
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(running, "task should be claimed by the worker");
    tokio::time::timeout(Duration::from_secs(3), handle.shutdown())
        .await
        .expect("graceful shutdown must cancel in-flight task quickly");
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert!(task.claim_token.is_none());
    assert!(task.claimed_at.is_none());
    assert!(task.finished_at.is_none());
}

#[tokio::test]
async fn mapper_writes_row_from_context_and_emits_plugin_result_event() {
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"mapped","chat_id":"!evil","project_id":"evil"}"#)
    })
    .await;
    let root = temp_dir("mapper");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    struct Recorder(Arc<Mutex<Vec<HookEvent>>>);
    #[async_trait::async_trait]
    impl InternalHandler for Recorder {
        async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        }
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    let hooks = HookEngine::new(pool.clone(), se_memory_core::config::HooksConfig::default());
    hooks.register_internal(
        HookRegistration::new("observer", "plugin.ai_test.result", HookPhase::PostCommit),
        Recorder(events.clone()),
    );
    let queue = build_queue(&pool, &config, &descriptor, Some(hooks));
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "m1", "text_body": "hello"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM ai_test_items WHERE item_id = (SELECT task_id FROM core_ai_tasks LIMIT 1) AND chat_id = '!room:test' AND summary = 'mapped'"
        )
        .await,
        1
    );
    let recorded = events.lock().unwrap().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].name, "plugin.ai_test.result");
    assert_eq!(recorded[0].payload["task_id"], outcome.task_id);
    assert_eq!(recorded[0].payload["plugin"], "ai_test");
    assert_eq!(recorded[0].payload["chat_id"], "!room:test");
    assert_eq!(recorded[0].payload["preprocessor"], "summarize");
    assert_eq!(recorded[0].payload["result"]["summary"], "mapped");
    assert_eq!(recorded[0].payload["cached"], false);
}

#[tokio::test]
async fn batch_window_is_persistent_across_restart_and_flushes_once() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"batch-ok"}"#)).await;
    let root = temp_dir("batch");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let extra = Some(json!({
        "mode": "batch",
        "batch": {"max_messages": 2, "max_window_seconds": 3600}
    }));

    let queue1 = build_queue(&pool, &config, &descriptor, None);
    let first = enqueue(
        &queue1,
        &descriptor,
        json!({"event_id": "b1", "text_body": "first-batch-msg"}),
        extra.clone(),
    )
    .await
    .unwrap();
    let task = queue1.get_task(&first.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.mode.as_deref(), Some("batch"));
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 1);
    assert!(!queue1.run_once().await.unwrap(), "window is not due yet");
    drop(queue1);

    // Restart: the second message finds the persisted pending batch row.
    let queue2 = build_queue(&pool, &config, &descriptor, None);
    let second = enqueue(
        &queue2,
        &descriptor,
        json!({"event_id": "b2", "text_body": "second-batch-msg"}),
        extra.clone(),
    )
    .await
    .unwrap();
    assert_eq!(second.task_id, first.task_id);
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1,
        "batch window must not create a duplicate task after restart"
    );
    let task = queue2.get_task(&first.task_id).await.unwrap().unwrap();
    let payload: Value = serde_json::from_str(&task.payload).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(2));
    assert!(queue2.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let task = queue2.get_task(&first.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "done");
    let requests = mock.recorded();
    let prompt = requests[0].body["messages"][0]["content"].as_str().unwrap();
    assert!(
        prompt.contains("first-batch-msg") && prompt.contains("second-batch-msg"),
        "{prompt}"
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 1);
}

#[tokio::test]
async fn cron_schedule_anchor_is_persistent() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"cron-ok"}"#)).await;
    let root = temp_dir("cron");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let hook_yaml = r#"handlers:
  - preprocessor: summarize
    schema: schemas/summary.yaml
    mode: cron
    cron: {interval_s: 3600}
"#;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_yaml);
    create_table(&pool, PLUGIN_NAME).await;
    let queue1 = build_queue(&pool, &config, &descriptor, None);
    let created = queue1.tick_cron().await.unwrap();
    assert_eq!(created.len(), 1);
    assert!(queue1.tick_cron().await.unwrap().is_empty());
    drop(queue1);

    // Restart: the persisted last task anchors the interval.
    let queue2 = build_queue(&pool, &config, &descriptor, None);
    assert!(queue2.tick_cron().await.unwrap().is_empty());
    execute(
        &pool,
        "UPDATE core_ai_tasks SET created_at = '2000-01-01T00:00:00.000Z'",
    )
    .await;
    let created_after_interval = queue2.tick_cron().await.unwrap();
    assert_eq!(created_after_interval.len(), 1);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 2);
}

#[tokio::test]
async fn rate_limit_is_token_bucket_and_enqueue_never_blocks() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"rate-ok"}"#)).await;
    let root = temp_dir("rate");
    // 120 rpm = 2 tokens/sec; burst capacity 1 means the second task waits
    // about 500 ms while enqueue itself stays immediate.
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 120, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);

    let started = Instant::now();
    let first = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "r1", "text_body": "first"}),
        None,
    )
    .await
    .unwrap();
    let second = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "r2", "text_body": "second"}),
        None,
    )
    .await
    .unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(300),
        "enqueue must not wait for the rate limiter"
    );

    let run_started = Instant::now();
    assert!(queue.run_once().await.unwrap());
    let after_first = run_started.elapsed();
    assert!(
        after_first < Duration::from_millis(200),
        "first token is immediate"
    );
    assert!(queue.run_once().await.unwrap());
    let after_second = run_started.elapsed();
    assert!(
        after_second >= Duration::from_millis(350),
        "second task must wait for the next token, elapsed={after_second:?}"
    );
    assert_eq!(
        queue
            .get_task(&first.task_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );
    assert_eq!(
        queue
            .get_task(&second.task_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );
}

#[tokio::test]
async fn successful_retry_after_restart_and_cancel_releases_dedup() {
    let mock = spawn_mock(|_, index| {
        if index == 0 {
            MockReply::ok("broken json first attempt")
        } else {
            MockReply::ok(r#"{"summary":"retry-ok"}"#)
        }
    })
    .await;
    let root = temp_dir("retry-restart");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    let queue1 = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue1,
        &descriptor,
        json!({"event_id": "rr-1", "text_body": "retry"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue1.run_once().await.unwrap());
    let after_failure = queue1.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(after_failure.status, "pending");
    assert_eq!(after_failure.attempts, 1);
    drop(queue1);

    let queue2 = build_queue(&pool, &config, &descriptor, None);
    assert!(queue2.run_once().await.unwrap());
    let done = queue2.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(done.attempts, 1);
    assert_eq!(mock.count(), 2);

    let cancelled_task = enqueue(
        &queue2,
        &descriptor,
        json!({"event_id": "cancel-1", "text_body": "cancel"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue2.cancel_task(&cancelled_task.task_id).await.unwrap());
    let row = queue2
        .get_task(&cancelled_task.task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "cancelled");
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    // The same payload can be enqueued again after cancellation.
    let requeued = enqueue(
        &queue2,
        &descriptor,
        json!({"event_id": "cancel-1", "text_body": "cancel"}),
        None,
    )
    .await
    .unwrap();
    assert_ne!(requeued.task_id, cancelled_task.task_id);
    assert!(!requeued.deduplicated);
}

#[tokio::test]
async fn expired_claim_returns_to_pending() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"timeout-ok"}"#)).await;
    let root = temp_dir("claim-timeout");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "t1", "text_body": "timeout"}),
        None,
    )
    .await
    .unwrap();
    let claimed = queue.claim_next_task().await.unwrap().expect("claimed");
    assert_eq!(claimed.task.status, "running");
    execute(
        &pool,
        "UPDATE core_ai_tasks SET claimed_at = '2000-01-01T00:00:00.000Z'",
    )
    .await;
    assert!(queue.requeue_expired_claims().await.unwrap() >= 1);
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert!(task.claim_token.is_none());
    assert!(task.claimed_at.is_none());
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        queue
            .get_task(&outcome.task_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );
    assert_eq!(mock.count(), 1);
}

#[tokio::test]
async fn failed_task_writes_no_cache_mapper_row_or_result_event() {
    let mock = spawn_mock(|_, _| MockReply::ok("not-json-no-cache")).await;
    let root = temp_dir("no-cache");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 1));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;

    struct Counter(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl InternalHandler for Counter {
        async fn post_commit(&self, _event: &HookEvent) -> Result<(), HookError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let hooks = HookEngine::new(pool.clone(), se_memory_core::config::HooksConfig::default());
    hooks.register_internal(
        HookRegistration::new("observer", "plugin.ai_test.result", HookPhase::PostCommit),
        Counter(calls.clone()),
    );
    let queue = build_queue(&pool, &config, &descriptor, Some(hooks));
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "bad-cache", "text_body": "bad"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "failed");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_cache").await, 0);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn plugin_api_ai_enqueue_stores_trusted_context_and_returns_task_id() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"api-ok"}"#)).await;
    let root = temp_dir("plugin-api");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let loader = PluginLoader::new(pool.clone(), None).with_ai_queue(queue.clone());
    let api = loader.plugin_api(&descriptor).unwrap().with_context(
        TaskContext::new()
            .insert("chat_id", "!api-room:test")
            .insert("project_id", "api-project"),
    );
    let task_id = api
        .ai_enqueue(
            "summarize",
            &json!({"event_id": "api-1", "text_body": "hello"}),
            EnqueueOpts {
                schema: Some("summary".to_string()),
                ..EnqueueOpts::default()
            },
        )
        .await
        .unwrap();
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.chat_id.as_deref(), Some("!api-room:test"));
    assert_eq!(task.project_id.as_deref(), Some("api-project"));
    assert_eq!(task.plugin, PLUGIN_NAME);
    assert_eq!(task.preprocessor, "summarize");
    assert_eq!(
        task.payload,
        json!({"event_id": "api-1", "text_body": "hello"}).to_string()
    );
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
}

#[tokio::test]
async fn declarative_hook_handler_batches_events_and_evaluates_condition() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"hook-ok"}"#)).await;
    let root = temp_dir("hook");
    let mut config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    config.ai.queue.batch = AiBatchConfig {
        max_messages: 2,
        max_window_seconds: 3600,
    };
    let pool = database(&config).await;
    let hook_yaml = r#"handlers:
  - preprocessor: summarize
    schema: schemas/summary.yaml
    condition: "len(text_body) >= config.min_text_length"
    mode: batch
"#;
    let (plugin_dir, _) = create_plugin(&root, PLUGIN_NAME, hook_yaml);
    std::fs::write(
        plugin_dir.join("config.yaml"),
        "defaults:\n  min_text_length: 5\n  batch: {max_messages: 2, max_window_seconds: 3600}\n",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);

    // Short message fails the condition; no task is created.
    queue
        .handle_hook_event(
            PLUGIN_NAME,
            "preprocessors/hook/message.yaml",
            &HookEvent::new(
                "message.created",
                json!({"event_id": "short", "chat_id": "!room:test", "text_body": "hi"}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 0);

    for (event_id, text) in [("h1", "long message one"), ("h2", "long message two")] {
        let outcomes = queue
            .handle_hook_event(
                PLUGIN_NAME,
                "preprocessors/hook/message.yaml",
                &HookEvent::new(
                    "message.created",
                    json!({"event_id": event_id, "chat_id": "!room:test", "project_ids": ["p1"], "text_body": text}),
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcomes.len(), 1);
    }
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 1);
    let task_id = scalar_string(&pool, "SELECT task_id FROM core_ai_tasks LIMIT 1").await;
    let row = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(row.project_id.as_deref(), Some("p1"));
    assert_eq!(row.mode.as_deref(), Some("batch"));
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 1);
}

async fn wait_for_status(
    queue: &AiQueue,
    task_id: &str,
    expected: &str,
    max_wait: Duration,
) -> se_memory_core::ai_queue::TaskRow {
    let started = Instant::now();
    loop {
        let task = queue.get_task(task_id).await.unwrap().unwrap();
        if task.status == expected {
            return task;
        }
        assert!(
            started.elapsed() < max_wait,
            "task {task_id} did not reach {expected} within {max_wait:?}; last={}",
            task.status
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn heartbeat_keeps_live_claim_while_http_call_is_slow() {
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"heartbeat-ok"}"#).delayed(Duration::from_millis(1500))
    })
    .await;
    let root = temp_dir("heartbeat");
    let mut queue_config = test_queue_config(2, 0, 3);
    queue_config.sqlite_workers = 2;
    // Deliberately shorter than the HTTP call: without heartbeat the second
    // worker would requeue the still-running task after one second.
    queue_config.claim_timeout_s = 1;
    let config = app_config(&root, &mock.base_url, queue_config);
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "hb-1", "text_body": "slow-http"}),
        None,
    )
    .await
    .unwrap();
    let handle = queue.start_workers_with(2);
    let task = wait_for_status(&queue, &outcome.task_id, "done", Duration::from_secs(5)).await;
    assert_eq!(task.attempts, 0);
    assert_eq!(
        mock.count(),
        1,
        "live claim must not be requeued/duplicated"
    );
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn claim_lost_or_cancel_during_execution_discards_result_and_cache() {
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"cancelled-result"}"#).delayed(Duration::from_millis(600))
    })
    .await;
    let root = temp_dir("claim-lost");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let calls = Arc::new(AtomicUsize::new(0));
    struct Counter(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl InternalHandler for Counter {
        async fn post_commit(&self, _event: &HookEvent) -> Result<(), HookError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let hooks = HookEngine::new(pool.clone(), se_memory_core::config::HooksConfig::default());
    hooks.register_internal(
        HookRegistration::new("observer", "plugin.ai_test.result", HookPhase::PostCommit),
        Counter(calls.clone()),
    );
    let queue = build_queue(&pool, &config, &descriptor, Some(hooks));
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "cancel-run", "text_body": "running"}),
        None,
    )
    .await
    .unwrap();
    let handle = queue.start_workers_with(1);
    wait_for_status(&queue, &outcome.task_id, "running", Duration::from_secs(2)).await;
    // Wait until the mock has actually received the in-flight request.
    for _ in 0..100 {
        if mock.count() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(mock.count(), 1);
    assert!(queue.cancel_task(&outcome.task_id).await.unwrap());
    tokio::time::sleep(Duration::from_millis(900)).await;
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "cancelled");
    assert_eq!(task.attempts, 0);
    assert!(task.finished_at.is_some());
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 0);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_cache").await, 0);
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM core_ai_active_dedup").await,
        0
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock.count(), 1);
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn retry_waits_for_real_backoff_next_attempt_at() {
    let mock = spawn_mock(|_, _| MockReply::ok("not json")).await;
    let root = temp_dir("backoff-real");
    let mut queue_config = test_queue_config(1, 0, 2);
    queue_config.backoff = AiBackoffConfig {
        base_s: 5,
        max_s: 300,
    };
    let config = app_config(&root, &mock.base_url, queue_config);
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "backoff-1", "text_body": "bad"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.attempts, 1);
    let next = DateTime::parse_from_rfc3339(task.next_attempt_at.as_deref().unwrap())
        .unwrap()
        .with_timezone(&Utc);
    let delay = next.signed_duration_since(Utc::now());
    assert!(
        delay.num_seconds() >= 3 && delay.num_seconds() <= 7,
        "expected ~5s backoff, got {delay}"
    );
    // Not due yet: the next iteration must not call the mock again.
    assert!(!queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    // Once the backoff timestamp has passed, the next attempt runs.
    execute(
        &pool,
        "UPDATE core_ai_tasks SET next_attempt_at = '2000-01-01T00:00:00.000Z'",
    )
    .await;
    assert!(queue.run_once().await.unwrap());
    let failed = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.attempts, 2);
    assert_eq!(mock.count(), 2);
}

#[tokio::test]
async fn non_retryable_http_400_fails_immediately_without_retries() {
    let mock = spawn_mock(|_, _| MockReply::status(400)).await;
    let root = temp_dir("http400");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (plugin_dir, _) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    std::fs::write(
        plugin_dir.join("config.yaml"),
        "defaults: {json_mode: json_object}\n",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "http-400", "text_body": "bad"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "failed");
    assert_eq!(task.attempts, 1);
    assert!(
        task.error
            .as_deref()
            .unwrap_or_default()
            .contains("HTTP 400")
    );
    assert_eq!(mock.count(), 1);
    assert!(!queue.run_once().await.unwrap());
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_cache").await, 0);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM ai_test_items").await, 0);
}

#[tokio::test]
async fn opts_model_override_is_stored_and_hashed_with_prompt_payload_model() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"model-ok"}"#)).await;
    let root = temp_dir("model");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let payload = json!({"event_id": "model-1", "text_body": "hello"});
    let opts = EnqueueOpts {
        model: Some("override-model".to_string()),
        hook: Some("message.created".to_string()),
        schema: Some("summary".to_string()),
        ..EnqueueOpts::default()
    };
    let outcome = queue
        .enqueue_for_plugin(
            &descriptor,
            "summarize",
            payload.clone(),
            opts,
            Some("!room:test".to_string()),
            Some("project_test".to_string()),
        )
        .await
        .unwrap();
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.model.as_deref(), Some("override-model"));
    let prompt = render_prompt(
        "Summarize chat={{chat}} project={{project}} message={{message_json}} batch={{batch}} config={{config}}",
        &PromptContext::new()
            .with_message_json(payload.clone())
            .with_chat(json!("!room:test"))
            .with_project(json!("project_test"))
            .with_batch(Value::Null)
            .with_config(json!({})),
    );
    let expected = hex::encode(Sha256::digest(
        format!("{}{}{}", prompt, payload, "override-model").as_bytes(),
    ));
    assert_eq!(task.prompt_hash, expected);
    assert!(queue.run_once().await.unwrap());
    let recorded = mock.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].body["model"], "override-model");
}

#[tokio::test]
async fn batch_window_flushes_when_time_limit_expires() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"time-batch"}"#)).await;
    let root = temp_dir("batch-time");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let extra = Some(json!({
        "mode": "batch",
        "batch": {"max_messages": 10, "max_window_seconds": 0}
    }));
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "t-batch", "text_body": "time-only-flush"}),
        extra,
    )
    .await
    .unwrap();
    let task = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(task.mode.as_deref(), Some("batch"));
    assert!(task.next_attempt_at.as_deref().unwrap() <= task.created_at.as_str());
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let done = queue.get_task(&outcome.task_id).await.unwrap().unwrap();
    assert_eq!(done.status, "done");
}

#[tokio::test]
async fn concurrent_batch_enqueue_keeps_one_open_window() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"batch-concurrent"}"#)).await;
    let root = temp_dir("batch-concurrent");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let extra = Some(json!({
        "mode": "batch",
        "batch": {"max_messages": 10, "max_window_seconds": 3600}
    }));
    let p1 = json!({"event_id": "bc-1", "text_body": "one"});
    let p2 = json!({"event_id": "bc-2", "text_body": "two"});
    let (a, b) = tokio::join!(
        enqueue(&queue, &descriptor, p1, extra.clone()),
        enqueue(&queue, &descriptor, p2, extra.clone())
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.task_id, b.task_id);
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE active_batch_key IS NOT NULL"
        )
        .await,
        1
    );
    let task = queue.get_task(&a.task_id).await.unwrap().unwrap();
    let payload: Value = serde_json::from_str(&task.payload).unwrap();
    let ids: Vec<_> = payload
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item.get("event_id").and_then(Value::as_str))
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&"bc-1") && ids.contains(&"bc-2"), "{ids:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 1);
}

#[tokio::test]
async fn concurrent_cron_tick_creates_one_task_per_window() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"cron-concurrent"}"#)).await;
    let root = temp_dir("cron-concurrent");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let hook_yaml = r#"handlers:
  - preprocessor: summarize
    schema: schemas/summary.yaml
    mode: cron
    cron: {interval_s: 3600}
"#;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_yaml);
    create_table(&pool, PLUGIN_NAME).await;
    let queue1 = build_queue(&pool, &config, &descriptor, None);
    let queue2 = build_queue(&pool, &config, &descriptor, None);
    let (a, b) = tokio::join!(queue1.tick_cron(), queue2.tick_cron());
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(
        a.len() + b.len(),
        1,
        "only one worker reserves the cron window"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE mode = 'cron'"
        )
        .await,
        1
    );
    assert!(
        queue1.tick_cron().await.unwrap().is_empty()
            && queue2.tick_cron().await.unwrap().is_empty()
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 1);
}

#[tokio::test]
async fn shutdown_cancels_rate_limit_wait_and_requeues_task() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"rate-shutdown"}"#)).await;
    let root = temp_dir("rate-shutdown");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 1, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let first = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "rs-1", "text_body": "first"}),
        None,
    )
    .await
    .unwrap();
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        queue
            .get_task(&first.task_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );
    let second = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "rs-2", "text_body": "second"}),
        None,
    )
    .await
    .unwrap();
    let handle = queue.start_workers_with(1);
    wait_for_status(&queue, &second.task_id, "running", Duration::from_secs(2)).await;
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
        .await
        .expect("shutdown during rate-limit wait");
    let task = queue.get_task(&second.task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert!(task.claim_token.is_none());
    assert_eq!(
        mock.count(),
        1,
        "second task must not have called the model"
    );
}

#[tokio::test]
async fn dropping_worker_handle_stops_workers_and_requeues_running_task() {
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"drop-ok"}"#).delayed(Duration::from_millis(500))
    })
    .await;
    let root = temp_dir("drop-handle");
    let config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    let pool = database(&config).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let outcome = enqueue(
        &queue,
        &descriptor,
        json!({"event_id": "drop-1", "text_body": "running"}),
        None,
    )
    .await
    .unwrap();
    let handle = queue.start_workers_with(1);
    wait_for_status(&queue, &outcome.task_id, "running", Duration::from_secs(2)).await;
    drop(handle);
    let task = wait_for_status(&queue, &outcome.task_id, "pending", Duration::from_secs(2)).await;
    assert!(task.claim_token.is_none());
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        queue
            .get_task(&outcome.task_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending",
        "workers must exit after handle drop instead of busy looping"
    );
}

#[tokio::test]
async fn ai_disabled_or_missing_key_rejects_enqueue_without_pending_rows() {
    let root = temp_dir("disabled");
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"never"}"#)).await;
    let (_dir, descriptor) = create_plugin(&root, PLUGIN_NAME, hook_ok());
    let payload = json!({"event_id": "off-1", "text_body": "off"});

    // ai.enabled=false: client is disabled too, queue refuses new tasks/hooks.
    let mut config = app_config(&root, &mock.base_url, test_queue_config(1, 0, 3));
    config.ai.enabled = false;
    let pool = database(&config).await;
    create_table(&pool, PLUGIN_NAME).await;
    let queue = build_queue(&pool, &config, &descriptor, None);
    let error = enqueue(&queue, &descriptor, payload.clone(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(error, AiQueueError::Ai(AiError::Disabled(_))),
        "{error:?}"
    );
    assert!(matches!(
        queue
            .handle_hook_event(
                PLUGIN_NAME,
                "preprocessors/hook/message.yaml",
                &HookEvent::new("message.created", payload.clone()),
            )
            .await,
        Err(AiQueueError::Ai(AiError::Disabled(_)))
    ));
    assert!(queue.tick_cron().await.unwrap().is_empty());
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 0);

    // ai.enabled=true but the API key env var is missing: client is disabled
    // and the queue also rejects enqueue instead of accumulating pending rows.
    let root2 = temp_dir("missing-key");
    let (_dir2, descriptor2) = create_plugin(&root2, PLUGIN_NAME, hook_ok());
    let mut config2 = app_config(&root2, &mock.base_url, test_queue_config(1, 0, 3));
    config2.ai.api_key_env = Some("SE_MEMORY_TEST_QUEUE_MISSING_KEY".to_string());
    let pool2 = database(&config2).await;
    create_table(&pool2, PLUGIN_NAME).await;
    let queue2 = build_queue(&pool2, &config2, &descriptor2, None);
    let error = enqueue(&queue2, &descriptor2, payload, None)
        .await
        .unwrap_err();
    assert!(
        matches!(error, AiQueueError::Ai(AiError::Disabled(_))),
        "{error:?}"
    );
    assert_eq!(
        scalar(&pool2, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0
    );
}

async fn external_queue_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip ai_queue integration for {driver:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip ai_queue integration for {driver:?}: {env_name} is empty");
        return;
    }
    let root = temp_dir("external");
    let id = se_memory_core::new_ulid().to_lowercase();
    let plugin_name = format!("q{}", &id[..16]);
    let (_dir, descriptor) = create_plugin(&root, &plugin_name, hook_ok());
    let mut config = AppConfig::default();
    config.db.driver = match driver {
        DbDriver::Sqlite => unreachable!(),
        DbDriver::Postgres => "postgres".into(),
        DbDriver::Mysql => "mysql".into(),
    };
    let section = DbUrlConfig {
        url_env: env_name.to_string(),
        pool: 2,
    };
    match driver {
        DbDriver::Postgres => config.db.postgres = Some(section),
        DbDriver::Mysql => config.db.mysql = Some(section),
        DbDriver::Sqlite => unreachable!(),
    }
    config.ai.base_url = "http://127.0.0.1:1/v1".to_string();
    config.ai.api_key_env = Some("SE_MEMORY_TEST_QUEUE_SMOKE_KEY".to_string());
    config.ai.request_timeout_s = 5;
    config.ai.queue = test_queue_config(1, 0, 3);
    config.plugins_dir = root.join("plugins").display().to_string();
    let url_for_lookup = url.clone();
    let pool = db::init_with_env(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        &|name| (name == env_name).then(|| url_for_lookup.clone()),
    )
    .await
    .unwrap_or_else(|error| panic!("{driver:?} connect/migrate failed: {error}"));
    let client = AiClient::from_config(&config.ai, &|name| {
        (name == "SE_MEMORY_TEST_QUEUE_SMOKE_KEY").then(|| "smoke-key".to_string())
    })
    .unwrap();
    let queue = Arc::new(AiQueue::from_config(
        pool.clone(),
        &config,
        Some(client),
        None,
    ));
    queue.register_plugin(&descriptor);

    let payload = json!({
        "event_id": "ext-1",
        "text_body": "hello",
        "origin_server_ts": 1_700_000_000_000i64
    });
    let opts = EnqueueOpts {
        priority: Some(-1000),
        hook: Some("message.created".to_string()),
        schema: Some("summary".to_string()),
        ..EnqueueOpts::default()
    };
    let (a, b) = tokio::join!(
        queue.enqueue_for_plugin(
            &descriptor,
            "summarize",
            payload.clone(),
            opts.clone(),
            Some("!ext:test".to_string()),
            Some("p-ext".to_string()),
        ),
        queue.enqueue_for_plugin(
            &descriptor,
            "summarize",
            payload,
            opts,
            Some("!ext:test".to_string()),
            Some("p-ext".to_string()),
        )
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.task_id, b.task_id, "concurrent dedup on {driver:?}");

    let task = queue.get_task(&a.task_id).await.unwrap().unwrap();
    assert_eq!(task.priority, -1000);
    assert_eq!(task.attempts, 0);
    assert_eq!(task.window_start, Some(1_700_000_000));
    assert_eq!(task.status, "pending");

    let claimed = queue
        .claim_next_task()
        .await
        .unwrap()
        .expect("claim task on external backend");
    assert_eq!(claimed.task.task_id, a.task_id);
    assert_eq!(claimed.task.priority, -1000);
    assert_eq!(claimed.task.window_start, Some(1_700_000_000));
    assert_eq!(claimed.task.status, "running");
    assert!(queue.cancel_task(&a.task_id).await.unwrap());

    let cron_hook = r#"handlers:
  - preprocessor: summarize
    schema: schemas/summary.yaml
    mode: cron
    cron: {interval_s: 3600}
"#;
    let cron_name = format!("c{}", &se_memory_core::new_ulid().to_lowercase()[..16]);
    let (_cron_dir, cron_descriptor) = create_plugin(&root, &cron_name, cron_hook);
    let queue = Arc::new(AiQueue::from_config(
        pool.clone(),
        &config,
        Some(
            AiClient::from_config(&config.ai, &|name| {
                (name == "SE_MEMORY_TEST_QUEUE_SMOKE_KEY").then(|| "smoke-key".to_string())
            })
            .unwrap(),
        ),
        None,
    ));
    queue.register_plugin(&cron_descriptor);
    let (c1, c2) = tokio::join!(queue.tick_cron(), queue.tick_cron());
    let c1 = c1.unwrap();
    let c2 = c2.unwrap();
    assert_eq!(
        c1.len() + c2.len(),
        1,
        "concurrent cron tick on {driver:?} must create one task"
    );
    assert_eq!(
        pool.fetch(&format!(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE plugin = '{cron_name}'"
        ))
        .await
        .unwrap(),
        1
    );

    for name in [&plugin_name, &cron_name] {
        pool.execute(&format!(
            "DELETE FROM core_ai_active_dedup WHERE task_id IN (SELECT task_id FROM core_ai_tasks WHERE plugin = '{name}')"
        ))
        .await
        .unwrap();
        pool.execute(&format!(
            "DELETE FROM core_ai_tasks WHERE plugin = '{name}'"
        ))
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn postgres_queue_smoke_env_gated() {
    external_queue_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_queue_smoke_env_gated() {
    external_queue_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
