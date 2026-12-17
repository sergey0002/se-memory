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
use se_memory_core::ai::AiClient;
use se_memory_core::ai_queue::{AiQueue, AiQueueError, EnqueueOutcome};
use se_memory_core::config::{AiBackoffConfig, AiBatchConfig, AiQueueConfig, AppConfig, DbDriver};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::HookError;
use se_memory_core::plugin_api::{EnqueueOpts, TaskContext};
use se_memory_core::plugins::{PluginDescriptor, PluginLoader, load_manifest};
use serde_json::{Value, json};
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
