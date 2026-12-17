#![cfg(feature = "ai")]

//! End-to-end acceptance tests for the declarative `ai_summarizer` plugin
//! (task 14, M3). The plugin is installed from the real `plugins/ai_summarizer`
//! directory; messages flow through `Ingestor` + `HookEngine` into the
//! persistent AI queue, and the OpenAI-compatible endpoint is a local axum
//! mock (no real model or network access).

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use se_memory_core::ai::AiClient;
use se_memory_core::ai_queue::{AiQueue, register_declarative_hooks};
use se_memory_core::config::{
    AiBackoffConfig, AiBatchConfig, AiQueueConfig, AppConfig, HooksConfig,
};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::HookEngine;
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::new_ulid;
use se_memory_core::plugins::{PluginKind, PluginLoader, config_get, load_manifest};
use serde_json::{Value, json};
use tracing_subscriber::fmt::MakeWriter;

const PLUGIN_NAME: &str = "ai_summarizer";
const SOURCE_ID: &str = "summarizer-source";
const PROJECT_ID: &str = "project_alpha";
const KEY_ENV: &str = "SE_MEMORY_TEST_SUMMARIZER_AI_KEY";
const SECRET_KEY: &str = "sk-summarizer-test-secret-key";
const BASE_TS_MS: i64 = 1_765_843_240_000;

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
}

impl MockReply {
    fn ok(content: impl Into<String>) -> Self {
        Self {
            status: 200,
            content: content.into(),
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
        .status(reply.status)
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

fn repo_plugins_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("plugins")
}

fn repo_plugin_dir() -> PathBuf {
    repo_plugins_dir().join(PLUGIN_NAME)
}

fn temp_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "se-memory-ai-summarizer-{label}-{}-{n}-{}",
        std::process::id(),
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

struct TestEnv {
    dir: PathBuf,
    config: AppConfig,
    pool: DbPool,
}

impl TestEnv {
    async fn create(label: &str, base_url: &str, max_attempts: u32, backoff_s: u64) -> Self {
        let _ = logs();
        let dir = temp_dir(label);
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.db.sqlite.path = dir.join("test.sqlite").display().to_string();
        config.ai.base_url = base_url.to_string();
        config.ai.api_key_env = Some(KEY_ENV.to_string());
        config.ai.model = "summarizer-model".to_string();
        config.ai.request_timeout_s = 5;
        config.ai.queue = AiQueueConfig {
            workers: 1,
            sqlite_workers: 1,
            rate_limit_rpm: 0,
            max_attempts,
            backoff: AiBackoffConfig {
                base_s: backoff_s,
                max_s: backoff_s.max(1),
            },
            claim_timeout_s: 60,
            poll_interval_ms: 10,
            batch: AiBatchConfig {
                max_messages: 50,
                max_window_seconds: 30,
            },
        };
        config.ai.cache.enabled = false;
        config.hooks = HooksConfig {
            pre_commit_timeout_ms: 5_000,
            default_on_error: "rollback".to_string(),
        };
        config.plugins_dir = repo_plugins_dir().display().to_string();
        let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let pool = db::init(&config, &migrations)
            .await
            .expect("init SQLite test DB");
        let DbPool::Sqlite(sqlite) = &pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query("INSERT INTO sources (source_id, source_type, external_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)")
            .bind(SOURCE_ID)
            .bind("test")
            .bind(format!("ext-{}", new_ulid()))
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert fixture source");
        sqlx::query(
            "INSERT INTO projects (project_id, name, created_at, updated_at) VALUES (?, ?, ?, ?)",
        )
        .bind(PROJECT_ID)
        .bind("Project Alpha")
        .bind("2026-12-17T00:00:00Z")
        .bind("2026-12-17T00:00:00Z")
        .execute(sqlite)
        .await
        .expect("insert fixture project");
        Self { dir, config, pool }
    }

    async fn add_source(&self, source_id: &str) {
        let DbPool::Sqlite(sqlite) = &self.pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query("INSERT INTO sources (source_id, source_type, external_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)")
            .bind(source_id)
            .bind("test")
            .bind(format!("ext-{}", new_ulid()))
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert source");
    }

    async fn add_chat(
        &self,
        chat_id: &str,
        source_id: &str,
        chat_type: &str,
        project: Option<&str>,
    ) {
        let DbPool::Sqlite(sqlite) = &self.pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query("INSERT INTO chats (chat_id, source_id, external_id, chat_type, is_archived, created_at, updated_at) VALUES (?, ?, ?, ?, FALSE, ?, ?)")
            .bind(chat_id)
            .bind(source_id)
            .bind(format!("ext-{}", new_ulid()))
            .bind(chat_type)
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert chat");
        if let Some(project_id) = project {
            sqlx::query("INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES (?, ?, 'primary', ?)")
                .bind(project_id)
                .bind(chat_id)
                .bind("2026-12-17T00:00:00Z")
                .execute(sqlite)
                .await
                .expect("link project chat");
        }
    }

    async fn install_and_wire(&self, hooks: &HookEngine) -> (PluginLoader, Arc<AiQueue>) {
        let descriptor = load_manifest(&repo_plugin_dir()).expect("load ai_summarizer manifest");
        assert_eq!(descriptor.manifest.kind, PluginKind::Declarative);
        let loader = PluginLoader::new(self.pool.clone(), Some(hooks.clone()));
        let info = loader
            .install(&descriptor, &self.config)
            .await
            .expect("install ai_summarizer");
        assert_eq!(info.name, PLUGIN_NAME);
        assert_eq!(info.schema_version, 1);
        assert!(info.enabled);
        assert_eq!(loader.list().await.unwrap().len(), 1);
        let queue = self.build_queue(hooks);
        register_declarative_hooks(hooks, queue.clone(), Path::new(&self.config.plugins_dir));
        (loader, queue)
    }

    fn build_queue(&self, hooks: &HookEngine) -> Arc<AiQueue> {
        let client = AiClient::from_config(&self.config.ai, &|name| {
            (name == KEY_ENV).then(|| SECRET_KEY.to_string())
        })
        .expect("build mock AI client");
        Arc::new(AiQueue::from_config(
            self.pool.clone(),
            &self.config,
            Some(client),
            Some(hooks.clone()),
        ))
    }

    async fn close(self) {
        self.pool.close().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn normalized(event_id: &str, room_id: &str, body: &str, ts_ms: i64) -> NormalizedEvent {
    NormalizedEvent::from_matrix(
        SOURCE_ID,
        "live",
        json!({
            "event_id": event_id,
            "room_id": room_id,
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "origin_server_ts": ts_ms,
            "content": {"msgtype": "m.text", "body": body}
        }),
        None,
    )
    .expect("normalize test event")
}

fn long_message(index: usize) -> String {
    format!("message {index} contains enough text for the summarizer to process")
}

fn long_events(room_id: &str, count: usize, offset: usize) -> Vec<NormalizedEvent> {
    (0..count)
        .map(|i| {
            let index = offset + i;
            normalized(
                &format!("$sum-{room_id}-{index}"),
                room_id,
                &long_message(index),
                BASE_TS_MS + (index as i64) * 1_000,
            )
        })
        .collect()
}

async fn sqlite_scalar(pool: &DbPool, sql: &str) -> i64 {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(sqlite)
        .await
        .unwrap()
}

async fn sqlite_string(pool: &DbPool, sql: &str) -> String {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query_scalar::<_, String>(sql)
        .fetch_one(sqlite)
        .await
        .unwrap()
}

async fn sqlite_execute(pool: &DbPool, sql: &str) {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query(sql).execute(sqlite).await.unwrap();
}

#[tokio::test]
async fn batch_flow_ingest_to_queue_to_summary_row_ignores_model_ids() {
    let mock = spawn_mock(|_, _| {
        // Model echoes substituted identifiers; mapper must use context.
        MockReply::ok(
            r#"{"summary":"The team discussed release readiness and fixed CI failures.","message_count":50,"topics":["release","ci"],"chat_id":"!evil:other.org","project_id":"project_evil"}"#,
        )
    })
    .await;
    let env = TestEnv::create("batch", &mock.base_url, 3, 0).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;

    // Plugin install created exactly its own tables and metadata.
    assert_eq!(
        sqlite_scalar(
            &env.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('ai_summarizer_summaries', 'ai_summarizer_chat_state')"
        )
        .await,
        2
    );
    assert_eq!(
        sqlite_scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_plugins WHERE name = 'ai_summarizer' AND enabled = TRUE"
        )
        .await,
        1
    );

    let short_chat = "!short-chat:test";
    env.add_chat(short_chat, SOURCE_ID, "group", None).await;
    let group_chat = "!group:test";
    env.add_chat(group_chat, SOURCE_ID, "group", Some(PROJECT_ID))
        .await;

    // Short messages below min_text_length=20 never create AI tasks.
    let short: Vec<NormalizedEvent> = (0..60)
        .map(|i| {
            normalized(
                &format!("$short-{i}"),
                short_chat,
                "hello",
                BASE_TS_MS + (i as i64) * 1_000,
            )
        })
        .collect();
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &short)
        .await
        .expect("ingest short messages");
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0
    );
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM ai_summarizer_summaries").await,
        0
    );

    // 50 long messages in a group reach the configured batch size and flush.
    let events = long_events(group_chat, 50, 0);
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &events)
        .await
        .expect("ingest long batch");
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1
    );
    let task_id = sqlite_string(&env.pool, "SELECT task_id FROM core_ai_tasks").await;
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.plugin, PLUGIN_NAME);
    assert_eq!(task.preprocessor, "summarize");
    assert_eq!(task.hook.as_deref(), Some("message.created"));
    assert_eq!(task.chat_id.as_deref(), Some(group_chat));
    assert_eq!(task.project_id.as_deref(), Some(PROJECT_ID));
    assert_eq!(task.mode.as_deref(), Some("batch"));
    assert_eq!(task.result_schema.as_deref(), Some("summaries"));
    assert_eq!(task.status, "pending");
    let payload: Value = serde_json::from_str(&task.payload).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(50));

    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "done");
    assert_eq!(task.attempts, 0);

    let DbPool::Sqlite(sqlite) = &env.pool else {
        unreachable!("tests use SQLite")
    };
    let row: (String, String, Option<String>, String, i64, String, String, String) =
        sqlx::query_as(
            "SELECT chat_id, summary, project_id, topics, message_count, created_at, model, CAST(window_start AS TEXT) FROM ai_summarizer_summaries",
        )
        .fetch_one(sqlite)
        .await
        .expect("summary row written through mapper");
    assert_eq!(row.0, group_chat, "chat_id must come from task context");
    assert_eq!(
        row.1,
        "The team discussed release readiness and fixed CI failures."
    );
    assert_eq!(
        row.2.as_deref(),
        Some(PROJECT_ID),
        "project_id must come from task context, not model response"
    );
    assert_eq!(row.3, r#"["release","ci"]"#);
    assert_eq!(row.4, 50);
    assert!(!row.5.is_empty());
    assert_eq!(row.6, "summarizer-model");
    assert_eq!(row.7, (BASE_TS_MS / 1000).to_string());

    let requests = mock.recorded();
    let prompt = requests[0].body["messages"][0]["content"]
        .as_str()
        .expect("rendered prompt");
    assert!(
        prompt.contains("message 49"),
        "missing batch content: {prompt}"
    );
    assert!(
        prompt.contains("Required JSON schema"),
        "missing JSON schema instruction: {prompt}"
    );
    // All enqueue/worker log lines are grep-compatible with plugin=ai_summarizer.
    let output = logs();
    assert!(
        output
            .lines()
            .any(|line| line.contains("plugin=ai_summarizer") && line.contains("AI task enqueued")),
        "missing plugin=ai_summarizer enqueue log:\n{output}"
    );
    assert!(
        output
            .lines()
            .any(|line| { line.contains("plugin=ai_summarizer") && line.contains(&task_id) }),
        "missing plugin=ai_summarizer task_id log:\n{output}"
    );
    env.close().await;
}

#[tokio::test]
async fn hook_conditions_and_config_overrides_control_enqueue() {
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"unused"}"#)).await;
    let env = TestEnv::create("overrides", &mock.base_url, 3, 0).await;

    // Direct config merge checks (defaults -> source -> chat * -> chat -> project).
    let descriptor = load_manifest(&repo_plugin_dir()).unwrap();
    let defaults = config_get(&descriptor, None, None, None).unwrap();
    assert_eq!(defaults["mode"], "batch");
    assert_eq!(defaults["min_text_length"], 20);
    assert_eq!(defaults["batch"]["max_messages"], 50);
    let devchat = config_get(
        &descriptor,
        Some("telegram_main"),
        Some("!devchat:local"),
        None,
    )
    .unwrap();
    assert_eq!(devchat["enabled"], true);
    assert_eq!(devchat["min_text_length"], 5);
    assert_eq!(devchat["batch"]["max_messages"], 30);
    let wildcard = config_get(
        &descriptor,
        Some("telegram_main"),
        Some("!other:local"),
        None,
    )
    .unwrap();
    assert_eq!(wildcard["enabled"], false);
    let project = config_get(
        &descriptor,
        Some(SOURCE_ID),
        Some("!proj:test"),
        Some(PROJECT_ID),
    )
    .unwrap();
    assert_eq!(project["enabled"], true);
    assert_eq!(project["min_text_length"], 5);
    assert_eq!(project["priority"], 10);

    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    let ingest_events = |events: Vec<NormalizedEvent>, hooks: HookEngine, pool: DbPool| async move {
        Ingestor::with_hooks(&pool, hooks)
            .ingest(SOURCE_ID, "live", &events)
            .await
            .expect("ingest");
    };

    // room chats are ignored even with long text; channel/group pass.
    let room_chat = "!room:test";
    env.add_chat(room_chat, SOURCE_ID, "room", None).await;
    ingest_events(
        long_events(room_chat, 1, 0),
        hooks.clone(),
        env.pool.clone(),
    )
    .await;
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0
    );

    let channel_chat = "!channel:test";
    env.add_chat(channel_chat, SOURCE_ID, "channel", None).await;
    ingest_events(
        long_events(channel_chat, 1, 0),
        hooks.clone(),
        env.pool.clone(),
    )
    .await;
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1
    );

    // Per-source/chat override: telegram_main + !devchat:local has
    // min_text_length=5 and batch.max_messages=30.
    env.add_source("telegram_main").await;
    let disabled_chat = "!other:local";
    env.add_chat(disabled_chat, "telegram_main", "group", None)
        .await;
    let short_events: Vec<NormalizedEvent> = (0..35)
        .map(|i| {
            normalized(
                &format!("$disabled-{i}"),
                disabled_chat,
                &long_message(i),
                BASE_TS_MS + (i as i64) * 1_000,
            )
        })
        .collect();
    ingest_events(short_events, hooks.clone(), env.pool.clone()).await;
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1,
        "wildcard enabled:false must suppress enqueue for other chats"
    );

    let dev_chat = "!devchat:local";
    env.add_chat(dev_chat, "telegram_main", "group", None).await;
    let override_events: Vec<NormalizedEvent> = (0..30)
        .map(|i| {
            normalized(
                &format!("$devchat-{i}"),
                dev_chat,
                &format!("short-ish {i}"), // length 11..12: >=5 but < default 20
                BASE_TS_MS + (i as i64) * 1_000,
            )
        })
        .collect();
    ingest_events(override_events, hooks.clone(), env.pool.clone()).await;
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        2
    );
    let dev_task_id = sqlite_string(
        &env.pool,
        "SELECT task_id FROM core_ai_tasks WHERE chat_id = '!devchat:local'",
    )
    .await;
    let dev_task = queue.get_task(&dev_task_id).await.unwrap().unwrap();
    assert_eq!(dev_task.status, "pending");
    let payload: Value = serde_json::from_str(&dev_task.payload).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(30));

    // Per-project override: project_alpha min_text_length=5 and priority=10.
    let project_chat = "!proj:test";
    env.add_chat(project_chat, SOURCE_ID, "group", Some(PROJECT_ID))
        .await;
    let project_event = vec![normalized(
        "$proj-1",
        project_chat,
        "hello proj", // length 10 < default 20, allowed by override
        BASE_TS_MS,
    )];
    ingest_events(project_event, hooks.clone(), env.pool.clone()).await;
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        3
    );
    let proj_task_id = sqlite_string(
        &env.pool,
        "SELECT task_id FROM core_ai_tasks WHERE chat_id = '!proj:test'",
    )
    .await;
    let proj_task = queue.get_task(&proj_task_id).await.unwrap().unwrap();
    assert_eq!(proj_task.project_id.as_deref(), Some(PROJECT_ID));
    assert_eq!(proj_task.priority, 10);
    env.close().await;
}

#[tokio::test]
async fn restart_mid_batch_keeps_persistent_task_and_completes_once() {
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"Restarted batch summarized successfully.","message_count":50,"topics":["restart"]}"#)
    })
    .await;
    let env = TestEnv::create("restart", &mock.base_url, 3, 0).await;
    let chat = "!restart:test";
    env.add_chat(chat, SOURCE_ID, "group", None).await;

    // First process: install, register hooks, ingest half of the batch.
    let hooks1 = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader1, queue1) = env.install_and_wire(&hooks1).await;
    Ingestor::with_hooks(&env.pool, hooks1.clone())
        .ingest(SOURCE_ID, "live", &long_events(chat, 25, 0))
        .await
        .expect("ingest first half");
    let task_id = sqlite_string(&env.pool, "SELECT task_id FROM core_ai_tasks").await;
    let task = queue1.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.mode.as_deref(), Some("batch"));
    let payload: Value = serde_json::from_str(&task.payload).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(25));
    assert!(
        !queue1.run_once().await.unwrap(),
        "batch window not due yet"
    );
    assert_eq!(mock.count(), 0);
    drop(queue1);
    drop(hooks1);

    // Restarted process: fresh HookEngine/loader/queue on the same DB.
    let hooks2 = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let loader2 = PluginLoader::new(env.pool.clone(), Some(hooks2.clone()));
    loader2
        .load_enabled(Path::new(&env.config.plugins_dir), &env.config)
        .await
        .expect("load enabled plugins after restart");
    let queue2 = env.build_queue(&hooks2);
    register_declarative_hooks(&hooks2, queue2.clone(), Path::new(&env.config.plugins_dir));
    Ingestor::with_hooks(&env.pool, hooks2.clone())
        .ingest(SOURCE_ID, "live", &long_events(chat, 25, 25))
        .await
        .expect("ingest second half after restart");

    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1,
        "persistent batch window must be reused after restart"
    );
    let task = queue2.get_task(&task_id).await.unwrap().unwrap();
    let payload: Value = serde_json::from_str(&task.payload).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(50));
    assert!(queue2.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let task = queue2.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "done");
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM ai_summarizer_summaries").await,
        1
    );
    assert_eq!(
        sqlite_scalar(
            &env.pool,
            "SELECT message_count FROM ai_summarizer_summaries"
        )
        .await,
        50
    );
    env.close().await;
}

#[tokio::test]
async fn invalid_json_retries_with_backoff_then_fails_with_log_and_no_row() {
    let mock = spawn_mock(|_, _| MockReply::ok("this is not valid json")).await;
    let env = TestEnv::create("invalid-json", &mock.base_url, 2, 1).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    let chat = "!badjson:test";
    env.add_chat(chat, SOURCE_ID, "group", None).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &long_events(chat, 50, 0))
        .await
        .expect("ingest batch");
    let task_id = sqlite_string(&env.pool, "SELECT task_id FROM core_ai_tasks").await;

    // Attempt 1: model returns invalid JSON -> retry with exponential backoff.
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.attempts, 1);
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains("invalid JSON")),
        "unexpected error: {:?}",
        task.error
    );
    let next = DateTime::parse_from_rfc3339(task.next_attempt_at.as_deref().unwrap())
        .unwrap()
        .with_timezone(&Utc);
    let updated = DateTime::parse_from_rfc3339(task.updated_at.as_deref().unwrap())
        .unwrap()
        .with_timezone(&Utc);
    assert!(
        next.signed_duration_since(updated) >= chrono::Duration::milliseconds(500),
        "backoff not applied: next={next} updated={updated}"
    );
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM ai_summarizer_summaries").await,
        0
    );

    // Make the backoff due and run attempt 2 -> failed.
    sqlite_execute(
        &env.pool,
        &format!(
            "UPDATE core_ai_tasks SET next_attempt_at = '2000-01-01T00:00:00.000Z' WHERE task_id = '{task_id}'"
        ),
    )
    .await;
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 2);
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "failed");
    assert_eq!(task.attempts, 2);
    assert!(task.finished_at.is_some());
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains("invalid JSON")),
        "unexpected error: {:?}",
        task.error
    );
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM ai_summarizer_summaries").await,
        0
    );
    assert_eq!(
        sqlite_scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_hook_failures WHERE plugin = 'ai_summarizer' AND hook = 'message.created' AND rolled_back = FALSE"
        )
        .await,
        1
    );
    let output = logs();
    assert!(
        output.lines().any(|line| {
            line.contains("plugin=ai_summarizer")
                && line.contains("AI task failed permanently")
                && line.contains(&task_id)
        }),
        "missing plugin=ai_summarizer permanent failure log:\n{output}"
    );
    env.close().await;
}

#[tokio::test]
async fn schema_invalid_model_response_retries_then_fails_without_row() {
    let mock = spawn_mock(|_, _| {
        // Valid JSON, but missing required `topics` (and summary is too short).
        MockReply::ok(r#"{"summary":"tiny","message_count":50}"#)
    })
    .await;
    let env = TestEnv::create("schema-invalid", &mock.base_url, 2, 0).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    let chat = "!badschema:test";
    env.add_chat(chat, SOURCE_ID, "group", None).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &long_events(chat, 50, 0))
        .await
        .expect("ingest batch");
    let task_id = sqlite_string(&env.pool, "SELECT task_id FROM core_ai_tasks").await;

    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.attempts, 1);
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains("JSON Schema validation failed")),
        "unexpected error: {:?}",
        task.error
    );
    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "failed");
    assert_eq!(task.attempts, 2);
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains("JSON Schema validation failed")),
        "unexpected error: {:?}",
        task.error
    );
    assert_eq!(mock.count(), 2);
    assert_eq!(
        sqlite_scalar(&env.pool, "SELECT COUNT(*) FROM ai_summarizer_summaries").await,
        0
    );
    env.close().await;
}
