#![cfg(all(feature = "ai", feature = "mcp"))]

//! End-to-end acceptance tests for the declarative `knowledge_extractor`
//! plugin (task 27, spec §13.1). The real `plugins/knowledge_extractor`
//! directory is installed; messages flow through `Ingestor` + `HookEngine`
//! into the persistent AI queue, and the OpenAI-compatible endpoint is a local
//! axum mock (no real model or network access).

use std::collections::{BTreeSet, VecDeque};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router};
use chrono::DateTime;
use se_memory_core::ai::AiClient;
use se_memory_core::ai_queue::{AiQueue, register_declarative_hooks};
use se_memory_core::config::{
    AiBackoffConfig, AiBatchConfig, AiQueueConfig, AppConfig, HooksConfig, SessionToolsConfig,
};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent};
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::knowledge::{
    ExistingDomainParents, KnowledgeLimits, KnowledgeMeta, normalize_document,
    normalize_document_with_existing, normalize_domain_name,
};
use se_memory_core::mcp::http::router_with_registry;
use se_memory_core::mcp::tools::{self, GetProjectStatsParams};
use se_memory_core::new_ulid;
use se_memory_core::plugins::{PluginKind, PluginLoader, config_get, load_manifest};
use se_memory_core::session_mcp::project_brief;
use serde_json::{Value, json};
use sqlx::Row as _;
use tower::ServiceExt;
use tracing_subscriber::fmt::MakeWriter;

const PLUGIN_NAME: &str = "knowledge_extractor";
const SOURCE_ID: &str = "ke-source";
const PROJECT_ID: &str = "project_ke";
const CHAT_ID: &str = "!ke-chat:test";
const KEY_ENV: &str = "SE_MEMORY_TEST_KNOWLEDGE_AI_KEY";
const SECRET_KEY: &str = "sk-knowledge-test-secret-key";
const BASE_TS_MS: i64 = 1_765_900_000_000;
const TOKEN: &str = "knowledge-mcp-test-token";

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

fn copy_dir_all(src: &Path, dst: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_all(&path, &target)?;
        } else {
            std::fs::copy(&path, &target)?;
        }
    }
    Ok(())
}

/// Copy the real plugin into a temp plugins dir and replace config.yaml with a
/// test-specific document (validated by the same plugin config schema).
fn temp_plugins_with_config(label: &str, config_yaml: &str) -> PathBuf {
    let root = temp_dir(label);
    let plugins = root.join("plugins");
    let plugin_dir = plugins.join(PLUGIN_NAME);
    copy_dir_all(&repo_plugin_dir(), &plugin_dir).expect("copy knowledge plugin");
    std::fs::write(plugin_dir.join("config.yaml"), config_yaml).expect("write temp config");
    plugins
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
        "se-memory-knowledge-extractor-{label}-{}-{n}-{}",
        std::process::id(),
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

#[derive(Clone)]
struct MockState {
    responses: Arc<Mutex<VecDeque<String>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

struct MockServer {
    base_url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl MockServer {
    fn count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
    fn recorded(&self) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

async fn mock_handler(State(state): State<MockState>, Json(body): Json<Value>) -> Response {
    state
        .requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(body);
    let content = state
        .responses
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .pop_front()
        .unwrap_or_else(|| "this is not valid json".to_string());
    let raw = json!({
        "id": "mock-completion",
        "object": "chat.completion",
        "model": "mock-model",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": "stop"
        }]
    })
    .to_string();
    Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Body::from(raw))
        .unwrap()
}

async fn spawn_mock(responses: Vec<String>) -> MockServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock AI server");
    let addr = listener.local_addr().expect("mock AI server addr");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .fallback(any(mock_handler))
        .with_state(MockState {
            responses: Arc::new(Mutex::new(VecDeque::from(responses))),
            requests: requests.clone(),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockServer {
        base_url: format!("http://{addr}/v1"),
        requests,
    }
}

struct TestEnv {
    dir: PathBuf,
    config: AppConfig,
    pool: DbPool,
}

impl TestEnv {
    async fn create(
        label: &str,
        base_url: &str,
        max_attempts: u32,
        backoff_s: u64,
        graph_enabled: bool,
    ) -> Self {
        Self::create_with(
            label,
            base_url,
            max_attempts,
            backoff_s,
            graph_enabled,
            false,
            repo_plugins_dir(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_with(
        label: &str,
        base_url: &str,
        max_attempts: u32,
        backoff_s: u64,
        graph_enabled: bool,
        cache_enabled: bool,
        plugins_dir: PathBuf,
    ) -> Self {
        let _ = logs();
        let dir = temp_dir(label);
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.db.sqlite.path = dir.join("test.sqlite").display().to_string();
        config.ai.base_url = base_url.to_string();
        config.ai.api_key_env = Some(KEY_ENV.to_string());
        config.ai.model = "knowledge-model".to_string();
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
                max_messages: 20,
                max_window_seconds: 30,
            },
        };
        config.ai.cache.enabled = cache_enabled;
        config.modules.graph = graph_enabled;
        config.graph.enabled = true;
        config.hooks = HooksConfig {
            pre_commit_timeout_ms: 5_000,
            default_on_error: "rollback".to_string(),
        };
        config.plugins_dir = plugins_dir.display().to_string();
        let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let pool = db::init(&config, &migrations)
            .await
            .expect("init SQLite test DB");
        let DbPool::Sqlite(sqlite) = &pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query("INSERT INTO sources (source_id, source_type, external_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)")
            .bind(SOURCE_ID)
            .bind("matrix")
            .bind("ext-ke-source")
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert fixture source");
        sqlx::query(
            "INSERT INTO projects (project_id, name, description, status, created_at, updated_at) VALUES (?, ?, ?, 'active', ?, ?)",
        )
        .bind(PROJECT_ID)
        .bind("Knowledge Project")
        .bind("Project goal for knowledge extraction")
        .bind("2026-12-17T00:00:00Z")
        .bind("2026-12-17T00:00:00Z")
        .execute(sqlite)
        .await
        .expect("insert fixture project");
        for (participant_id, name) in [("alice", "Алиса"), ("bob", "Боб")] {
            sqlx::query("INSERT INTO participants (participant_id, source_id, external_id, display_name, username, is_bot, created_at, updated_at) VALUES (?, ?, ?, ?, ?, FALSE, ?, ?)")
                .bind(participant_id)
                .bind(SOURCE_ID)
                .bind(format!("@{participant_id}:example.org"))
                .bind(name)
                .bind(participant_id)
                .bind("2026-12-17T00:00:00Z")
                .bind("2026-12-17T00:00:00Z")
                .execute(sqlite)
                .await
                .expect("insert fixture participant");
        }
        sqlx::query("INSERT INTO chats (chat_id, source_id, external_id, chat_type, title, is_archived, created_at, updated_at) VALUES (?, ?, ?, 'group', ?, FALSE, ?, ?)")
            .bind(CHAT_ID)
            .bind(SOURCE_ID)
            .bind("ext-ke-chat")
            .bind("Knowledge chat")
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert fixture chat");
        sqlx::query("INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES (?, ?, 'primary', ?)")
            .bind(PROJECT_ID)
            .bind(CHAT_ID)
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("link fixture chat to project");
        Self { dir, config, pool }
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

    async fn install_and_wire(&self, hooks: &HookEngine) -> (PluginLoader, Arc<AiQueue>) {
        let plugin_dir = Path::new(&self.config.plugins_dir).join(PLUGIN_NAME);
        let descriptor = load_manifest(&plugin_dir).expect("load knowledge_extractor manifest");
        assert_eq!(descriptor.manifest.kind, PluginKind::Declarative);
        assert_eq!(descriptor.manifest.requires_modules, vec!["ai".to_string()]);
        let loader = PluginLoader::new(self.pool.clone(), Some(hooks.clone()));
        let info = loader
            .install(&descriptor, &self.config)
            .await
            .expect("install knowledge_extractor");
        assert_eq!(info.name, PLUGIN_NAME);
        assert_eq!(info.schema_version, 1);
        assert!(info.enabled);
        let queue = self.build_queue(hooks);
        register_declarative_hooks(hooks, queue.clone(), Path::new(&self.config.plugins_dir));
        (loader, queue)
    }

    async fn add_chat(&self, chat_id: &str, project: Option<&str>) {
        let DbPool::Sqlite(sqlite) = &self.pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query("INSERT INTO chats (chat_id, source_id, external_id, chat_type, title, is_archived, created_at, updated_at) VALUES (?, ?, ?, 'group', ?, FALSE, ?, ?)")
            .bind(chat_id)
            .bind(SOURCE_ID)
            .bind(format!("ext-{chat_id}"))
            .bind(format!("Chat {chat_id}"))
            .bind("2026-12-17T00:00:00Z")
            .bind("2026-12-17T00:00:00Z")
            .execute(sqlite)
            .await
            .expect("insert custom chat");
        if let Some(project_id) = project {
            sqlx::query("INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES (?, ?, 'primary', ?)")
                .bind(project_id)
                .bind(chat_id)
                .bind("2026-12-17T00:00:00Z")
                .execute(sqlite)
                .await
                .expect("link custom chat");
        }
    }

    async fn add_project(&self, project_id: &str) {
        let DbPool::Sqlite(sqlite) = &self.pool else {
            unreachable!("tests use SQLite")
        };
        sqlx::query(
            "INSERT INTO projects (project_id, name, description, status, created_at, updated_at) VALUES (?, ?, ?, 'active', ?, ?)",
        )
        .bind(project_id)
        .bind(format!("Project {project_id}"))
        .bind("Goal")
        .bind("2026-12-17T00:00:00Z")
        .bind("2026-12-17T00:00:00Z")
        .execute(sqlite)
        .await
        .expect("insert custom project");
    }

    async fn close(self) {
        self.pool.close().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn normalized(
    event_id: &str,
    room_id: &str,
    sender: &str,
    body: &str,
    ts_ms: i64,
) -> NormalizedEvent {
    NormalizedEvent::from_matrix(
        SOURCE_ID,
        "live",
        json!({
            "event_id": event_id,
            "room_id": room_id,
            "sender": sender,
            "type": "m.room.message",
            "origin_server_ts": ts_ms,
            "content": {"msgtype": "m.text", "body": body}
        }),
        None,
    )
    .expect("normalize test event")
}

fn batch_events(start: usize, count: usize) -> Vec<NormalizedEvent> {
    (0..count)
        .map(|offset| {
            let index = start + offset;
            let sender = if index.is_multiple_of(2) { "alice" } else { "bob" };
            normalized(
                &format!("$ke-{index}"),
                CHAT_ID,
                sender,
                &format!(
                    "message {index} discusses architecture storage release planning and project knowledge details"
                ),
                BASE_TS_MS + (index as i64) * 1_000,
            )
        })
        .collect()
}

async fn scalar(pool: &DbPool, sql: &str) -> i64 {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(sqlite)
        .await
        .unwrap()
}

async fn execute(pool: &DbPool, sql: &str) {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query(sql).execute(sqlite).await.unwrap();
}

async fn init_mcp_app(
    pool: &DbPool,
    registry: se_memory_core::plugin_tools::PluginToolRegistry,
) -> Router {
    router_with_registry(Arc::new(pool.clone()), TOKEN, registry)
}

async fn mcp_post(app: &Router, body: &Value, session_id: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("http://127.0.0.1/mcp")
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("authorization", format!("Bearer {TOKEN}"));
    if let Some(session_id) = session_id {
        builder = builder.header("mcp-session-id", session_id);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let value = if content_type.starts_with("application/json") {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    } else {
        let text = String::from_utf8_lossy(&bytes);
        text.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(str::trim)
            .find(|line| !line.is_empty() && line.starts_with('{'))
            .and_then(|data| serde_json::from_str(data).ok())
            .unwrap_or(Value::Null)
    };
    (status, value)
}

async fn mcp_tools(app: &Router) -> (Vec<String>, Option<String>) {
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "knowledge-test", "version": "0.1.0"}
        }
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("http://127.0.0.1/mcp")
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(init.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let session_id = response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let (_, list) = mcp_post(
        app,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        session_id.as_deref(),
    )
    .await;
    let mut names: Vec<String> = list["result"]["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    (names, session_id)
}

fn valid_document() -> String {
    json!({
        "facts": [
            {
                "text": "Сервис хранит данные в SQLite WAL.",
                "kind": "decision",
                "summary": "SQLite WAL",
                "confidence": 0.9,
                "source_indices": [0, 1],
                "domains": [
                    {"name": "  Инженерия ", "parent": "Команда", "description": "Инженерные темы"},
                    {"name": "ХРАНИЛИЩЕ", "parent": "Инженерия", "description": null}
                ]
            },
            {
                "text": "Релиз назначен на пятницу.",
                "kind": "task",
                "confidence": 0.8,
                "source_indices": [2],
                "domains": [{"name": "Релизы", "parent": null, "description": null}]
            },
            {
                "text": "Диск заполнен на 80 процентов.",
                "kind": "fact",
                "source_indices": [3],
                "domains": [{"name": "Ёмкость   Дисков", "parent": null, "description": null}]
            }
        ],
        "relations": [
            {"type": "supports", "source_fact": 0, "target_fact": 1, "evidence_indices": [1]},
            {"type": "contradicts", "source_fact": 0, "target_fact": 2, "evidence_indices": [0]},
            {"type": "depends_on", "source_fact": 1, "target_fact": 2, "evidence_indices": [2]},
            {"type": "mentions", "source_fact": 1, "target_domain": "Релизы", "evidence_indices": [2]}
        ]
    })
    .to_string()
}

fn minimal_document(text: &str, domain: &str) -> String {
    json!({
        "facts": [{
            "text": text,
            "kind": "fact",
            "source_indices": [0],
            "domains": [{"name": domain, "parent": null, "description": null}]
        }],
        "relations": []
    })
    .to_string()
}

fn knowledge_hook_event(event_id: &str, text: &str) -> HookEvent {
    HookEvent::new(
        "message.created",
        json!({
            "event_id": event_id,
            "chat_id": CHAT_ID,
            "sender_id": "alice",
            "project_ids": [PROJECT_ID],
            "msg_type": "text",
            "text_body": text,
            "origin_server_ts": BASE_TS_MS,
            "reply_to_event_id": null,
            "json": {}
        }),
    )
    .with_event_id(event_id)
}

fn chat_events(chat_id: &str, prefix: &str, count: usize, text: &str) -> Vec<NormalizedEvent> {
    (0..count)
        .map(|index| {
            let sender = if index.is_multiple_of(2) {
                "alice"
            } else {
                "bob"
            };
            normalized(
                &format!("${prefix}-{index}"),
                chat_id,
                sender,
                text,
                BASE_TS_MS + (index as i64) * 1_000,
            )
        })
        .collect()
}

async fn fetch_domain(
    pool: &DbPool,
    domain_key: &str,
) -> (String, Option<String>, Option<String>, String, String) {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("tests use SQLite")
    };
    let row = sqlx::query(
        "SELECT domain_id, parent_id, description, created_at, updated_at FROM knowledge_extractor_domains WHERE project_id = ? AND domain_key = ?",
    )
    .bind(PROJECT_ID)
    .bind(domain_key)
    .fetch_one(sqlite)
    .await
    .unwrap();
    (
        row.get("domain_id"),
        row.get("parent_id"),
        row.get("description"),
        row.get("created_at"),
        row.get("updated_at"),
    )
}

#[tokio::test]
async fn batch_flow_extracts_facts_domains_relations_tools_stats_and_brief() {
    let mock = spawn_mock(vec![valid_document()]).await;
    let env = TestEnv::create("flow", &mock.base_url, 3, 0, false).await;

    // Before the plugin is installed the project brief has the section and no
    // plugin facts; stats has no knowledge projection.
    let brief_cfg = SessionToolsConfig::default();
    let brief_before = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .unwrap();
    let md_before = brief_before["brief_md"].as_str().unwrap();
    assert!(md_before.contains("## Важные факты"));
    assert!(!md_before.contains("Диск заполнен"));

    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (loader, queue) = env.install_and_wire(&hooks).await;
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN (\
             'knowledge_extractor_facts','knowledge_extractor_domains',\
             'knowledge_extractor_fact_domains','knowledge_extractor_relations')"
        )
        .await,
        4
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_plugins WHERE name = 'knowledge_extractor' AND enabled = TRUE"
        )
        .await,
        1
    );

    let events = batch_events(0, 20);
    let batch_event_ids: BTreeSet<String> =
        events.iter().map(|event| event.event_id.clone()).collect();
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &events)
        .await
        .expect("ingest 20-message batch");
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1
    );
    let DbPool::Sqlite(sqlite) = &env.pool else {
        unreachable!()
    };
    let task_row = sqlx::query(
        "SELECT task_id, plugin, preprocessor, hook, chat_id, project_id, mode, result_schema, payload FROM core_ai_tasks",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let task_id: String = task_row.get("task_id");
    assert_eq!(task_row.get::<String, _>("plugin"), PLUGIN_NAME);
    assert_eq!(task_row.get::<String, _>("preprocessor"), "extract");
    assert_eq!(
        task_row.get::<Option<String>, _>("hook").as_deref(),
        Some("message.created")
    );
    assert_eq!(
        task_row.get::<Option<String>, _>("chat_id").as_deref(),
        Some(CHAT_ID)
    );
    assert_eq!(
        task_row.get::<Option<String>, _>("project_id").as_deref(),
        Some(PROJECT_ID)
    );
    assert_eq!(
        task_row.get::<Option<String>, _>("mode").as_deref(),
        Some("batch")
    );
    assert_eq!(
        task_row
            .get::<Option<String>, _>("result_schema")
            .as_deref(),
        Some("extraction")
    );
    let payload: Value = serde_json::from_str(&task_row.get::<String, _>("payload")).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(20));

    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "done");
    assert_eq!(task.attempts, 0);

    // The prompt carries the batch and strict index-only JSON instructions.
    let prompt = mock.recorded()[0]["messages"][0]["content"]
        .as_str()
        .expect("rendered prompt")
        .to_string();
    assert!(prompt.contains("message 19"));
    assert!(prompt.contains("source_indices"));
    assert!(prompt.contains("Required JSON schema") || prompt.contains("СТРОГО"));

    // Facts: 3 rows, model identity substitution rejected by schema; trusted
    // context identifiers and index->event_id mapping are present.
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        3
    );
    let mut fact_ids: Vec<String> = Vec::new();
    let mut fact_by_text = std::collections::HashMap::new();
    for row in sqlx::query(
        "SELECT fact_id, project_id, chat_id, event_id, kind, fact_text, summary, confidence, author_id, source_indices, model, prompt_hash FROM knowledge_extractor_facts",
    )
    .fetch_all(sqlite)
    .await
    .unwrap()
    {
        let fact_id: String = row.get("fact_id");
        let text: String = row.get("fact_text");
        assert_eq!(row.get::<String, _>("project_id"), PROJECT_ID);
        assert_eq!(row.get::<Option<String>, _>("chat_id").as_deref(), Some(CHAT_ID));
        assert_eq!(row.get::<Option<String>, _>("model").as_deref(), Some("knowledge-model"));
        assert_eq!(
            row.get::<Option<String>, _>("prompt_hash")
                .map(|hash| hash.len()),
            Some(64)
        );
        assert!(batch_event_ids.contains(&row.get::<String, _>("event_id")));
        fact_ids.push(fact_id.clone());
        fact_by_text.insert(text, row);
    }
    assert_eq!(fact_ids.len(), 3);
    let storage_fact = fact_by_text
        .get("Сервис хранит данные в SQLite WAL.")
        .expect("storage fact");
    assert_eq!(storage_fact.get::<String, _>("event_id"), "$ke-0");
    assert_eq!(storage_fact.get::<String, _>("kind"), "decision");
    assert_eq!(
        storage_fact
            .get::<Option<String>, _>("author_id")
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        storage_fact
            .get::<Option<String>, _>("source_indices")
            .as_deref(),
        Some("[0,1]")
    );
    assert!((storage_fact.get::<Option<f64>, _>("confidence").unwrap() - 0.9).abs() < 1e-9);
    let storage_fact_id = storage_fact.get::<String, _>("fact_id");

    // Domain hierarchy normalized (trim/lowercase/ё->е/collapse spaces) with
    // parent links and no duplicates.
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        5
    );
    let mut domains = std::collections::HashMap::new();
    for row in sqlx::query(
        "SELECT domain_id, name, domain_key, parent_id FROM knowledge_extractor_domains",
    )
    .fetch_all(sqlite)
    .await
    .unwrap()
    {
        let id: String = row.get("domain_id");
        let name: String = row.get("name");
        assert_eq!(name, row.get::<String, _>("domain_key"));
        domains.insert(name, (id, row.get::<Option<String>, _>("parent_id")));
    }
    for expected in [
        "инженерия",
        "команда",
        "хранилище",
        "релизы",
        "емкость дисков",
    ] {
        assert!(
            domains.contains_key(expected),
            "missing domain {expected}: {domains:?}"
        );
    }
    assert_eq!(domains["команда"].1, None);
    assert_eq!(
        domains["инженерия"].1.as_deref(),
        Some(domains["команда"].0.as_str())
    );
    assert_eq!(
        domains["хранилище"].1.as_deref(),
        Some(domains["инженерия"].0.as_str())
    );
    assert_eq!(domains["релизы"].1, None);
    assert_eq!(domains["емкость дисков"].1, None);

    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_fact_domains"
        )
        .await,
        4
    );
    // Relation types: authored/derived_from auto + all model types; every
    // evidence_event_id is a real batch event id (NOT NULL).
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        11
    );
    let mut type_counts = std::collections::HashMap::new();
    for row in sqlx::query(
        "SELECT relation_id, source_type, source_id, target_type, target_id, relation_type, evidence_event_id FROM knowledge_extractor_relations",
    )
    .fetch_all(sqlite)
    .await
    .unwrap()
    {
        let relation_type: String = row.get("relation_type");
        *type_counts.entry(relation_type.clone()).or_insert(0i64) += 1;
        let evidence: String = row.get("evidence_event_id");
        assert!(!evidence.is_empty());
        assert!(batch_event_ids.contains(&evidence), "bad evidence {evidence}");
    }
    for relation_type in [
        "authored",
        "derived_from",
        "supports",
        "contradicts",
        "depends_on",
        "mentions",
    ] {
        assert!(
            type_counts.get(relation_type).copied().unwrap_or(0) > 0,
            "missing relation type {relation_type}: {type_counts:?}"
        );
    }
    assert_eq!(type_counts["authored"], 3);
    assert_eq!(type_counts["derived_from"], 4);

    // Plugin MCP tools are listed and functional.
    let registry = loader.tool_registry();
    let app = init_mcp_app(&env.pool, registry.clone()).await;
    let (tool_names, _session) = mcp_tools(&app).await;
    assert!(tool_names.contains(&"get_facts".to_string()));
    assert!(tool_names.contains(&"graph_neighbors".to_string()));

    let get_facts = registry.find("get_facts").expect("get_facts tool");
    assert!(
        get_facts
            .execute(&env.pool, &json!({"project_id": PROJECT_ID}))
            .await
            .is_err()
    );
    let facts_value = get_facts
        .execute(&env.pool, &json!({"project_id": PROJECT_ID, "limit": 1}))
        .await
        .unwrap();
    let facts_rows = facts_value.as_array().unwrap();
    assert_eq!(facts_rows.len(), 1);
    assert!(facts_value.to_string().len() < 4096);
    let domain_releases = &domains["релизы"].0;
    let domain_facts = get_facts
        .execute(
            &env.pool,
            &json!({"project_id": PROJECT_ID, "domain_id": domain_releases, "limit": 10}),
        )
        .await
        .unwrap();
    let domain_rows = domain_facts.as_array().unwrap();
    assert_eq!(domain_rows.len(), 1);
    assert_eq!(domain_rows[0]["fact_text"], "Релиз назначен на пятницу.");
    assert_eq!(
        get_facts
            .execute(
                &env.pool,
                &json!({"project_id": "other-project", "limit": 5})
            )
            .await
            .unwrap(),
        json!([])
    );
    // Explicit over-limit is safely clamped to max=100; below-min is rejected.
    let clamped_facts = get_facts
        .execute(&env.pool, &json!({"project_id": PROJECT_ID, "limit": 1000}))
        .await
        .unwrap();
    assert!(
        clamped_facts.as_array().unwrap().len() <= 100,
        "clamped get_facts: {clamped_facts}"
    );
    assert_eq!(
        clamped_facts.as_array().unwrap().len(),
        4,
        "one row per fact-domain pair after clamp: {clamped_facts}"
    );
    assert!(
        get_facts
            .execute(&env.pool, &json!({"project_id": PROJECT_ID, "limit": 0}))
            .await
            .is_err()
    );

    // graph_neighbors works from the SQL plugin relations without graph module.
    let graph_neighbors = registry
        .find("graph_neighbors")
        .expect("graph_neighbors tool");
    let depth1 = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": storage_fact_id, "project_id": PROJECT_ID, "depth": 1, "limit": 50}),
        )
        .await
        .unwrap();
    let depth1_rows = depth1.as_array().unwrap();
    assert_eq!(depth1_rows.len(), 5, "depth1 edges: {depth1}");
    assert!(depth1_rows.iter().all(|row| row["depth"] == 1));
    let depth2 = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": storage_fact_id, "project_id": PROJECT_ID, "depth": 2, "limit": 50}),
        )
        .await
        .unwrap();
    let depth2_rows = depth2.as_array().unwrap();
    assert!(depth2_rows.len() > depth1_rows.len());
    assert!(
        depth2_rows
            .iter()
            .any(|row| row["relation_type"] == "mentions" && row["depth"] == 2),
        "depth2 must reach mentions via neighbor fact: {depth2}"
    );
    assert!(depth2_rows.iter().any(|row| row["depth"] == 2));
    assert!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": storage_fact_id, "depth": 3, "limit": 10}),
            )
            .await
            .is_err()
    );
    assert_eq!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": "missing-entity", "project_id": PROJECT_ID, "depth": 2, "limit": 10}),
            )
            .await
            .unwrap(),
        json!([])
    );
    // Project isolation filter: an existing entity in another project is empty.
    assert_eq!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": storage_fact_id, "project_id": "other-project", "depth": 2, "limit": 10}),
            )
            .await
            .unwrap(),
        json!([])
    );
    // Entity kinds: participant, message and domain endpoints are traversable.
    let participant_edges = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": "alice", "project_id": PROJECT_ID, "depth": 1, "limit": 50}),
        )
        .await
        .unwrap();
    assert!(
        participant_edges
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["relation_type"] == "authored" && row["target_id"] == storage_fact_id)
    );
    let message_edges = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": "$ke-0", "project_id": PROJECT_ID, "depth": 1, "limit": 50}),
        )
        .await
        .unwrap();
    assert!(
        message_edges.as_array().unwrap().iter().any(
            |row| row["relation_type"] == "derived_from" && row["source_id"] == storage_fact_id
        )
    );
    let domain_edges = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": domain_releases, "project_id": PROJECT_ID, "depth": 1, "limit": 50}),
        )
        .await
        .unwrap();
    assert!(
        domain_edges
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["relation_type"] == "mentions" && row["target_id"] == *domain_releases)
    );
    // limit above max is clamped; below-min and depth <1 are rejected.
    let clamped_neighbors = graph_neighbors
        .execute(
            &env.pool,
            &json!({"entity": storage_fact_id, "project_id": PROJECT_ID, "depth": 2, "limit": 1000}),
        )
        .await
        .unwrap();
    assert!(clamped_neighbors.as_array().unwrap().len() <= 100);
    assert!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": storage_fact_id, "project_id": PROJECT_ID, "depth": 1, "limit": 0}),
            )
            .await
            .is_err()
    );
    assert!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": storage_fact_id, "project_id": PROJECT_ID, "depth": 0, "limit": 10}),
            )
            .await
            .is_err()
    );

    // Stats additively counts authored facts/decisions/tasks per participant.
    let stats = tools::get_project_stats(
        &env.pool,
        GetProjectStatsParams {
            project_id: PROJECT_ID.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(stats["totals"]["messages"], 20);
    assert_eq!(stats["totals"]["chars"], 1750);
    let participants = stats["participants"].as_array().unwrap();
    let alice = participants
        .iter()
        .find(|p| p["id"] == "alice")
        .expect("alice stats");
    assert_eq!(alice["facts"], 2);
    assert_eq!(alice["decisions"], 1);
    assert_eq!(alice["tasks"], 1);
    assert_eq!(alice["messages"], 10);
    let bob = participants
        .iter()
        .find(|p| p["id"] == "bob")
        .expect("bob stats");
    assert_eq!(bob["facts"], 1);
    assert_eq!(bob["decisions"], 0);
    assert_eq!(bob["tasks"], 0);
    assert_eq!(bob["messages"], 10);

    // project_brief "Важные факты" now contains plugin facts with provenance.
    let brief = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .unwrap();
    let md = brief["brief_md"].as_str().unwrap();
    assert!(md.contains("Диск заполнен на 80 процентов."), "brief: {md}");
    assert!(md.contains("SQLite WAL"));
    let fact_refs: Vec<String> = brief["references"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|value| value.as_str().map(str::to_owned))
        .collect();
    assert!(
        fact_refs
            .iter()
            .any(|reference| reference.starts_with("fact:"))
    );
    assert!(fact_refs.iter().any(|reference| reference == "event:$ke-3"));
    assert!(brief["used_tokens"].as_u64().unwrap() <= 2000);

    // Default build (graph disabled) writes only plugin SQL relations.
    assert_eq!(scalar(&env.pool, "SELECT COUNT(*) FROM relations").await, 0);
    env.close().await;
}

#[tokio::test]
async fn repeated_batches_case_variants_and_reingest_do_not_duplicate_rows() {
    let response = json!({
        "facts": [{
            "text": "Повторяемый факт про архитектуру.",
            "kind": "fact",
            "source_indices": [0],
            "domains": [{"name": "Ёлка", "parent": "Лес"}]
        }],
        "relations": []
    })
    .to_string();
    let mock = spawn_mock(vec![response.clone(), response.clone(), response.clone()]).await;
    let env = TestEnv::create("dedup", &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;

    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest first batch");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        2
    );

    // Same domains in a different case/layout and a new batch -> upsert by
    // normalized key, no new domains.
    let second_batch = batch_events(20, 20);
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &second_batch)
        .await
        .expect("ingest second batch");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        2
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        2
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains WHERE domain_key = 'елка'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains WHERE domain_key = 'лес'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        4
    );

    // Re-ingesting the exact same events again (and draining any queued task)
    // keeps deterministic fact/relation ids so no duplicates are created.
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &second_batch)
        .await
        .expect("re-ingest second batch");
    for _ in 0..4 {
        if !queue.run_once().await.unwrap() {
            break;
        }
    }
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        2
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        2
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        4
    );
    env.close().await;
}

async fn run_failure_case(label: &str, response: &str, expected_error: &str) {
    let mock = spawn_mock(vec![response.to_string(), response.to_string()]).await;
    let env = TestEnv::create(label, &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest batch");
    let task_id: String = {
        let DbPool::Sqlite(sqlite) = &env.pool else {
            unreachable!()
        };
        sqlx::query_scalar("SELECT task_id FROM core_ai_tasks")
            .fetch_one(sqlite)
            .await
            .unwrap()
    };

    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "pending");
    assert_eq!(task.attempts, 1);
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains(expected_error)),
        "unexpected first error: {:?}",
        task.error
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        0
    );

    assert!(queue.run_once().await.unwrap());
    let task = queue.get_task(&task_id).await.unwrap().unwrap();
    assert_eq!(task.status, "failed");
    assert_eq!(task.attempts, 2);
    assert!(task.finished_at.is_some());
    assert!(
        task.error
            .as_deref()
            .is_some_and(|error| error.contains(expected_error)),
        "unexpected final error: {:?}",
        task.error
    );
    assert_eq!(mock.count(), 2);
    for table in [
        "knowledge_extractor_facts",
        "knowledge_extractor_domains",
        "knowledge_extractor_fact_domains",
        "knowledge_extractor_relations",
    ] {
        assert_eq!(
            scalar(&env.pool, &format!("SELECT COUNT(*) FROM {table}")).await,
            0,
            "{table} must stay empty for {label}"
        );
    }
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_hook_failures WHERE plugin = 'knowledge_extractor' AND hook = 'message.created' AND rolled_back = FALSE"
        )
        .await,
        1
    );
    env.close().await;
}

#[tokio::test]
async fn invalid_json_retries_then_fails_without_rows() {
    run_failure_case("invalid-json", "this is not valid json", "invalid JSON").await;
}

#[tokio::test]
async fn out_of_range_index_and_model_identifier_injection_fail_without_rows() {
    let out_of_range = json!({
        "facts": [{
            "text": "Факт со ссылкой на несуществующее сообщение.",
            "source_indices": [99]
        }],
        "relations": []
    })
    .to_string();
    run_failure_case("bad-index", &out_of_range, "outside the batch").await;

    let injected_event = json!({
        "facts": [{
            "text": "Модель пытается подменить event_id.",
            "source_indices": [0],
            "event_id": "$evil:event",
            "chat_id": "!evil:chat",
            "project_id": "project_evil"
        }],
        "relations": []
    })
    .to_string();
    run_failure_case(
        "model-ids",
        &injected_event,
        "JSON Schema validation failed",
    )
    .await;

    let injected_root = json!({
        "facts": [],
        "relations": [],
        "chat_id": "!evil:chat",
        "project_id": "project_evil"
    })
    .to_string();
    run_failure_case(
        "model-root-ids",
        &injected_root,
        "JSON Schema validation failed",
    )
    .await;

    let empty_evidence = json!({
        "facts": [{
            "text": "Факт без evidence для связи.",
            "source_indices": [0],
            "domains": [{"name": "Домен"}]
        }],
        "relations": [{
            "type": "mentions",
            "source_fact": 0,
            "target_domain": "Домен",
            "evidence_indices": []
        }]
    })
    .to_string();
    run_failure_case(
        "empty-evidence",
        &empty_evidence,
        "JSON Schema validation failed",
    )
    .await;

    let out_of_range_evidence = json!({
        "facts": [{
            "text": "Факт с плохим индексом evidence.",
            "source_indices": [0],
            "domains": [{"name": "Домен"}]
        }],
        "relations": [{
            "type": "mentions",
            "source_fact": 0,
            "target_domain": "Домен",
            "evidence_indices": [99]
        }]
    })
    .to_string();
    run_failure_case(
        "bad-evidence-index",
        &out_of_range_evidence,
        "outside the batch",
    )
    .await;
}

#[tokio::test]
async fn graph_projection_follows_feature_and_module_switches() {
    let response = valid_document();
    // Graph module disabled: plugin SQL relations exist, core relations empty.
    let mock = spawn_mock(vec![response.clone()]).await;
    let env = TestEnv::create("graph-off", &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        11
    );
    assert_eq!(scalar(&env.pool, "SELECT COUNT(*) FROM relations").await, 0);
    env.close().await;

    #[cfg(feature = "graph")]
    {
        let mock = spawn_mock(vec![response]).await;
        let env = TestEnv::create("graph-on", &mock.base_url, 2, 0, true).await;
        let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
        let (_loader, queue) = env.install_and_wire(&hooks).await;
        Ingestor::with_hooks(&env.pool, hooks.clone())
            .ingest(SOURCE_ID, "live", &batch_events(0, 20))
            .await
            .expect("ingest");
        assert!(queue.run_once().await.unwrap());
        assert_eq!(
            scalar(
                &env.pool,
                "SELECT COUNT(*) FROM knowledge_extractor_relations"
            )
            .await,
            11
        );
        assert_eq!(
            scalar(&env.pool, "SELECT COUNT(*) FROM relations").await,
            11
        );
        let DbPool::Sqlite(sqlite) = &env.pool else {
            unreachable!()
        };
        let plugin_rows = sqlx::query(
            "SELECT relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, evidence_event_id FROM knowledge_extractor_relations ORDER BY relation_id",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        let core_rows = sqlx::query(
            "SELECT relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, evidence_event_id FROM relations ORDER BY relation_id",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert_eq!(plugin_rows.len(), core_rows.len());
        for (plugin_row, core_row) in plugin_rows.iter().zip(core_rows.iter()) {
            for column in [
                "relation_id",
                "project_id",
                "source_type",
                "source_id",
                "target_type",
                "target_id",
                "relation_type",
                "evidence_event_id",
            ] {
                assert_eq!(
                    plugin_row.get::<String, _>(column),
                    core_row.get::<String, _>(column),
                    "column {column}"
                );
            }
        }
        env.close().await;
    }
}

#[tokio::test]
async fn disable_enable_uninstall_tools_stats_brief_and_reinstall() {
    let mock = spawn_mock(vec![]).await;
    let env = TestEnv::create("lifecycle", &mock.base_url, 2, 0, false).await;
    // A message establishes a participant in project stats without triggering
    // plugin hooks (a separate hookless engine).
    let hookless = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    Ingestor::with_hooks(&env.pool, hookless.clone())
        .ingest(
            SOURCE_ID,
            "live",
            &[normalized(
                "$ke-life-0",
                CHAT_ID,
                "alice",
                "lifecycle fixture message with enough characters",
                BASE_TS_MS,
            )],
        )
        .await
        .expect("ingest lifecycle message");

    let descriptor = load_manifest(&repo_plugin_dir()).unwrap();
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let loader = PluginLoader::new(env.pool.clone(), Some(hooks));
    loader
        .install(&descriptor, &env.config)
        .await
        .expect("install plugin");
    let registry = loader.tool_registry();

    // Seed one fact + authored/derived_from relation directly (lifecycle test).
    execute(
        &env.pool,
        "INSERT INTO knowledge_extractor_domains (domain_id, project_id, name, domain_key, parent_id, description, created_at, updated_at) VALUES ('dom_life', 'project_ke', 'жизненный цикл', 'жизненный цикл', NULL, NULL, '2026-12-17T00:00:00Z', '2026-12-17T00:00:00Z')",
    )
    .await;
    execute(
        &env.pool,
        "INSERT INTO knowledge_extractor_facts (fact_id, project_id, chat_id, event_id, kind, fact_text, summary, confidence, author_id, source_indices, event_ts, model, prompt_hash, created_at, updated_at) VALUES ('fact_life', 'project_ke', '!ke-chat:test', '$ke-life-0', 'decision', 'Живой факт жизненного цикла.', NULL, 0.9, 'alice', '[0]', 1765900000000, 'knowledge-model', 'hash', '2026-12-17T00:00:00Z', '2026-12-17T00:00:00Z')",
    )
    .await;
    execute(
        &env.pool,
        "INSERT INTO knowledge_extractor_relations (relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, weight, evidence_event_id, metadata, created_at, updated_at) VALUES ('rel_life_auth', 'project_ke', 'participant', 'alice', 'fact', 'fact_life', 'authored', 1.0, '$ke-life-0', NULL, '2026-12-17T00:00:00Z', '2026-12-17T00:00:00Z')",
    )
    .await;
    execute(
        &env.pool,
        "INSERT INTO knowledge_extractor_relations (relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, weight, evidence_event_id, metadata, created_at, updated_at) VALUES ('rel_life_der', 'project_ke', 'fact', 'fact_life', 'message', '$ke-life-0', 'derived_from', 1.0, '$ke-life-0', NULL, '2026-12-17T00:00:00Z', '2026-12-17T00:00:00Z')",
    )
    .await;

    let app = init_mcp_app(&env.pool, registry.clone()).await;
    let (names, _) = mcp_tools(&app).await;
    assert!(names.contains(&"get_facts".to_string()));
    assert!(names.contains(&"graph_neighbors".to_string()));
    let stats_enabled = tools::get_project_stats(
        &env.pool,
        GetProjectStatsParams {
            project_id: PROJECT_ID.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    let alice = stats_enabled["participants"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "alice")
        .unwrap();
    assert_eq!(alice["facts"], 1);
    assert_eq!(alice["decisions"], 1);
    let brief_cfg = SessionToolsConfig::default();
    let brief_enabled = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .unwrap();
    assert!(
        brief_enabled["brief_md"]
            .as_str()
            .unwrap()
            .contains("Живой факт жизненного цикла.")
    );

    loader.disable(PLUGIN_NAME).await.expect("disable plugin");
    assert!(!registry.contains("get_facts"));
    assert!(!registry.contains("graph_neighbors"));
    let (names_after_disable, _) = mcp_tools(&app).await;
    assert!(!names_after_disable.contains(&"get_facts".to_string()));
    assert!(!names_after_disable.contains(&"graph_neighbors".to_string()));
    let stats_disabled = tools::get_project_stats(
        &env.pool,
        GetProjectStatsParams {
            project_id: PROJECT_ID.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    let alice_disabled = stats_disabled["participants"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "alice")
        .unwrap();
    assert_eq!(alice_disabled["facts"], 0);
    let brief_disabled = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .unwrap();
    assert!(
        !brief_disabled["brief_md"]
            .as_str()
            .unwrap()
            .contains("Живой факт жизненного цикла.")
    );

    loader
        .enable(&descriptor, &env.config)
        .await
        .expect("enable plugin");
    assert!(registry.contains("get_facts"));
    assert!(registry.contains("graph_neighbors"));
    let (names_reenabled, _) = mcp_tools(&app).await;
    assert!(names_reenabled.contains(&"get_facts".to_string()));

    // Uninstall drops only plugin tables; a foreign table stays intact.
    execute(&env.pool, "CREATE TABLE user_foreign_keep (id TEXT)").await;
    loader
        .uninstall(&descriptor, false)
        .await
        .expect("uninstall plugin");
    assert!(!registry.contains("get_facts"));
    assert!(!registry.contains("graph_neighbors"));
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN (\
             'knowledge_extractor_facts','knowledge_extractor_domains',\
             'knowledge_extractor_fact_domains','knowledge_extractor_relations')"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='user_foreign_keep'"
        )
        .await,
        1
    );
    let brief_uninstalled =
        project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
            .await
            .unwrap();
    assert!(
        !brief_uninstalled["brief_md"]
            .as_str()
            .unwrap()
            .contains("Живой факт жизненного цикла.")
    );

    loader
        .install(&descriptor, &env.config)
        .await
        .expect("reinstall plugin");
    assert!(registry.contains("get_facts"));
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        0
    );
    env.close().await;
}

#[test]
fn config_merge_and_domain_normalization_cycles() {
    let descriptor = load_manifest(&repo_plugin_dir()).unwrap();
    let defaults = config_get(&descriptor, None, None, None).unwrap();
    assert_eq!(defaults["mode"], "batch");
    assert_eq!(defaults["batch"]["max_messages"], 20);
    assert_eq!(defaults["min_text_length"], 20);
    assert_eq!(defaults["limits"]["max_facts_per_batch"], 50);
    let devchat = config_get(
        &descriptor,
        Some("telegram_main"),
        Some("!devchat:local"),
        None,
    )
    .unwrap();
    assert_eq!(devchat["enabled"], true);
    assert_eq!(devchat["min_text_length"], 5);
    assert_eq!(devchat["batch"]["max_messages"], 10);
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
        Some(CHAT_ID),
        Some("project_alpha"),
    )
    .unwrap();
    assert_eq!(project["enabled"], true);
    assert_eq!(project["priority"], 10);
    assert_eq!(project["min_text_length"], 5);

    assert_eq!(normalize_domain_name("  ЁЛКА   Лесная "), "елка лесная");
    assert_eq!(normalize_domain_name("Ёмкость\tДисков"), "емкость дисков");

    // Cycle A -> B -> A and over-deep chain are broken safely; names are
    // normalized and ids deterministic.
    let payload = json!([
        {"event_id": "$e0", "sender_id": "alice", "chat_id": CHAT_ID, "origin_server_ts": 1000}
    ]);
    let document = json!({
        "facts": [{
            "text": "Факт с циклическими доменами.",
            "source_indices": [0],
            "domains": [
                {"name": "Альфа", "parent": "Бета"},
                {"name": "Бета", "parent": "Альфа"},
                {"name": "Глубина1", "parent": "Глубина2"},
                {"name": "Глубина2", "parent": "Глубина3"},
                {"name": "Глубина3", "parent": "Глубина4"},
                {"name": "Глубина4", "parent": "Глубина5"},
                {"name": "Глубина5", "parent": "Глубина6"},
                {"name": "Глубина6", "parent": "Глубина7"},
                {"name": "Глубина7", "parent": "Глубина8"},
                {"name": "Глубина8", "parent": "Глубина9"}
            ]
        }],
        "relations": []
    });
    let meta = KnowledgeMeta {
        project_id: Some(PROJECT_ID.into()),
        chat_id: Some(CHAT_ID.into()),
        model: "m".into(),
        prompt_hash: "h".into(),
    };
    let limits = KnowledgeLimits {
        max_facts_per_batch: 50,
        max_domains_per_fact: 20,
        max_domains_per_batch: 100,
        max_relations_per_batch: 100,
    };
    let plan = normalize_document(&document, &payload, &meta, limits).unwrap();
    let parent_by_key: std::collections::HashMap<String, Option<String>> = plan
        .domains
        .iter()
        .map(|row| {
            (
                row.domain_key.clone(),
                row.parent_id.as_ref().map(|parent_id| {
                    plan.domains
                        .iter()
                        .find(|row| &row.domain_id == parent_id)
                        .unwrap()
                        .domain_key
                        .clone()
                }),
            )
        })
        .collect();
    // No cycles may remain.
    for key in parent_by_key.keys() {
        let mut current = key.clone();
        let mut seen = BTreeSet::new();
        while let Some(Some(parent)) = parent_by_key.get(&current) {
            assert!(seen.insert(current.clone()), "cycle at {key}");
            current = parent.clone();
        }
    }
    // Depth ordering: parents come before children.
    for (index, row) in plan.domains.iter().enumerate() {
        if let Some(parent_id) = &row.parent_id {
            let parent_index = plan
                .domains
                .iter()
                .position(|candidate| &candidate.domain_id == parent_id)
                .unwrap();
            assert!(parent_index < index);
        }
    }
    let plan_again = normalize_document(&document, &payload, &meta, limits).unwrap();
    assert_eq!(plan.facts[0].fact_id, plan_again.facts[0].fact_id);
    for (a, b) in plan.domains.iter().zip(plan_again.domains.iter()) {
        assert_eq!(a.domain_id, b.domain_id);
    }
}

#[tokio::test]
async fn domain_upsert_preserves_fields_and_rejects_db_aware_cycles() {
    let response1 = json!({
        "facts": [{
            "text": "Первый факт про хранилище.",
            "source_indices": [0],
            "domains": [
                {"name": "Хранилище", "parent": "Инженерия", "description": "desc1"},
                {"name": "Инженерия", "parent": "Команда", "description": "eng"}
            ]
        }],
        "relations": []
    })
    .to_string();
    let response2 = json!({
        "facts": [{
            "text": "Второй факт без parent и description.",
            "source_indices": [0],
            "domains": [{"name": "Хранилище"}, {"name": "Инженерия"}]
        }],
        "relations": []
    })
    .to_string();
    let response3 = json!({
        "facts": [{
            "text": "Третий факт меняет parent и description.",
            "source_indices": [0],
            "domains": [
                {"name": "Хранилище", "parent": "Релизы", "description": "desc2"},
                {"name": "Релизы", "parent": "Архив", "description": "rel"}
            ]
        }],
        "relations": []
    })
    .to_string();
    let response4 = json!({
        "facts": [{
            "text": "Четвертый факт пытается создать циклы.",
            "source_indices": [0],
            "domains": [
                {"name": "Релизы", "parent": "Хранилище"},
                {"name": "Архив", "parent": "Хранилище"},
                {"name": "Новое", "parent": "Инженерия"}
            ]
        }],
        "relations": []
    })
    .to_string();
    let mock = spawn_mock(vec![response1, response2, response3, response4]).await;
    let env = TestEnv::create("domain-preserve", &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;

    // Batch 1: create hierarchy Хранилище -> Инженерия -> Команда with descriptions.
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest batch 1");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        3
    );
    let storage1 = fetch_domain(&env.pool, "хранилище").await;
    let eng1 = fetch_domain(&env.pool, "инженерия").await;
    let cmd1 = fetch_domain(&env.pool, "команда").await;
    assert_eq!(storage1.1.as_deref(), Some(eng1.0.as_str()));
    assert_eq!(storage1.2.as_deref(), Some("desc1"));
    assert_eq!(eng1.1.as_deref(), Some(cmd1.0.as_str()));
    assert_eq!(eng1.2.as_deref(), Some("eng"));
    assert!(cmd1.1.is_none());

    // Batch 2: same domains without parent/description -> all stored fields
    // (including created_at) must be preserved, no duplicates.
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(20, 20))
        .await
        .expect("ingest batch 2");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        3
    );
    let storage2 = fetch_domain(&env.pool, "хранилище").await;
    let eng2 = fetch_domain(&env.pool, "инженерия").await;
    let cmd2 = fetch_domain(&env.pool, "команда").await;
    assert_eq!(storage2.0, storage1.0);
    assert_eq!(storage2.1, storage1.1);
    assert_eq!(storage2.2, storage1.2);
    assert_eq!(
        storage2.3, storage1.3,
        "created_at must not change on upsert"
    );
    assert_eq!(eng2.0, eng1.0);
    assert_eq!(eng2.1, eng1.1);
    assert_eq!(eng2.2, eng1.2);
    assert_eq!(eng2.3, eng1.3, "auto/root row created_at preserved");
    assert_eq!(cmd2.1, cmd1.1);
    assert_eq!(cmd2.2, cmd1.2);
    assert_eq!(cmd2.3, cmd1.3, "auto-added parent row preserved");

    // Batch 3: explicit new parent/description updates them; created_at stays.
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(40, 20))
        .await
        .expect("ingest batch 3");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        5
    );
    let storage3 = fetch_domain(&env.pool, "хранилище").await;
    let releases3 = fetch_domain(&env.pool, "релизы").await;
    let archive3 = fetch_domain(&env.pool, "архив").await;
    let eng3 = fetch_domain(&env.pool, "инженерия").await;
    let cmd3 = fetch_domain(&env.pool, "команда").await;
    assert_eq!(storage3.1.as_deref(), Some(releases3.0.as_str()));
    assert_eq!(storage3.2.as_deref(), Some("desc2"));
    assert_eq!(
        storage3.3, storage1.3,
        "created_at preserved after explicit update"
    );
    assert_eq!(releases3.1.as_deref(), Some(archive3.0.as_str()));
    assert_eq!(releases3.2.as_deref(), Some("rel"));
    assert!(archive3.1.is_none());
    assert_eq!(eng3.1, eng1.1);
    assert_eq!(eng3.2, eng1.2);
    assert_eq!(eng3.3, eng1.3);
    assert_eq!(cmd3.3, cmd1.3);

    // Batch 4: attempts to introduce cycles through stored ancestors and to
    // re-parent an auto-added existing parent; existing hierarchy is preserved,
    // a new child of an existing domain gets the valid link.
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(60, 20))
        .await
        .expect("ingest batch 4");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        6
    );
    let storage4 = fetch_domain(&env.pool, "хранилище").await;
    let releases4 = fetch_domain(&env.pool, "релизы").await;
    let archive4 = fetch_domain(&env.pool, "архив").await;
    let eng4 = fetch_domain(&env.pool, "инженерия").await;
    let new4 = fetch_domain(&env.pool, "новое").await;
    assert_eq!(storage4.1.as_deref(), Some(releases4.0.as_str()));
    assert_eq!(storage4.2.as_deref(), Some("desc2"));
    assert_eq!(storage4.3, storage1.3);
    assert_eq!(
        releases4.1.as_deref(),
        Some(archive4.0.as_str()),
        "cycle attempt for Релизы must preserve existing parent Архив"
    );
    assert!(
        archive4.1.is_none(),
        "cycle attempt for Архив must keep NULL parent"
    );
    assert_eq!(
        eng4.1.as_deref(),
        Some(cmd3.0.as_str()),
        "existing auto-parent must not be overwritten"
    );
    assert_eq!(eng4.2.as_deref(), Some("eng"));
    assert_eq!(eng4.3, eng1.3);
    assert_eq!(new4.1.as_deref(), Some(eng4.0.as_str()));

    // Verify no cycle remains in the whole persisted project hierarchy.
    let pool_rows: Vec<(String, Option<String>)> = {
        let DbPool::Sqlite(sqlite) = &env.pool else {
            unreachable!()
        };
        sqlx::query_as(
            "SELECT domain_id, parent_id FROM knowledge_extractor_domains WHERE project_id = ?",
        )
        .bind(PROJECT_ID)
        .fetch_all(sqlite)
        .await
        .unwrap()
    };
    let parents: std::collections::HashMap<String, Option<String>> =
        pool_rows.into_iter().collect();
    for start in parents.keys() {
        let mut current = start.clone();
        let mut seen = BTreeSet::new();
        while let Some(Some(parent)) = parents.get(&current) {
            assert!(seen.insert(current.clone()), "cycle involving {start}");
            current = parent.clone();
        }
    }
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        4
    );
    assert_eq!(mock.count(), 4);
    env.close().await;
}

#[test]
fn db_aware_parent_validation_rejects_cycles_and_depth_over_existing_chain() {
    let payload = json!([
        {"event_id": "$e0", "sender_id": "alice", "chat_id": CHAT_ID, "origin_server_ts": 1000}
    ]);
    let meta = KnowledgeMeta {
        project_id: Some(PROJECT_ID.into()),
        chat_id: Some(CHAT_ID.into()),
        model: "m".into(),
        prompt_hash: "h".into(),
    };
    let limits = KnowledgeLimits {
        max_facts_per_batch: 50,
        max_domains_per_fact: 20,
        max_domains_per_batch: 100,
        max_relations_per_batch: 100,
    };
    let mut existing = ExistingDomainParents::new();
    existing.insert("a".into(), Some("b".into()));
    existing.insert("b".into(), Some("c".into()));
    existing.insert("c".into(), None);
    let doc = json!({
        "facts": [{
            "text": "Факт про цикл в БД.",
            "source_indices": [0],
            "domains": [
                {"name": "C", "parent": "A"},
                {"name": "D", "parent": "A"}
            ]
        }],
        "relations": []
    });
    let plan = normalize_document_with_existing(&doc, &payload, &meta, limits, &existing).unwrap();
    let c = plan
        .domains
        .iter()
        .find(|row| row.domain_key == "c")
        .unwrap();
    assert!(
        c.parent_id.is_none(),
        "new link C->A must be rejected (existing A->B->C), keeping old parent"
    );
    let d = plan
        .domains
        .iter()
        .find(|row| row.domain_key == "d")
        .unwrap();
    let a = plan
        .domains
        .iter()
        .find(|row| row.domain_key == "a")
        .unwrap();
    assert_eq!(d.parent_id.as_deref(), Some(a.domain_id.as_str()));

    // Existing chain d1..d9 (d9 is at depth 8): adding a child d10 would be
    // depth 9, so it is rejected; d9 itself at depth 8 would be allowed.
    let mut deep = ExistingDomainParents::new();
    deep.insert("d1".into(), None);
    for level in 2..=9 {
        deep.insert(format!("d{level}"), Some(format!("d{}", level - 1)));
    }
    let deep_doc = json!({
        "facts": [{
            "text": "Факт про глубину в БД.",
            "source_indices": [0],
            "domains": [{"name": "D10", "parent": "D9"}]
        }],
        "relations": []
    });
    let plan = normalize_document_with_existing(&deep_doc, &payload, &meta, limits, &deep).unwrap();
    let d10 = plan
        .domains
        .iter()
        .find(|row| row.domain_key == "d10")
        .unwrap();
    assert!(d10.parent_id.is_none(), "depth > 8 must be rejected safely");
}

const OVERRIDE_CONFIG: &str = r#"defaults:
  enabled: true
  model: null
  json_mode: null
  mode: batch
  batch: {max_messages: 20, max_window_seconds: 1800}
  min_text_length: 20
  priority: 50
  limits:
    max_facts_per_batch: 50
    max_domains_per_fact: 8
    max_domains_per_batch: 100
    max_relations_per_batch: 100
sources:
  ke-source:
    enabled: true
    chats:
      "!ke-pm:test":
        mode: per_message
        min_text_length: 5
      "!ke-batch:test":
        batch:
          max_messages: 5
          max_window_seconds: 1800
projects:
  project_ke:
    enabled: true
    priority: 10
  project_proj:
    enabled: true
    priority: 20
    min_text_length: 5
"#;

#[tokio::test]
async fn hook_condition_skips_unlinked_short_and_overrides_apply() {
    // Part A: default config skips chats without project_ids and short text.
    let mock = spawn_mock(vec![]).await;
    let env = TestEnv::create("hook-conditions", &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    env.add_chat("!ke-unlinked:test", None).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(
            SOURCE_ID,
            "live",
            &chat_events(
                "!ke-unlinked:test",
                "unlinked",
                1,
                "unlinked long message without any project binding",
            ),
        )
        .await
        .expect("ingest unlinked");
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0,
        "unlinked chat (empty project_ids) must not enqueue"
    );
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(
            SOURCE_ID,
            "live",
            &chat_events(CHAT_ID, "short", 1, "short text"),
        )
        .await
        .expect("ingest short");
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0,
        "short text below min_text_length must not enqueue"
    );
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(
            SOURCE_ID,
            "live",
            &chat_events(
                CHAT_ID,
                "long",
                1,
                "long linked message with enough characters for condition",
            ),
        )
        .await
        .expect("ingest long");
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1,
        "long linked message must enqueue"
    );
    assert!(!queue.run_once().await.unwrap(), "batch window not due yet");
    env.close().await;

    // Part B: per-source/chat/project overrides for mode/min_text_length/batch/priority.
    let plugins_dir = temp_plugins_with_config("overrides-plugin", OVERRIDE_CONFIG);
    let response = minimal_document("Факт для override теста.", "Домен");
    let mock2 = spawn_mock(vec![response.clone(), response.clone(), response.clone()]).await;
    let env2 = TestEnv::create_with(
        "overrides-env",
        &mock2.base_url,
        2,
        0,
        false,
        false,
        plugins_dir,
    )
    .await;
    env2.add_project("project_proj").await;
    env2.add_chat("!ke-pm:test", Some(PROJECT_ID)).await;
    env2.add_chat("!ke-batch:test", Some(PROJECT_ID)).await;
    env2.add_chat("!ke-proj:test", Some("project_proj")).await;
    let hooks2 = HookEngine::new(env2.pool.clone(), env2.config.hooks.clone());
    let (_loader2, queue2) = env2.install_and_wire(&hooks2).await;

    // Chat override mode=per_message + min_text_length=5 (default 20), project
    // override priority=10: two short messages become two tasks immediately.
    let pm_events = vec![
        normalized("$pm-0", "!ke-pm:test", "alice", "pm one", BASE_TS_MS),
        normalized("$pm-1", "!ke-pm:test", "bob", "pm two", BASE_TS_MS + 1_000),
    ];
    Ingestor::with_hooks(&env2.pool, hooks2.clone())
        .ingest(SOURCE_ID, "live", &pm_events)
        .await
        .expect("ingest pm");
    let DbPool::Sqlite(sqlite2) = &env2.pool else {
        unreachable!()
    };
    let pm_rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT COALESCE(mode, ''), priority FROM core_ai_tasks WHERE chat_id = '!ke-pm:test'",
    )
    .fetch_all(sqlite2)
    .await
    .unwrap();
    assert_eq!(
        pm_rows.len(),
        2,
        "mode=per_message override must make 2 tasks"
    );
    assert!(
        pm_rows
            .iter()
            .all(|(mode, priority)| mode == "per_message" && *priority == 10)
    );

    // Chat override batch.max_messages=5: five long messages flush immediately
    // (next_attempt_at is now, not created_at+1800s).
    let batch_custom = chat_events(
        "!ke-batch:test",
        "ke-batch",
        5,
        "batch override message with enough characters for min length",
    );
    Ingestor::with_hooks(&env2.pool, hooks2.clone())
        .ingest(SOURCE_ID, "live", &batch_custom)
        .await
        .expect("ingest batch override");
    let batch_row = sqlx::query(
        "SELECT payload, created_at, next_attempt_at, priority FROM core_ai_tasks WHERE chat_id = '!ke-batch:test'",
    )
    .fetch_one(sqlite2)
    .await
    .unwrap();
    let payload: Value = serde_json::from_str(&batch_row.get::<String, _>("payload")).unwrap();
    assert_eq!(payload.as_array().map(Vec::len), Some(5));
    assert_eq!(batch_row.get::<i64, _>("priority"), 10);
    let created = DateTime::parse_from_rfc3339(&batch_row.get::<String, _>("created_at"))
        .unwrap()
        .with_timezone(&chrono::Utc);
    let next = DateTime::parse_from_rfc3339(&batch_row.get::<String, _>("next_attempt_at"))
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert!(
        next.signed_duration_since(created) < chrono::Duration::seconds(60),
        "batch.max_messages=5 override must flush immediately: created={created} next={next}"
    );

    // Project override min_text_length=5 + priority=20: one short message in
    // project_proj passes the hook condition.
    Ingestor::with_hooks(&env2.pool, hooks2.clone())
        .ingest(
            SOURCE_ID,
            "live",
            &chat_events("!ke-proj:test", "ke-proj", 1, "proj short"),
        )
        .await
        .expect("ingest project override");
    let proj_row = sqlx::query(
        "SELECT priority, COALESCE(mode, '') AS mode FROM core_ai_tasks WHERE chat_id = '!ke-proj:test'",
    )
    .fetch_one(sqlite2)
    .await
    .unwrap();
    assert_eq!(proj_row.get::<i64, _>("priority"), 20);
    assert_eq!(proj_row.get::<String, _>("mode"), "batch");
    assert_eq!(
        scalar(&env2.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        4
    );

    // Drain the 2 per-message tasks and the flushed batch task (3 HTTP calls);
    // the single-message project batch remains pending until its window.
    for _ in 0..10 {
        if !queue2.run_once().await.unwrap() {
            break;
        }
    }
    assert_eq!(mock2.count(), 3);
    assert_eq!(
        scalar(
            &env2.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        3
    );
    assert_eq!(
        scalar(
            &env2.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'pending' AND chat_id = '!ke-proj:test'"
        )
        .await,
        1
    );
    env2.close().await;
}

#[tokio::test]
async fn partial_install_missing_tables_is_safe_for_stats_brief_and_tools() {
    let mock = spawn_mock(vec![valid_document()]).await;
    let env = TestEnv::create("partial-tables", &mock.base_url, 2, 0, false).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (loader, queue) = env.install_and_wire(&hooks).await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest");
    assert!(queue.run_once().await.unwrap());
    let registry = loader.tool_registry();
    let get_facts = registry.find("get_facts").expect("get_facts");
    let graph_neighbors = registry.find("graph_neighbors").expect("graph_neighbors");
    let brief_cfg = SessionToolsConfig::default();

    // Drop relations: plugin metadata still enabled, but active check must see
    // the incomplete schema and avoid stats SQL errors / fact brief claims.
    execute(&env.pool, "DROP TABLE knowledge_extractor_relations").await;
    let stats = tools::get_project_stats(
        &env.pool,
        GetProjectStatsParams {
            project_id: PROJECT_ID.into(),
            from: None,
            to: None,
        },
    )
    .await
    .expect("stats must not fail on partial plugin schema");
    assert_eq!(stats["totals"]["messages"], 20);
    let alice = stats["participants"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "alice")
        .unwrap();
    assert_eq!(alice["facts"], 0);
    assert_eq!(alice["decisions"], 0);
    assert_eq!(alice["tasks"], 0);
    let brief = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .expect("brief must not fail on partial plugin schema");
    assert!(
        !brief["brief_md"]
            .as_str()
            .unwrap()
            .contains("Диск заполнен")
    );
    assert!(
        get_facts
            .execute(&env.pool, &json!({"project_id": PROJECT_ID, "limit": 5}))
            .await
            .is_ok(),
        "get_facts still works when its facts/domains tables exist"
    );
    assert!(
        graph_neighbors
            .execute(
                &env.pool,
                &json!({"entity": "fact_missing", "project_id": PROJECT_ID, "depth": 1, "limit": 5}),
            )
            .await
            .is_err(),
        "graph_neighbors reports a tool error (no panic) when relations table is missing"
    );

    // Drop fact_domains + domains too: get_facts reports a tool error, while
    // stats/brief keep returning the base response without panicking.
    execute(&env.pool, "DROP TABLE knowledge_extractor_fact_domains").await;
    execute(&env.pool, "DROP TABLE knowledge_extractor_domains").await;
    assert!(
        get_facts
            .execute(&env.pool, &json!({"project_id": PROJECT_ID, "limit": 5}))
            .await
            .is_err()
    );
    let stats2 = tools::get_project_stats(
        &env.pool,
        GetProjectStatsParams {
            project_id: PROJECT_ID.into(),
            from: None,
            to: None,
        },
    )
    .await
    .expect("stats still safe with only facts table left");
    assert_eq!(stats2["totals"]["messages"], 20);
    let alice2 = stats2["participants"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "alice")
        .unwrap();
    assert_eq!(alice2["facts"], 0);
    let brief2 = project_brief(&env.pool, None, Some(PROJECT_ID), Some(2000), &brief_cfg)
        .await
        .expect("brief still safe with only facts table left");
    assert!(
        !brief2["brief_md"]
            .as_str()
            .unwrap()
            .contains("Диск заполнен")
    );
    env.close().await;
}

#[tokio::test]
async fn cache_hit_is_transactional_and_invalid_cache_retries_without_done_task() {
    let config = r#"defaults:
  enabled: true
  model: null
  json_mode: null
  mode: batch
  batch: {max_messages: 1, max_window_seconds: 1800}
  min_text_length: 5
  priority: 50
  limits:
    max_facts_per_batch: 50
    max_domains_per_fact: 8
    max_domains_per_batch: 100
    max_relations_per_batch: 100
"#;
    let plugins_dir = temp_plugins_with_config("cache-plugin", config);
    let response = minimal_document("Кэшируемый факт про кэш.", "Кэш");
    let mock = spawn_mock(vec![response.clone(), response]).await;
    let env =
        TestEnv::create_with("cache-hit", &mock.base_url, 2, 0, false, true, plugins_dir).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    let event = knowledge_hook_event("$ke-cache-0", "cacheable message text");

    // First execution stores the model response in core_ai_cache and rows.
    let outcomes = queue
        .handle_hook_event(
            PLUGIN_NAME,
            "preprocessors/hook/message.created.yaml",
            &event,
        )
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 1);
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 1);
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_cache").await,
        1
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_domains"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        2
    );

    // Valid cache hit: delete rows (keep cache + done task) and re-enqueue the
    // identical payload. Pipeline must rewrite rows from cache in the same TX
    // as task completion, without HTTP and without creating a new task row.
    for statement in [
        "DELETE FROM knowledge_extractor_fact_domains",
        "DELETE FROM knowledge_extractor_relations",
        "DELETE FROM knowledge_extractor_facts",
        "DELETE FROM knowledge_extractor_domains",
    ] {
        execute(&env.pool, statement).await;
    }
    let cached_outcomes = queue
        .handle_hook_event(
            PLUGIN_NAME,
            "preprocessors/hook/message.created.yaml",
            &event,
        )
        .await
        .unwrap();
    assert_eq!(cached_outcomes.len(), 1);
    assert!(cached_outcomes[0].cached);
    assert_eq!(mock.count(), 1, "valid cache hit must not call HTTP");
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        2
    );

    // Invalid cached response: remove rows and the done task so this is a
    // cache-only hit. Mapping failure must not leave a done task/partial rows;
    // the poisoned cache entry is invalidated so the next attempt calls HTTP.
    for statement in [
        "DELETE FROM knowledge_extractor_fact_domains",
        "DELETE FROM knowledge_extractor_relations",
        "DELETE FROM knowledge_extractor_facts",
        "DELETE FROM knowledge_extractor_domains",
        "DELETE FROM core_ai_tasks",
    ] {
        execute(&env.pool, statement).await;
    }
    let bad_response = json!({
        "facts": [{
            "text": "Кэшируемый факт про кэш.",
            "source_indices": [99]
        }],
        "relations": []
    })
    .to_string();
    let DbPool::Sqlite(sqlite) = &env.pool else {
        unreachable!()
    };
    sqlx::query("UPDATE core_ai_cache SET response = ?")
        .bind(bad_response)
        .execute(sqlite)
        .await
        .unwrap();
    let failed = queue
        .handle_hook_event(
            PLUGIN_NAME,
            "preprocessors/hook/message.created.yaml",
            &event,
        )
        .await;
    assert!(
        failed.is_err(),
        "invalid cached mapping must fail: {failed:?}"
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_tasks").await,
        0,
        "failed cache hit must not leave a done (or partial) task"
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM core_ai_cache").await,
        0,
        "poisoned cache entry must be invalidated"
    );
    for table in [
        "knowledge_extractor_facts",
        "knowledge_extractor_domains",
        "knowledge_extractor_fact_domains",
        "knowledge_extractor_relations",
    ] {
        assert_eq!(
            scalar(&env.pool, &format!("SELECT COUNT(*) FROM {table}")).await,
            0,
            "{table} must stay empty after failed cache hit"
        );
    }

    // Next attempt misses cache, calls the model and creates rows + done task.
    let retry = queue
        .handle_hook_event(
            PLUGIN_NAME,
            "preprocessors/hook/message.created.yaml",
            &event,
        )
        .await
        .unwrap();
    assert_eq!(retry.len(), 1);
    assert!(!retry[0].cached);
    assert!(queue.run_once().await.unwrap());
    assert_eq!(mock.count(), 2);
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_fact_domains"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        2
    );
    env.close().await;
}

#[cfg(feature = "graph")]
#[tokio::test]
async fn graph_projection_failure_is_best_effort_and_keeps_sql_relations() {
    let mock = spawn_mock(vec![minimal_document("Факт для ошибки проекции.", "Граф")]).await;
    let env = TestEnv::create("graph-fail", &mock.base_url, 2, 0, true).await;
    let hooks = HookEngine::new(env.pool.clone(), env.config.hooks.clone());
    let (_loader, queue) = env.install_and_wire(&hooks).await;
    // Force the core graph projection to fail after the main SQL commit.
    execute(&env.pool, "DROP TABLE relations").await;
    Ingestor::with_hooks(&env.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &batch_events(0, 20))
        .await
        .expect("ingest");
    assert!(queue.run_once().await.unwrap());
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM core_ai_tasks WHERE status = 'done'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(&env.pool, "SELECT COUNT(*) FROM knowledge_extractor_facts").await,
        1
    );
    assert_eq!(
        scalar(
            &env.pool,
            "SELECT COUNT(*) FROM knowledge_extractor_relations"
        )
        .await,
        2
    );
    let output = logs();
    assert!(
        output.lines().any(|line| {
            line.contains("plugin=knowledge_extractor")
                && (line.contains("module=graph") || line.contains("module=\"graph\""))
                && line.contains("graph projection failed")
        }),
        "missing best-effort graph projection warning:\n{output}"
    );
    env.close().await;
}

async fn external_backend_knowledge_smoke(dialect: db::Dialect, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip knowledge_extractor integration for {dialect:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip knowledge_extractor integration for {dialect:?}: {env_name} is empty");
        return;
    }
    let mut config = AppConfig::default();
    config.db.driver = match dialect {
        db::Dialect::Postgres => "postgres".into(),
        db::Dialect::MySql => "mysql".into(),
        db::Dialect::Sqlite => unreachable!(),
    };
    let section = se_memory_core::config::DbUrlConfig {
        url_env: env_name.to_string(),
        pool: 2,
    };
    match dialect {
        db::Dialect::Postgres => config.db.postgres = Some(section),
        db::Dialect::MySql => config.db.mysql = Some(section),
        db::Dialect::Sqlite => unreachable!(),
    }
    let url_for_lookup = url.clone();
    let pool = db::init_with_env(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        &|name| (name == env_name).then(|| url_for_lookup.clone()),
    )
    .await
    .unwrap_or_else(|error| panic!("{dialect:?} connect/migrate failed: {error}"));
    assert_eq!(pool.dialect(), dialect);
    let descriptor = load_manifest(&repo_plugin_dir()).unwrap();
    let loader = PluginLoader::new(pool.clone(), None);
    if loader
        .list()
        .await
        .unwrap()
        .iter()
        .any(|info| info.name == PLUGIN_NAME)
    {
        loader.uninstall(&descriptor, true).await.ok();
    }
    loader
        .install(&descriptor, &config)
        .await
        .expect("install knowledge_extractor on external backend");
    let registry = loader.tool_registry();
    let facts = registry
        .find("get_facts")
        .unwrap()
        .execute(&pool, &json!({"project_id": "missing", "limit": 5}))
        .await
        .expect("get_facts query on external backend");
    assert_eq!(facts, json!([]));
    let neighbors = registry
        .find("graph_neighbors")
        .unwrap()
        .execute(&pool, &json!({"entity": "missing", "depth": 2, "limit": 5}))
        .await
        .expect("graph_neighbors recursive query on external backend");
    assert_eq!(neighbors, json!([]));
    loader
        .uninstall(&descriptor, false)
        .await
        .expect("uninstall knowledge_extractor on external backend");
    pool.close().await;
}

#[tokio::test]
async fn postgres_knowledge_extractor_smoke_env_gated() {
    external_backend_knowledge_smoke(db::Dialect::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_knowledge_extractor_smoke_env_gated() {
    external_backend_knowledge_smoke(db::Dialect::MySql, "SEMEMORY_TEST_MYSQL_URL").await;
}
