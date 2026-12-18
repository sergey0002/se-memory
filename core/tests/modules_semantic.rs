#![cfg(all(feature = "semantic", feature = "graph", feature = "mcp"))]
//! Task 24 acceptance tests: semantic normalization + hybrid FTS/vector RRF
//! (`semantic_search`), vector-enabled `session_recall`, SQL GraphStore
//! (`relations` + bounded traverse), schema/migration and feature wiring.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router as AxumRouter};
use se_memory_core::DbDriver;
use se_memory_core::config::{AppConfig, ConfigError, DbUrlConfig, SessionToolsConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::graph::{
    Edge, GraphError, GraphQuery, GraphStore, SqlGraphStore, TraverseDirection,
};
use se_memory_core::mcp::http::router_with_registry_session_tools_ai_and_semantic;
use se_memory_core::mcp::tools::{self, SemanticSearchParams};
use se_memory_core::new_ulid;
use se_memory_core::plugin_tools::PluginToolRegistry;
use se_memory_core::repo::{Chat, Event, Message, Repository, Source};
use se_memory_core::semantic::{
    self, SemanticError, SemanticRetriever, SemanticSearchRequest, SemanticVectorFilter,
    SemanticVectorHit,
};
use se_memory_core::session_mcp::{self, MIN_BUDGET_TOKENS, NoteInput, RecallRequest};
use se_memory_core::sessions::{CreateBinding, RegisterSession, SessionRegistry};
use se_memory_core::vectorizer::Vectorizer;
use serde_json::{Value, json};
use tower::ServiceExt;

const NOW: &str = "2026-12-18T00:00:00Z";
const BEARER: &str = "semantic-graph-test-bearer";
const SECRET: &str = "sk-semantic-secret-DO-NOT-LEAK";

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-modules24-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(&config, &migrations_dir())
        .await
        .expect("init sqlite test db")
}

fn sample_source() -> Source {
    Source {
        source_id: "src-1".into(),
        source_type: "matrix".into(),
        external_id: Some("matrix-hs".into()),
        display_name: Some("Semantic test source".into()),
        avatar_sha256: None,
        config: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn sample_chat(chat_id: &str) -> Chat {
    Chat {
        chat_id: chat_id.into(),
        source_id: "src-1".into(),
        external_id: Some(format!("!{chat_id}:example.org")),
        chat_type: "group".into(),
        title: Some(format!("Chat {chat_id}")),
        topic: None,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: Some(1_700_000_000_000),
        backfill_cursor: None,
        metadata: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

async fn seed_entities(pool: &DbPool) {
    let repo = Repository::new(pool);
    repo.upsert_source(&sample_source()).await.unwrap();
    for chat_id in ["chat-1", "chat-2", "chat-3"] {
        repo.upsert_chat(&sample_chat(chat_id)).await.unwrap();
    }
    for (project_id, name) in [("proj-1", "Project one"), ("proj-2", "Project two")] {
        pool.execute(&format!(
            "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) VALUES ('{project_id}', '{name}', 'Goal', 'active', NULL, '{NOW}', '{NOW}')"
        ))
        .await
        .unwrap();
    }
    for (project_id, chat_id) in [
        ("proj-1", "chat-1"),
        ("proj-1", "chat-2"),
        ("proj-2", "chat-3"),
    ] {
        pool.execute(&format!(
            "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{project_id}', '{chat_id}', 'primary', '{NOW}')"
        ))
        .await
        .unwrap();
    }
}

async fn insert_message(
    pool: &DbPool,
    event_id: &str,
    chat_id: &str,
    ts: i64,
    text: &str,
    project_id: Option<&str>,
    deleted: bool,
) {
    let repo = Repository::new(pool);
    let event = Event {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: None,
        event_type: "m.room.message".into(),
        origin_server_ts: ts,
        received_at: NOW.into(),
        provenance: "live".into(),
        json: "{}".into(),
    };
    let message = Message {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: None,
        origin_server_ts: ts,
        msg_type: "text".into(),
        text_body: Some(text.into()),
        reply_to_event_id: None,
        thread_root_id: None,
        is_edited: false,
        is_deleted: deleted,
        edit_ts: None,
        provenance: "live".into(),
        project_id: project_id.map(str::to_string),
        metadata: Some(json!({"role":"user","kind":"message"}).to_string()),
    };
    repo.insert_event_and_message(&event, &message)
        .await
        .expect("insert message");
}

async fn register_session(
    pool: &DbPool,
    external: &str,
    project_id: Option<&str>,
) -> (se_memory_core::sessions::AgentSession, String) {
    let registry = SessionRegistry::new(pool);
    let mut input = RegisterSession::new("claude_code", external);
    input.project_id = project_id.map(str::to_string);
    input.compact_threshold_tokens = Some(128_000);
    let session = registry.register(input).await.expect("register session");
    let binding = registry
        .create_binding(CreateBinding::new(&session.session_id, "http"))
        .await
        .expect("create binding");
    (session, binding.token)
}

// ---------------------------------------------------------------------------
// Deterministic embeddings + local axum mock
// ---------------------------------------------------------------------------

const DIM: usize = 24;

const CONCEPT_STEMS: &[&[&str]] = &[
    &["кош", "кот", "мяу", "питом", "мурл"], // 0 pets
    &["собак", "пес", "щен", "лае", "лая", "гавк", "прогул"], // 1 dogs
    &[
        "депло",
        "релиз",
        "выкат",
        "прод",
        "сервис",
        "сервер",
        "верси",
    ], // 2 deploy
    &["ошиб", "баг", "паден", "краш", "исправ", "почин", "упал"], // 3 bugs
    &[
        "автор",
        "логин",
        "токен",
        "парол",
        "вход",
        "аутент",
        "доступ",
    ], // 4 auth
    &[
        "миграц",
        "таблиц",
        "postgres",
        "sqlite",
        "субд",
        "базы",
        "баз",
        "схем",
    ], // 5 db
    &[
        "поиск",
        "ранжир",
        "индекс",
        "вектор",
        "эмбед",
        "гибрид",
        "bm25",
        "rrf",
    ], // 6 search
    &["граф", "связ", "ребр", "узел", "relations", "сосед"], // 7 graph
    &[
        "css",
        "верстк",
        "страниц",
        "форм",
        "кнопк",
        "интерфейс",
        "фронт",
        "дизайн",
        "ui",
    ], // 8 frontend
    &[
        "встреч",
        "созвон",
        "обсуд",
        "митинг",
        "планерк",
        "команд",
        "групп",
    ], // 9 meetings
    &["бэкап", "резерв", "восстанов", "снапшот", "dump", "копи"], // 10 backup
    &[
        "тест",
        "проверк",
        "assert",
        "ci",
        "сборк",
        "пайплайн",
        "покрыт",
    ], // 11 tests
    &["погод", "солн", "ветер", "дожд", "снег"], // 12 weather noise
    &["молок", "хлеб", "еда", "обед", "ужин"], // 13 food noise
];

fn deterministic_embedding(text: &str) -> Vec<f32> {
    let tokens = semantic::tokenize_normalized(text);
    let mut vector = vec![0.0f32; DIM];
    for token in &tokens {
        let mut matched = false;
        for (index, stems) in CONCEPT_STEMS.iter().enumerate() {
            if stems.iter().any(|stem| token.starts_with(stem)) {
                vector[index] += 1.0;
                matched = true;
            }
        }
        if !matched {
            let mut hash = 0u32;
            for byte in token.as_bytes() {
                hash = hash.wrapping_mul(31).wrapping_add(u32::from(*byte));
            }
            vector[14 + (hash as usize % (DIM - 14))] += 0.25;
        }
    }
    let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    if norm > 0.0 {
        for value in &mut vector {
            *value /= norm;
        }
    }
    vector
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
    body: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MockMode {
    Ok,
    Error500,
}

#[derive(Default)]
struct MockState {
    requests: Vec<RecordedRequest>,
    mode: Option<MockMode>,
}

#[derive(Clone)]
struct MockServer {
    base_url: String,
    state: Arc<Mutex<MockState>>,
    task: Arc<tokio::task::JoinHandle<()>>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockServer {
    fn set_mode(&self, mode: MockMode) {
        self.state.lock().unwrap().mode = Some(mode);
    }
    fn count(&self) -> usize {
        self.state.lock().unwrap().requests.len()
    }
}

async fn mock_embeddings_handler(
    State(state): State<Arc<Mutex<MockState>>>,
    uri: axum::http::Uri,
    Json(body): Json<Value>,
) -> Response {
    let mode = {
        let mut guard = state.lock().unwrap();
        guard.requests.push(RecordedRequest {
            path: uri.path().to_string(),
            body: body.clone(),
        });
        guard.mode.unwrap_or(MockMode::Ok)
    };
    if mode == MockMode::Error500 {
        return Response::builder()
            .status(500)
            .header("content-type", "application/json")
            .body(Body::from(format!(
                "{{\"error\":\"upstream exploded with {SECRET}\"}}"
            )))
            .unwrap();
    }
    let inputs: Vec<String> = match body.get("input") {
        Some(Value::String(text)) => vec![text.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    };
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(index, text)| {
            json!({
                "object": "embedding",
                "index": index,
                "embedding": deterministic_embedding(text),
            })
        })
        .collect();
    let raw = json!({
        "object": "list",
        "model": body.get("model").cloned().unwrap_or(Value::Null),
        "data": data,
    })
    .to_string();
    Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Body::from(raw))
        .unwrap()
}

async fn spawn_mock() -> MockServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockState::default()));
    let app = AxumRouter::new()
        .fallback(any(mock_embeddings_handler))
        .with_state(state.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockServer {
        base_url: format!("http://{addr}/v1"),
        state,
        task: Arc::new(task),
    }
}

fn vectorizer_config(mock: &MockServer) -> AppConfig {
    let mut config = AppConfig::default();
    config.ai.base_url = mock.base_url.clone();
    config.ai.enabled = false;
    config.modules.vectorizer = true;
    config.modules.semantic = true;
    config.vectorizer.backend = "auto".into();
    config.vectorizer.embedding_model = "mock-semantic".into();
    config.vectorizer.batch_size = 64;
    config
}

async fn build_vectorizer(pool: &DbPool, config: &AppConfig) -> Vectorizer {
    Vectorizer::from_config(pool.clone(), config, &|_| Some(SECRET.to_string()))
        .expect("build vectorizer from mock config")
}

// ---------------------------------------------------------------------------
// MCP HTTP helpers (global bearer)
// ---------------------------------------------------------------------------

async fn parse_rpc_json(response: Response) -> Value {
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    if content_type.starts_with("application/json") {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}))
    } else {
        let text = String::from_utf8_lossy(&bytes);
        text.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(str::trim)
            .find(|line| !line.is_empty() && line.starts_with('{'))
            .and_then(|data| serde_json::from_str(data).ok())
            .unwrap_or_else(|| json!({}))
    }
}

async fn mcp_call(
    pool: &DbPool,
    retriever: Option<Arc<dyn SemanticRetriever>>,
    tool: &str,
    arguments: Value,
) -> Value {
    let app = router_with_registry_session_tools_ai_and_semantic(
        Arc::new(pool.clone()),
        BEARER,
        PluginToolRegistry::new(),
        SessionToolsConfig::default(),
        None,
        retriever,
    );
    let request = |body: Value, sid: Option<&str>| {
        let mut builder = Request::builder()
            .method("POST")
            .uri("http://127.0.0.1/mcp")
            .header("host", "127.0.0.1")
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("authorization", format!("Bearer {BEARER}"));
        if let Some(sid) = sid {
            builder = builder.header("mcp-session-id", sid);
        }
        builder.body(Body::from(body.to_string())).unwrap()
    };
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "modules-semantic-test", "version": "0.1.0"}
        }
    });
    let response = app.clone().oneshot(request(init, None)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let sid = response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let _ = parse_rpc_json(response).await;
    let ack = app
        .clone()
        .oneshot(request(
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            sid.as_deref(),
        ))
        .await
        .unwrap();
    assert!(ack.status().is_success());
    let call = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": tool, "arguments": arguments}
    });
    let response = app
        .clone()
        .oneshot(request(call, sid.as_deref()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = parse_rpc_json(response).await;
    let text = body["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("tool {tool} returned non-text: {body}"));
    if body["result"]["isError"] == true {
        return json!({"__error": text});
    }
    serde_json::from_str(text).unwrap_or_else(|_| json!({"__raw": text}))
}

struct FailingRetriever;

#[async_trait]
impl SemanticRetriever for FailingRetriever {
    fn model(&self) -> &str {
        "failing"
    }
    async fn retrieve(
        &self,
        _normalized_query: &str,
        _k: usize,
        _filter: SemanticVectorFilter,
    ) -> Result<Vec<SemanticVectorHit>, String> {
        Err("embedding endpoint unavailable".to_string())
    }
}

// ---------------------------------------------------------------------------
// Semantic: FTS fallback, filters, validation, MCP registration
// ---------------------------------------------------------------------------

#[tokio::test]
async fn semantic_fts_fallback_filters_compaction_validation_and_mcp_tool() {
    let dir = temp_dir("semantic-fts");
    let pool = fresh_pool(&dir).await;
    seed_entities(&pool).await;
    let base = 1_700_000_000_000i64;
    insert_message(
        &pool,
        "ev-bug",
        "chat-1",
        base,
        "После релиза API упал: критическая ошибка в обработчике платежей",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-other",
        "chat-3",
        base + 1,
        "Ошибка авторизации: токен доступа истёк",
        Some("proj-2"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-deleted",
        "chat-1",
        base + 2,
        "Ошибка удалённого сообщения",
        Some("proj-1"),
        true,
    )
    .await;
    insert_message(
        &pool,
        "ev-yolka",
        "chat-2",
        base + 3,
        "Ёлка растёт в лесу",
        Some("proj-1"),
        false,
    )
    .await;
    // Multi-project chat message with NULL denormalized messages.project_id:
    // scope must be resolved through project_chats.
    insert_message(
        &pool,
        "ev-null-project",
        "chat-1",
        base + 5,
        "Ошибка в сообщении без project_id",
        None,
        false,
    )
    .await;
    let long_text = format!("Ошибка {} end-marker", "оченьдлинныйтекст ".repeat(300));
    insert_message(
        &pool,
        "ev-long",
        "chat-2",
        base + 4,
        &long_text,
        Some("proj-1"),
        false,
    )
    .await;
    for i in 0..25 {
        insert_message(
            &pool,
            &format!("ev-fill-{i:02}"),
            "chat-2",
            base + 10 + i,
            &format!("заполнитель keyword-{i:02}"),
            Some("proj-1"),
            false,
        )
        .await;
    }

    // Vectors disabled/unavailable: FTS-only fallback, never an error.
    let resp = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "критическая ошибка".into(),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(resp["mode"], "fts_fallback");
    assert_eq!(resp["vector_fallback"], true);
    assert_eq!(resp["fallback_reason"], "vector_unavailable");
    let hits = resp["hits"].as_array().unwrap();
    assert!(hits.iter().any(|hit| hit["event_id"] == "ev-bug"), "{resp}");
    assert!(hits.iter().all(|hit| hit["event_id"] != "ev-deleted"));
    assert!(hits.iter().all(|hit| hit["chat_id"] == "chat-1"));
    assert_eq!(hits[0]["source"], "fts");
    assert!(hits[0]["fts_rank"].as_u64().is_some());
    assert!(hits[0]["snippet"].as_str().unwrap().chars().count() <= 240);

    // Compact snippet on a huge message (never full text).
    let long_resp = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            chat_id: Some("chat-2".into()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    let long_hit = long_resp["hits"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hit| hit["event_id"] == "ev-long")
        .expect("long hit");
    assert!(long_hit["snippet"].as_str().unwrap().chars().count() <= 240);
    assert!(!long_resp.to_string().contains("end-marker"));

    // Project/chat filters and deleted exclusion.
    let filtered = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            project_id: Some("proj-2".into()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    let ids: Vec<&str> = filtered["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| hit["event_id"].as_str())
        .collect();
    assert_eq!(ids, vec!["ev-other"]);
    // Message with messages.project_id=NULL in a project chat is still found
    // by the authoritative project_chats filter.
    let proj1_nulls = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            project_id: Some("proj-1".into()),
            k: Some(10),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    let proj1_ids: Vec<&str> = proj1_nulls["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| hit["event_id"].as_str())
        .collect();
    assert!(proj1_ids.contains(&"ev-null-project"), "{proj1_nulls}");
    assert!(!proj1_ids.contains(&"ev-other"));
    // Link a chat to two projects and verify the NULL project_id message is
    // visible through both project filters.
    Repository::new(&pool)
        .upsert_chat(&sample_chat("chat-4"))
        .await
        .unwrap();
    for pid in ["proj-1", "proj-2"] {
        pool.execute(&format!(
            "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{pid}', 'chat-4', 'primary', '{NOW}')"
        ))
        .await
        .unwrap();
    }
    insert_message(
        &pool,
        "ev-multi",
        "chat-4",
        base + 6,
        "Ошибка многопроектного чата",
        None,
        false,
    )
    .await;
    for pid in ["proj-1", "proj-2"] {
        let multi = semantic::semantic_search(
            &pool,
            &SemanticSearchRequest {
                query: "ошибка".into(),
                project_id: Some(pid.into()),
                k: Some(20),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        assert!(
            multi["hits"]
                .as_array()
                .unwrap()
                .iter()
                .any(|hit| hit["event_id"] == "ev-multi"),
            "project {pid}: {multi}"
        );
    }
    let by_chat = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            chat_id: Some("chat-2".into()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        by_chat["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["event_id"] == "ev-long")
    );
    let missing_project = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            project_id: Some("missing".into()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(missing_project["hits"].as_array().unwrap().is_empty());

    // Normalization + original-query fallback for yo/case folding.
    let yolka = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "Ёлка".into(),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(yolka["normalized_query"], "елка");
    assert!(
        yolka["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["event_id"] == "ev-yolka"),
        "{yolka}"
    );
    // FTS-only fallback for stored `ё` vs normalized query `е` (single token
    // and multi-token combinations).
    for query in ["елка", "елка растет"] {
        let found = semantic::semantic_search(
            &pool,
            &SemanticSearchRequest {
                query: query.into(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        assert!(
            found["hits"]
                .as_array()
                .unwrap()
                .iter()
                .any(|hit| hit["event_id"] == "ev-yolka"),
            "query {query}: {found}"
        );
    }

    // k clamp 1..20.
    let clamped = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "заполнитель".into(),
            k: Some(999),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(clamped["k"], 20);
    assert_eq!(clamped["hits"].as_array().unwrap().len(), 20);
    let min_k = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "заполнитель".into(),
            k: Some(0),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(min_k["k"], 1);
    assert_eq!(min_k["hits"].as_array().unwrap().len(), 1);

    // Empty/invalid queries and empty filters are typed validation errors.
    for query in ["", "   ", "!!!"] {
        let err = semantic::semantic_search(
            &pool,
            &SemanticSearchRequest {
                query: query.into(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SemanticError::InvalidParams(_)));
    }
    let err = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            project_id: Some(" ".into()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SemanticError::InvalidParams(_)));

    // No data: FTS fallback with an empty hit list.
    let empty = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "совершенно-несуществующее-слово".into(),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(empty["mode"], "fts_fallback");
    assert!(empty["hits"].as_array().unwrap().is_empty());

    // Failing vector retriever degrades to FTS, not an error.
    let failing = FailingRetriever;
    let degraded = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "критическая ошибка".into(),
            ..Default::default()
        },
        Some(&failing),
    )
    .await
    .unwrap();
    assert_eq!(degraded["mode"], "fts_fallback");
    assert_eq!(degraded["vector_fallback"], true);
    assert!(
        degraded["fallback_reason"]
            .as_str()
            .unwrap()
            .contains("provider_error")
    );
    assert!(
        degraded["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["event_id"] == "ev-bug")
    );

    // Explicit use_vectors=false with a retriever still uses FTS fallback.
    let disabled = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "критическая ошибка".into(),
            use_vectors: Some(false),
            ..Default::default()
        },
        Some(&failing),
    )
    .await
    .unwrap();
    assert_eq!(disabled["mode"], "fts_fallback");
    assert_eq!(disabled["fallback_reason"], "vector_disabled");

    // MCP tool call through the real HTTP transport (FTS fallback path).
    let tool_resp = mcp_call(
        &pool,
        None,
        "semantic_search",
        json!({"query": "критическая ошибка", "k": 5}),
    )
    .await;
    assert_eq!(tool_resp["mode"], "fts_fallback");
    assert!(
        tool_resp["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["event_id"] == "ev-bug")
    );
    let err_resp = mcp_call(&pool, None, "semantic_search", json!({"query": ""})).await;
    assert!(err_resp.get("__error").is_some());

    // Direct tools API with params.
    let direct = tools::semantic_search(
        &pool,
        SemanticSearchParams {
            query: "критическая ошибка".into(),
            k: Some(50),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(direct["k"], 20);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Semantic: hybrid corpus with manual query annotation
// ---------------------------------------------------------------------------

const CORPUS: &[(&str, &str)] = &[
    (
        "doc-bug",
        "После релиза API упал: критическая ошибка в обработчике платежей",
    ),
    ("doc-cat", "Кошка спит на подоконнике и мяукает"),
    ("doc-dog", "Собака громко лает во дворе"),
    (
        "doc-auth",
        "Авторизация: токен доступа истёк, требуется повторный вход",
    ),
    ("doc-db", "Миграция таблиц PostgreSQL выполнена без потерь"),
    (
        "doc-search",
        "Гибридный поиск объединяет BM25 и векторный индекс через RRF",
    ),
    (
        "doc-graph",
        "Таблица relations хранит рёбра между узлами и связями",
    ),
    (
        "doc-front",
        "CSS вёрстка страницы настроена, элементы формы выровнены",
    ),
    (
        "doc-meet",
        "Встреча команды: обсудили сроки релиза и планёрку",
    ),
    (
        "doc-backup",
        "Сделан бэкап базы и снапшот перед обновлением",
    ),
    (
        "doc-tests",
        "Тесты собраны и проходят в CI, покрытие выросло",
    ),
    (
        "doc-deploy",
        "Деплой прошёл успешно, сервис работает на продакшене",
    ),
    ("doc-weather", "Погода сегодня солнечная, лёгкий ветер"),
    ("doc-food", "Купили молоко и хлеб на ужин"),
];

/// Manual annotation: (query, expected event_id). Six have exact lexical
/// overlap, ten are synonym/paraphrase queries that FTS cannot match token-wise
/// but the deterministic concept embeddings can.
const ANNOTATED_QUERIES: &[(&str, &str)] = &[
    ("как починить падение сервиса", "doc-bug"),
    ("домашний питомец мурлычет", "doc-cat"),
    ("щенок звонко гавкает", "doc-dog"),
    ("не пускает логин и пароль", "doc-auth"),
    ("переезд субд схемы", "doc-db"),
    ("ранжирование поиска", "doc-search"),
    ("соседние узлы графа связей", "doc-graph"),
    ("дизайн интерфейса фронтенда", "doc-front"),
    ("митинг рабочей группы", "doc-meet"),
    ("резервная копия данных", "doc-backup"),
    ("проверка сборки пайплайна", "doc-tests"),
    ("выкатка новой версии на прод", "doc-deploy"),
    ("критическая ошибка в обработчике платежей", "doc-bug"),
    ("токен доступа", "doc-auth"),
    ("relations рёбра графа", "doc-graph"),
    ("кошка мяукает", "doc-cat"),
];

#[tokio::test]
async fn semantic_hybrid_corpus_manual_annotation_and_rrf_metrics() {
    let dir = temp_dir("semantic-hybrid");
    let pool = fresh_pool(&dir).await;
    seed_entities(&pool).await;
    let mock = spawn_mock().await;
    let config = vectorizer_config(&mock);
    let vectorizer = build_vectorizer(&pool, &config).await;

    let base = 1_700_000_000_000i64;
    for (index, (event_id, text)) in CORPUS.iter().enumerate() {
        insert_message(
            &pool,
            event_id,
            "chat-1",
            base + index as i64 * 1000,
            text,
            Some("proj-1"),
            false,
        )
        .await;
    }
    let stats = vectorizer.process_pending(100).await.unwrap();
    assert_eq!(stats.processed, CORPUS.len());
    assert_eq!(stats.failed, 0);
    assert_eq!(
        vectorizer.store().count().await.unwrap(),
        CORPUS.len() as u64
    );
    // Document embedding call used the mock endpoint with the configured model.
    let requests = mock.state.lock().unwrap().requests.clone();
    assert_eq!(requests[0].path, "/v1/embeddings");
    assert_eq!(requests[0].body["model"], "mock-semantic");

    let mut fts_hits_at_3 = 0usize;
    let mut hybrid_hits_at_3 = 0usize;
    let mut hybrid_top1 = 0usize;
    let mut fts_top1 = 0usize;
    let mut synonymous_fts_missed_but_hybrid_hit = 0usize;
    for (query, expected) in ANNOTATED_QUERIES {
        let fts = semantic::semantic_search(
            &pool,
            &SemanticSearchRequest {
                query: (*query).into(),
                k: Some(3),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(fts["mode"], "fts_fallback");
        let fts_ids: Vec<&str> = fts["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hit| hit["event_id"].as_str())
            .collect();
        let fts_hit = fts_ids.contains(expected);
        if fts_hit {
            fts_hits_at_3 += 1;
        }
        if fts_ids.first().copied() == Some(*expected) {
            fts_top1 += 1;
        }

        let hybrid = semantic::semantic_search(
            &pool,
            &SemanticSearchRequest {
                query: (*query).into(),
                k: Some(3),
                ..Default::default()
            },
            Some(&vectorizer),
        )
        .await
        .unwrap();
        assert_eq!(hybrid["mode"], "hybrid", "query={query}: {hybrid}");
        assert_eq!(hybrid["vector_fallback"], false);
        let hybrid_ids: Vec<&str> = hybrid["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hit| hit["event_id"].as_str())
            .collect();
        let hybrid_hit = hybrid_ids.contains(expected);
        if hybrid_hit {
            hybrid_hits_at_3 += 1;
        }
        if hybrid_ids.first().copied() == Some(*expected) {
            hybrid_top1 += 1;
        }
        if !fts_hit && hybrid_hit {
            synonymous_fts_missed_but_hybrid_hit += 1;
        }
        assert!(
            hybrid_hit,
            "hybrid missed annotated query={query:?} expected={expected}: {hybrid}"
        );
        let first = &hybrid["hits"][0];
        assert!(first["score"].as_f64().unwrap() > 0.0);
        assert!(matches!(
            first["source"].as_str().unwrap(),
            "fts" | "vector" | "both"
        ));
    }
    let total = ANNOTATED_QUERIES.len();
    eprintln!(
        "semantic corpus metrics: total={total}, fts_hit@3={fts_hits_at_3}/{total}, hybrid_hit@3={hybrid_hits_at_3}/{total}, fts_top1={fts_top1}/{total}, hybrid_top1={hybrid_top1}/{total}, synonym_lifts={synonymous_fts_missed_but_hybrid_hit}"
    );
    assert!(
        hybrid_hits_at_3 >= fts_hits_at_3,
        "hybrid must be >= FTS: hybrid={hybrid_hits_at_3} fts={fts_hits_at_3}"
    );
    assert!(
        hybrid_hits_at_3 as f64 / total as f64 >= 0.9,
        "hybrid hit@3 too low: {hybrid_hits_at_3}/{total}"
    );
    assert!(
        synonymous_fts_missed_but_hybrid_hit >= 5,
        "expected vector retrieval to lift synonym queries, lifts={synonymous_fts_missed_but_hybrid_hit}"
    );
    assert!(
        mock.count() > ANNOTATED_QUERIES.len(),
        "expected one indexing batch plus query embeddings, got {}",
        mock.count()
    );

    // A synonym query that FTS cannot match returns the vector hit via RRF.
    let fts_only = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "домашний питомец мурлычет".into(),
            k: Some(3),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        fts_only["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["event_id"] != "doc-cat"),
        "{fts_only}"
    );
    let hybrid = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "домашний питомец мурлычет".into(),
            k: Some(3),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(hybrid["hits"][0]["event_id"], "doc-cat");
    assert_eq!(hybrid["hits"][0]["source"], "vector");
    assert_eq!(hybrid["hits"][0]["fts_rank"], Value::Null);
    assert_eq!(hybrid["hits"][0]["vector_rank"], 1);

    // Provider error degrades to FTS without leaking the endpoint secret.
    mock.set_mode(MockMode::Error500);
    let degraded = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "критическая ошибка обработчике".into(),
            k: Some(3),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(degraded["mode"], "fts_fallback");
    assert_eq!(degraded["vector_fallback"], true);
    assert!(
        degraded["fallback_reason"]
            .as_str()
            .unwrap()
            .contains("provider_error")
    );
    assert!(!degraded.to_string().contains(SECRET));
    assert!(
        degraded["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["event_id"] == "doc-bug"),
        "{degraded}"
    );
    mock.set_mode(MockMode::Ok);

    // MCP semantic_search with the attached vectorizer follows the hybrid path.
    let retriever: Arc<dyn SemanticRetriever> =
        Arc::new(Vectorizer::from_config(pool.clone(), &config, &|_| None).unwrap());
    let mcp_hybrid = mcp_call(
        &pool,
        Some(retriever),
        "semantic_search",
        json!({"query": "резервная копия данных", "k": 3, "project_id": "proj-1"}),
    )
    .await;
    assert_eq!(mcp_hybrid["mode"], "hybrid", "{mcp_hybrid}");
    assert_eq!(mcp_hybrid["hits"][0]["event_id"], "doc-backup");

    // Hybrid respects project/chat filters even when vector metadata lacks
    // project_id (scope enforced in SQL).
    insert_message(
        &pool,
        "doc-proj2-copy",
        "chat-3",
        base + 99_000,
        "Резервная копия данных другого проекта",
        Some("proj-2"),
        false,
    )
    .await;
    vectorizer.process_pending(10).await.unwrap();
    let proj1 = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "резервная копия данных".into(),
            project_id: Some("proj-1".into()),
            k: Some(5),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    let proj1_ids: Vec<&str> = proj1["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| hit["event_id"].as_str())
        .collect();
    assert!(proj1_ids.contains(&"doc-backup"));
    assert!(!proj1_ids.contains(&"doc-proj2-copy"));
    let proj2 = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "резервная копия данных".into(),
            project_id: Some("proj-2".into()),
            k: Some(5),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    let proj2_ids: Vec<&str> = proj2["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| hit["event_id"].as_str())
        .collect();
    assert!(proj2_ids.contains(&"doc-proj2-copy"));
    assert!(!proj2_ids.contains(&"doc-backup"));

    // Multi-project / NULL messages.project_id message is found by hybrid
    // project scope through project_chats/chat metadata even though its vector
    // metadata has project_id=NULL and the query is not a lexical FTS match.
    Repository::new(&pool)
        .upsert_chat(&sample_chat("chat-5"))
        .await
        .unwrap();
    pool.execute(&format!(
        "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('proj-1', 'chat-5', 'primary', '{NOW}')"
    ))
    .await
    .unwrap();
    insert_message(
        &pool,
        "doc-null-project",
        "chat-5",
        base + 100_000,
        "Бэкап и снапшот без project_id",
        None,
        false,
    )
    .await;
    vectorizer.process_pending(10).await.unwrap();
    let proj1_null = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "резервная копия данных".into(),
            project_id: Some("proj-1".into()),
            k: Some(5),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(proj1_null["mode"], "hybrid");
    let proj1_null_ids: Vec<&str> = proj1_null["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| hit["event_id"].as_str())
        .collect();
    assert!(proj1_null_ids.contains(&"doc-null-project"), "{proj1_null}");
    assert!(!proj1_null_ids.contains(&"doc-proj2-copy"));
    let proj2_null = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "резервная копия данных".into(),
            project_id: Some("proj-2".into()),
            k: Some(5),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert!(
        proj2_null["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["event_id"] != "doc-null-project"),
        "{proj2_null}"
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn semantic_empty_index_user_is_not_reported_as_hybrid() {
    let dir = temp_dir("semantic-empty-index");
    let pool = fresh_pool(&dir).await;
    seed_entities(&pool).await;
    let mock = spawn_mock().await;
    let config = vectorizer_config(&mock);
    let vectorizer = build_vectorizer(&pool, &config).await;
    let base = 1_700_000_000_000i64;
    insert_message(
        &pool,
        "ev-empty-idx",
        "chat-1",
        base,
        "Ошибка при пустом векторном индексе",
        Some("proj-1"),
        false,
    )
    .await;
    // No process_pending: the vector store has zero rows.
    let resp = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(resp["mode"], "fts_fallback", "{resp}");
    assert_eq!(resp["vector_fallback"], true);
    assert_eq!(resp["fallback_reason"], "empty_index", "{resp}");
    assert!(
        resp["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["event_id"] == "ev-empty-idx")
    );
    assert_eq!(
        mock.count(),
        0,
        "empty index must not call the embeddings endpoint"
    );

    // session_recall uses the same empty-index marker.
    let (session, token) = register_session(&pool, "sess-empty-index", Some("proj-1")).await;
    let scope = SessionRegistry::new(&pool)
        .authenticate_token(&token)
        .await
        .unwrap();
    insert_message(
        &pool,
        "ev-session-empty-idx",
        &session.chat_id,
        base + 1000,
        "Ошибка в пустом индексе сессии",
        Some("proj-1"),
        false,
    )
    .await;
    let recall = session_mcp::session_recall_with_retriever(
        &pool,
        &scope,
        RecallRequest {
            query: "ошибка".into(),
            use_vectors: Some(true),
            ..Default::default()
        },
        &SessionToolsConfig::default(),
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(recall["vector_mode"], "fts_fallback", "{recall}");
    assert_eq!(recall["vector_fallback"], true);
    assert_eq!(recall["vector_fallback_reason"], "empty_index");
    assert!(
        recall["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["event_id"] == "ev-session-empty-idx")
    );

    // Non-empty index but no in-scope vector candidates -> no_vector_hits.
    vectorizer.process_pending(100).await.unwrap();
    let missing_project = semantic::semantic_search(
        &pool,
        &SemanticSearchRequest {
            query: "ошибка".into(),
            project_id: Some("missing".into()),
            ..Default::default()
        },
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(missing_project["mode"], "fts_fallback");
    assert_eq!(missing_project["fallback_reason"], "no_vector_hits");

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// session_recall integration (task 20 + 24)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn session_recall_vector_enabled_preserves_scope_budget_and_falls_back() {
    let dir = temp_dir("session-vector");
    let pool = fresh_pool(&dir).await;
    seed_entities(&pool).await;
    let mock = spawn_mock().await;
    let config = vectorizer_config(&mock);
    let vectorizer = build_vectorizer(&pool, &config).await;
    let (session_a, token_a) = register_session(&pool, "sess-vec-a", Some("proj-1")).await;
    let (session_b, _token_b) = register_session(&pool, "sess-vec-b", Some("proj-2")).await;
    let scope_a = SessionRegistry::new(&pool)
        .authenticate_token(&token_a)
        .await
        .unwrap();
    let base = 1_700_000_000_000i64;
    insert_message(
        &pool,
        "ev-a-bug",
        &session_a.chat_id,
        base + 5000,
        "После релиза API упал: критическая ошибка в обработчике платежей",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-a-noise",
        &session_a.chat_id,
        base + 4000,
        "Погода сегодня солнечная и тёплая",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-a-duplicate",
        &session_a.chat_id,
        base + 3000,
        "После релиза API упал: критическая ошибка в обработчике платежей",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-a-pin",
        &session_a.chat_id,
        base,
        "Архитектурное решение по хранению relations",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-b-bug",
        &session_b.chat_id,
        base + 9000,
        "После релиза API упал: критическая ошибка в другом проекте",
        Some("proj-2"),
        false,
    )
    .await;
    let stats = vectorizer.process_pending(100).await.unwrap();
    assert_eq!(stats.processed, 5);

    session_mcp::session_note(
        &pool,
        &scope_a,
        NoteInput {
            text: "pinned architectural decision".into(),
            kind: "decision".into(),
            evidence_event_ids: Some(vec!["ev-a-pin".into()]),
            supersedes: None,
            pinned: Some(true),
            created_by: None,
        },
        &SessionToolsConfig::default(),
    )
    .await
    .unwrap();

    let cfg = SessionToolsConfig::default();
    let req = RecallRequest {
        query: "как починить падение сервиса".into(),
        budget_tokens: Some(1200),
        scope: Some("session".into()),
        use_vectors: Some(true),
        ..Default::default()
    };
    // FTS-only misses the synonym query; vectors lift the relevant event.
    let fts_only = session_mcp::session_recall(
        &pool,
        &scope_a,
        RecallRequest {
            use_vectors: Some(false),
            ..req.clone()
        },
        &cfg,
    )
    .await
    .unwrap();
    assert!(
        fts_only["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["event_id"] != "ev-a-bug"),
        "{fts_only}"
    );

    let hybrid = session_mcp::session_recall_with_retriever(
        &pool,
        &scope_a,
        req.clone(),
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(hybrid["vector_mode"], "hybrid", "{hybrid}");
    assert!(hybrid["vector_fallback"].is_null());
    assert!(hybrid["used_tokens"].as_u64().unwrap() <= 1200);
    let ids: Vec<&str> = hybrid["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["event_id"].as_str())
        .collect();
    assert!(ids.contains(&"ev-a-bug"), "{hybrid}");
    assert!(!ids.contains(&"ev-b-bug"), "session scope leaked: {hybrid}");
    assert!(ids.contains(&"ev-a-pin"), "pinned evidence kept: {hybrid}");
    // Diversity collapse still applies to duplicate snippets.
    assert!(
        hybrid["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["snippet"]
                .as_str()
                .is_some_and(|text| text.contains("similar duplicate(s) collapsed"))),
        "{hybrid}"
    );

    // Provider failure: FTS fallback with marker, still honours budget/scope.
    mock.set_mode(MockMode::Error500);
    let fallback = session_mcp::session_recall_with_retriever(
        &pool,
        &scope_a,
        RecallRequest {
            query: "критическая ошибка обработчике".into(),
            use_vectors: Some(true),
            ..req.clone()
        },
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(fallback["vector_mode"], "fts_fallback");
    assert_eq!(fallback["vector_fallback"], true);
    assert!(fallback["used_tokens"].as_u64().unwrap() <= 1200);
    let fallback_ids: Vec<&str> = fallback["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["event_id"].as_str())
        .collect();
    assert!(fallback_ids.contains(&"ev-a-bug"), "{fallback}");
    assert!(!fallback_ids.contains(&"ev-b-bug"));
    mock.set_mode(MockMode::Ok);
    assert_eq!(fallback["vector_fallback_reason"], "provider_error");

    // project_recall_with_retriever uses the same engine/scope and preserves
    // project boundaries; FTS-only misses the synonym query.
    let project_req = RecallRequest {
        query: "как починить падение сервиса".into(),
        budget_tokens: Some(1500),
        use_vectors: Some(true),
        ..Default::default()
    };
    let project_fts = session_mcp::project_recall(
        &pool,
        None,
        Some("proj-1"),
        RecallRequest {
            use_vectors: Some(false),
            ..project_req.clone()
        },
        &cfg,
    )
    .await
    .unwrap();
    assert!(
        project_fts["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["event_id"] != "ev-a-bug"),
        "{project_fts}"
    );
    let project_hybrid = session_mcp::project_recall_with_retriever(
        &pool,
        None,
        Some("proj-1"),
        project_req.clone(),
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(project_hybrid["vector_mode"], "hybrid", "{project_hybrid}");
    let project_ids: Vec<&str> = project_hybrid["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["event_id"].as_str())
        .collect();
    assert!(project_ids.contains(&"ev-a-bug"), "{project_hybrid}");
    assert!(!project_ids.contains(&"ev-b-bug"));
    assert_eq!(project_hybrid["project_id"], "proj-1");

    mock.set_mode(MockMode::Error500);
    let project_fallback = session_mcp::project_recall_with_retriever(
        &pool,
        None,
        Some("proj-1"),
        RecallRequest {
            query: "критическая ошибка платежей".into(),
            use_vectors: Some(true),
            budget_tokens: Some(1500),
            ..Default::default()
        },
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(project_fallback["vector_mode"], "fts_fallback");
    assert_eq!(project_fallback["vector_fallback"], true);
    assert_eq!(project_fallback["vector_fallback_reason"], "provider_error");
    assert!(
        project_fallback["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["event_id"] == "ev-a-bug")
    );
    mock.set_mode(MockMode::Ok);

    // MCP project_recall accepts use_vectors and uses the attached retriever.
    let mcp_retriever: Arc<dyn SemanticRetriever> =
        Arc::new(Vectorizer::from_config(pool.clone(), &config, &|_| None).unwrap());
    let mcp_project = mcp_call(
        &pool,
        Some(mcp_retriever),
        "project_recall",
        json!({
            "project_id": "proj-1",
            "query": "как починить падение сервиса",
            "budget_tokens": 1500,
            "use_vectors": true
        }),
    )
    .await;
    assert_eq!(mcp_project["vector_mode"], "hybrid", "{mcp_project}");
    assert!(
        mcp_project["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["event_id"] == "ev-a-bug"),
        "{mcp_project}"
    );

    // Missing retriever with use_vectors=true also degrades explicitly.
    let no_retriever = session_mcp::session_recall(
        &pool,
        &scope_a,
        RecallRequest {
            query: "критическая ошибка".into(),
            use_vectors: Some(true),
            ..req.clone()
        },
        &cfg,
    )
    .await
    .unwrap();
    assert_eq!(no_retriever["vector_mode"], "fts_fallback");
    assert_eq!(no_retriever["vector_fallback"], true);

    // Existing behavior without the flag stays untouched (no vector extras).
    let legacy = session_mcp::session_recall(
        &pool,
        &scope_a,
        RecallRequest {
            query: "критическая ошибка".into(),
            use_vectors: None,
            ..req.clone()
        },
        &cfg,
    )
    .await
    .unwrap();
    assert!(legacy.get("vector_mode").is_none());

    // Budget validation still applies with vectors.
    let small = session_mcp::session_recall_with_retriever(
        &pool,
        &scope_a,
        RecallRequest {
            query: "критическая ошибка".into(),
            budget_tokens: Some(MIN_BUDGET_TOKENS - 1),
            use_vectors: Some(true),
            ..req.clone()
        },
        &cfg,
        Some(&vectorizer),
    )
    .await;
    assert!(small.is_err());

    // Pinned evidence still wins for its exact lexical query with vectors on.
    let pinned = session_mcp::session_recall_with_retriever(
        &pool,
        &scope_a,
        RecallRequest {
            query: "архитектурное решение relations".into(),
            budget_tokens: Some(2000),
            use_vectors: Some(true),
            ..req
        },
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(pinned["vector_mode"], "hybrid");
    assert_eq!(pinned["items"][0]["event_id"], "ev-a-pin");

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn session_and_project_recall_vector_scope_not_crowded_by_foreign_neighbors() {
    let dir = temp_dir("session-vector-scope");
    let pool = fresh_pool(&dir).await;
    seed_entities(&pool).await;
    let mock = spawn_mock().await;
    let config = vectorizer_config(&mock);
    let vectorizer = build_vectorizer(&pool, &config).await;
    let (session, token) = register_session(&pool, "sess-scope-pool", Some("proj-1")).await;
    let scope = SessionRegistry::new(&pool)
        .authenticate_token(&token)
        .await
        .unwrap();
    let base = 1_700_000_000_000i64;

    // Foreign project/chat has 210 closer vectors (same concept vector as the
    // query); in-scope messages are farther but must still be found after
    // scope filtering/expansion instead of being crowded out by the first 200.
    for i in 0..210 {
        insert_message(
            &pool,
            &format!("ev-foreign-{i:03}"),
            "chat-3",
            base + i,
            "сервис падение починка",
            Some("proj-2"),
            false,
        )
        .await;
    }
    insert_message(
        &pool,
        "ev-scope-session",
        &session.chat_id,
        base + 1000,
        "критическая ошибка",
        Some("proj-1"),
        false,
    )
    .await;
    insert_message(
        &pool,
        "ev-scope-project",
        "chat-2",
        base + 2000,
        "критическая ошибка",
        Some("proj-1"),
        false,
    )
    .await;
    let stats = vectorizer.process_pending(500).await.unwrap();
    assert_eq!(stats.processed, 212);
    assert_eq!(vectorizer.store().count().await.unwrap(), 212);

    let cfg = SessionToolsConfig::default();
    let session_resp = session_mcp::session_recall_with_retriever(
        &pool,
        &scope,
        RecallRequest {
            query: "как починить падение сервиса".into(),
            budget_tokens: Some(3000),
            use_vectors: Some(true),
            ..Default::default()
        },
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(session_resp["vector_mode"], "hybrid", "{session_resp}");
    let session_ids: Vec<&str> = session_resp["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["event_id"].as_str())
        .collect();
    assert!(session_ids.contains(&"ev-scope-session"), "{session_resp}");
    assert!(
        session_ids.iter().all(|id| !id.starts_with("ev-foreign-")),
        "foreign vectors leaked: {session_resp}"
    );

    let project_resp = session_mcp::project_recall_with_retriever(
        &pool,
        None,
        Some("proj-1"),
        RecallRequest {
            query: "как починить падение сервиса".into(),
            budget_tokens: Some(3000),
            use_vectors: Some(true),
            ..Default::default()
        },
        &cfg,
        Some(&vectorizer),
    )
    .await
    .unwrap();
    assert_eq!(project_resp["vector_mode"], "hybrid", "{project_resp}");
    let project_ids: Vec<&str> = project_resp["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["event_id"].as_str())
        .collect();
    assert!(
        project_ids.contains(&"ev-scope-project") || project_ids.contains(&"ev-scope-session"),
        "{project_resp}"
    );
    assert!(
        project_ids.iter().all(|id| !id.starts_with("ev-foreign-")),
        "foreign vectors leaked: {project_resp}"
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// GraphStore over SQL relations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn graph_upsert_traverse_limits_filters_cycles_and_config() {
    let dir = temp_dir("graph");
    let pool = fresh_pool(&dir).await;
    let default_config = AppConfig::default();
    assert_eq!(default_config.graph.backend, "sql");
    assert_eq!(default_config.graph.max_depth, 4);
    assert_eq!(default_config.graph.max_width, 50);
    assert!(default_config.graph.enabled);
    assert!(default_config.validate().is_ok());
    let err = AppConfig::load_from_str("graph: {max_depth: 0}\n").unwrap_err();
    assert!(matches!(err, ConfigError::InvalidGraph(_)));
    let err = AppConfig::load_from_str("graph: {backend: ladybug}\n").unwrap_err();
    assert!(matches!(err, ConfigError::InvalidGraph(_)));
    let err = AppConfig::load_from_str("graph: {max_width: 0}\n").unwrap_err();
    assert!(matches!(err, ConfigError::InvalidGraph(_)));
    let cfg = AppConfig::load_from_str(
        "modules: {graph: true}\ngraph: {backend: sql, enabled: true, max_depth: 2, max_width: 2, max_nodes: 10, max_edges: 10}\n",
    )
    .unwrap();
    assert!(cfg.graph.is_enabled(&cfg.modules));
    let disabled = AppConfig::default();
    assert!(!disabled.graph.is_enabled(&disabled.modules));
    // from_config requires both modules.graph and graph.enabled.
    assert!(matches!(
        SqlGraphStore::from_config(pool.clone(), &disabled),
        Err(GraphError::Disabled(_))
    ));
    let mut graph_enabled_only = AppConfig::default();
    graph_enabled_only.modules.graph = true;
    graph_enabled_only.graph.enabled = false;
    assert!(matches!(
        SqlGraphStore::from_config(pool.clone(), &graph_enabled_only),
        Err(GraphError::Disabled(_))
    ));
    let mut graph_ok = AppConfig::default();
    graph_ok.modules.graph = true;
    graph_ok.graph.enabled = true;
    assert!(SqlGraphStore::from_config(pool.clone(), &graph_ok).is_ok());
    let mut wrong_backend = graph_ok.clone();
    wrong_backend.graph.backend = "ladybug".into();
    assert!(matches!(
        SqlGraphStore::from_config(pool.clone(), &wrong_backend),
        Err(GraphError::UnsupportedBackend(_))
    ));

    let store = SqlGraphStore::with_config(pool.clone(), cfg.graph.clone());
    let project = "proj-g";
    let add = |stype: &str, sid: &str, ttype: &str, tid: &str, rel: &str| {
        Edge::new(project, stype, sid, ttype, tid, rel)
    };
    // Fixture graph:
    // A -mentions-> B, A -supports-> C, A -mentions-> D, B -supports-> E,
    // E -mentions-> F, C -mentions-> A (cycle), D -depends_on-> B,
    // A -depends_on-> C (multi-edge A->C), X -mentions-> A (incoming),
    // B -mentions-> B (self-loop).
    for edge in [
        add("message", "a", "fact", "b", "mentions"),
        add("message", "a", "fact", "c", "supports"),
        add("message", "a", "domain", "d", "mentions"),
        add("fact", "b", "fact", "e", "supports"),
        add("fact", "e", "issue", "f", "mentions"),
        add("fact", "c", "message", "a", "mentions"),
        add("domain", "d", "fact", "b", "depends_on"),
        add("message", "a", "fact", "c", "depends_on"),
        add("message", "x", "message", "a", "mentions"),
        add("fact", "b", "fact", "b", "mentions"),
    ] {
        store.upsert_edge(edge).await.unwrap();
    }
    // Idempotent upsert: same natural key updates weight/evidence/metadata and
    // keeps relation_id/created_at; a second distinct relation is a multi-edge.
    let first = Edge::new(project, "message", "a", "fact", "b", "mentions")
        .with_weight(1.0)
        .with_evidence_event_id("ev-old")
        .with_metadata(json!({"confidence": 0.4}));
    store.upsert_edge(first).await.unwrap();
    let before = store
        .get_edge(project, "message", "a", "fact", "b", "mentions")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.weight, 1.0);
    let overwrite = Edge::new(project, "message", "a", "fact", "b", "mentions")
        .with_created_at("2030-01-01T00:00:00Z")
        .with_weight(2.5)
        .with_evidence_event_id("ev-new")
        .with_metadata(json!({"confidence": 0.9}));
    store.upsert_edge(overwrite).await.unwrap();
    let after = store
        .get_edge(project, "message", "a", "fact", "b", "mentions")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.relation_id, before.relation_id);
    assert_eq!(
        after.created_at, before.created_at,
        "created_at preserved on overwrite"
    );
    assert_ne!(after.updated_at, before.updated_at);
    assert_eq!(after.weight, 2.5);
    assert_eq!(after.evidence_event_id.as_deref(), Some("ev-new"));
    assert_eq!(after.metadata, Some(json!({"confidence": 0.9})));
    let count: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM relations WHERE project_id = '{project}'"
        ))
        .await
        .unwrap();
    assert_eq!(count, 10i64);
    // Multi-edge A->C has both relations stored independently.
    assert!(
        store
            .get_edge(project, "message", "a", "fact", "c", "depends_on")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_edge(project, "message", "a", "fact", "c", "supports")
            .await
            .unwrap()
            .is_some()
    );

    let node_id = |path: &se_memory_core::graph::GraphPath| {
        path.nodes
            .last()
            .map(|node| node.node_id.clone())
            .unwrap_or_default()
    };
    // Config max_depth=2 clamps a larger query; BFS order deterministic.
    let out = store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_direction(TraverseDirection::Out)
                .with_max_depth(50)
                .with_max_width(50),
        )
        .await
        .unwrap();
    // Config max_width=2 also clamps the query: only the first two sorted
    // neighbours of A are expanded, then the second hop finds B via D.
    let out_ids: Vec<String> = out.iter().map(&node_id).collect();
    assert_eq!(out_ids, vec!["c", "d", "b"]);
    assert!(out.iter().all(|path| path.edges.len() <= 2));
    assert!(out.iter().all(|path| path.nodes[0].node_id == "a"));
    // No cycles/self loops/repeated nodes inside a path.
    for path in &out {
        let mut seen = std::collections::HashSet::new();
        assert!(
            path.nodes
                .iter()
                .all(|node| seen.insert(node.node_id.clone()))
        );
    }
    // Deeper config reaches F (depth 3).
    let deep_store = SqlGraphStore::with_config(
        pool.clone(),
        se_memory_core::config::GraphConfig {
            max_depth: 4,
            max_width: 50,
            ..cfg.graph.clone()
        },
    );
    let deep = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_direction(TraverseDirection::Out)
                .with_max_width(50),
        )
        .await
        .unwrap();
    let deep_ids: Vec<String> = deep.iter().map(&node_id).collect();
    assert_eq!(deep_ids, vec!["c", "d", "b", "e", "f"]);
    let repeated = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_direction(TraverseDirection::Out)
                .with_max_width(50),
        )
        .await
        .unwrap();
    assert_eq!(deep, repeated, "traverse must be deterministic");

    // max_depth=1.
    let shallow = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_max_depth(1)
                .with_max_width(50),
        )
        .await
        .unwrap();
    assert_eq!(
        shallow.iter().map(&node_id).collect::<Vec<_>>(),
        vec!["c", "d", "b"]
    );
    // Incoming direction.
    let incoming = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_direction(TraverseDirection::In)
                .with_max_width(50),
        )
        .await
        .unwrap();
    assert_eq!(
        incoming.iter().map(&node_id).collect::<Vec<_>>(),
        vec!["c", "x"]
    );
    // Both direction includes incoming and outgoing, still terminates on cycle.
    let both = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_direction(TraverseDirection::Both)
                .with_max_depth(2)
                .with_max_width(50),
        )
        .await
        .unwrap();
    let both_ids: Vec<String> = both.iter().map(&node_id).collect();
    assert!(both_ids.contains(&"c".to_string()));
    assert!(both_ids.contains(&"b".to_string()));
    assert!(both_ids.contains(&"x".to_string()));
    assert!(both.iter().all(|path| path.edges.len() <= 2));
    assert_eq!(
        both.len(),
        both_ids
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
    );

    // Relation and target-node type filters.
    let supports = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_relation_types(vec!["supports".into()])
                .with_max_width(50),
        )
        .await
        .unwrap();
    assert_eq!(supports.iter().map(&node_id).collect::<Vec<_>>(), vec!["c"]);
    let facts_only = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_target_types(vec!["fact".into()])
                .with_max_depth(1)
                .with_max_width(50),
        )
        .await
        .unwrap();
    let facts_ids: Vec<String> = facts_only.iter().map(&node_id).collect();
    assert_eq!(facts_ids, vec!["c", "b"]);
    // Width limit selects deterministically sorted neighbours.
    let wide = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_max_depth(1)
                .with_max_width(1),
        )
        .await
        .unwrap();
    assert_eq!(wide.iter().map(&node_id).collect::<Vec<_>>(), vec!["c"]);
    // Node/edge caps.
    let nodes_capped = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_max_depth(1)
                .with_max_width(50)
                .with_max_nodes(3),
        )
        .await
        .unwrap();
    assert_eq!(
        nodes_capped.iter().map(&node_id).collect::<Vec<_>>(),
        vec!["c", "d"]
    );
    let edges_capped = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_max_depth(1)
                .with_max_width(50)
                .with_max_edges(2),
        )
        .await
        .unwrap();
    assert_eq!(
        edges_capped.iter().map(&node_id).collect::<Vec<_>>(),
        vec!["c", "d"]
    );

    // f64 weight survives SQLite/PG/MySQL round-trips (DOUBLE PRECISION).
    let weighted_path = deep_store
        .traverse(
            GraphQuery::new(project, "message", "a")
                .with_max_depth(1)
                .with_max_width(50),
        )
        .await
        .unwrap();
    assert!(weighted_path.iter().any(|path| {
        path.edges
            .iter()
            .any(|edge| edge.weight == 2.5 && edge.relation_type == "mentions")
    }));

    // Project isolation and literal parameter binding (SQL-injection shaped).
    store
        .upsert_edge(Edge::new(
            "proj-other",
            "message",
            "a",
            "fact",
            "z",
            "mentions",
        ))
        .await
        .unwrap();
    let other_project = deep_store
        .traverse(GraphQuery::new("proj-other", "message", "a").with_max_width(50))
        .await
        .unwrap();
    assert_eq!(
        other_project.iter().map(&node_id).collect::<Vec<_>>(),
        vec!["z"]
    );
    let injection = deep_store
        .traverse(GraphQuery::new("proj-g' OR '1'='1", "message", "a").with_max_width(50))
        .await
        .unwrap();
    assert!(injection.is_empty());

    // Validation errors.
    for query in [
        GraphQuery::new("", "message", "a"),
        GraphQuery::new(project, "", "a"),
        GraphQuery::new(project, "message", "a").with_max_depth(0),
        GraphQuery::new(project, "message", "a").with_max_width(0),
        GraphQuery::new(project, "message", "a").with_max_nodes(0),
        GraphQuery::new(project, "message", "a").with_max_edges(0),
        GraphQuery::new(project, "message", "a").with_relation_types(vec![]),
        GraphQuery::new(project, "message", "a").with_target_types(vec![]),
    ] {
        assert!(matches!(
            store.traverse(query).await,
            Err(GraphError::InvalidQuery(_))
        ));
    }
    assert!(matches!(
        store
            .upsert_edge(Edge::new(project, "message", "", "fact", "b", "mentions"))
            .await,
        Err(GraphError::InvalidEdge(_))
    ));
    assert!(matches!(
        store
            .upsert_edge(
                Edge::new(project, "message", "a", "fact", "b", "mentions")
                    .with_weight(f64::INFINITY)
            )
            .await,
        Err(GraphError::InvalidEdge(_))
    ));

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Schema expectations (9 migrations / 39 tables / relations)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn schema_relation_migration_and_repeat_migrate_is_noop() {
    let dir = temp_dir("schema");
    let pool = fresh_pool(&dir).await;
    let applied = db::migrate(&pool, &migrations_dir()).await.unwrap();
    assert!(applied.is_empty(), "already migrated by db::init");
    // Fresh DB applying migrations directly.
    let fresh_dir = temp_dir("schema-fresh");
    let mut cfg = AppConfig::default();
    cfg.db.driver = "sqlite".into();
    cfg.db.sqlite.path = fresh_dir.join("schema.db").to_string_lossy().into_owned();
    let fresh = db::connect_with_env(&cfg, &|_| None).await.unwrap();
    let applied = db::migrate(&fresh, &migrations_dir()).await.unwrap();
    assert_eq!(applied.len(), 9);
    assert_eq!(
        applied,
        [
            "0001_common_core_schema.sql",
            "0002_common_plugin_dependencies.sql",
            "0003_common_ai_queue_queue_fields.sql",
            "0004_common_ai_queue_locks.sql",
            "0005_common_session_memory.sql",
            "0006_common_embeddings.sql",
            "0007_common_relations.sql",
            "00000001_sqlite_messages_fts.sql",
            "00000002_sqlite_messages_fts_normalized.sql",
        ]
    );
    assert!(
        db::migrate(&fresh, &migrations_dir())
            .await
            .unwrap()
            .is_empty()
    );
    let DbPool::Sqlite(sqlite) = &fresh else {
        unreachable!()
    };
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('projects','sources','chats','participants','chat_participants','project_chats','project_sources','project_participants','events','messages','files','attachments','reactions','mentions','core_transactions','core_plugins','core_plugin_migrations','core_plugin_dependencies','core_ai_tasks','core_ai_active_dedup','core_ai_cache','core_backfill_jobs','core_hook_failures','core_appservices','core_send_txns','core_media_map','agent_sessions','session_bindings','compaction_events','session_state','session_notes','session_checkpoints','summary_nodes','session_leases','core_file_cursors','core_embedding_cache','core_embeddings','core_vector_index_meta','relations')",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(tables, 39);
    let columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('relations') WHERE name IN ('relation_id','project_id','source_type','source_id','target_type','target_id','relation_type','weight','evidence_event_id','metadata','created_at','updated_at')",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(columns, 12);
    let indexes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='index' AND tbl_name='relations' AND name IN ('idx_relations_src','idx_relations_tgt','idx_relations_evidence')",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(indexes, 3);

    fresh.close().await;
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&fresh_dir);
}

// ---------------------------------------------------------------------------
// Env-gated PostgreSQL/MySQL graph smoke
// ---------------------------------------------------------------------------

async fn external_graph_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip modules_semantic {driver:?} smoke: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip modules_semantic {driver:?} smoke: {env_name} is empty");
        return;
    }
    let mut config = AppConfig::default();
    config.db.driver = driver.as_str().into();
    let connection = DbUrlConfig {
        url_env: env_name.into(),
        pool: 2,
    };
    match driver {
        DbDriver::Postgres => config.db.postgres = Some(connection),
        DbDriver::Mysql => config.db.mysql = Some(connection),
        DbDriver::Sqlite => unreachable!(),
    }
    let pool = db::connect_with_env(&config, &|name| (name == env_name).then(|| url.clone()))
        .await
        .unwrap_or_else(|error| panic!("{driver:?} connect failed: {error}"));
    db::migrate(&pool, &migrations_dir())
        .await
        .unwrap_or_else(|error| panic!("{driver:?} migrate failed: {error}"));
    pool.fetch("SELECT COUNT(*) FROM relations")
        .await
        .unwrap_or_else(|error| panic!("{driver:?} missing relations table: {error}"));
    let store = SqlGraphStore::new(pool.clone());
    let project = format!("smoke-{}", new_ulid());
    store
        .upsert_edge(Edge::new(&project, "message", "a", "fact", "b", "mentions"))
        .await
        .unwrap_or_else(|error| panic!("{driver:?} upsert_edge failed: {error}"));
    store
        .upsert_edge(Edge::new(&project, "message", "a", "fact", "b", "mentions").with_weight(2.0))
        .await
        .unwrap_or_else(|error| panic!("{driver:?} upsert overwrite failed: {error}"));
    let paths = store
        .traverse(GraphQuery::new(&project, "message", "a").with_max_width(10))
        .await
        .unwrap_or_else(|error| panic!("{driver:?} traverse failed: {error}"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].nodes.len(), 2);
    assert_eq!(paths[0].edges[0].weight, 2.0);
    if let Err(error) = pool
        .execute(&format!(
            "DELETE FROM relations WHERE project_id = '{project}'"
        ))
        .await
    {
        eprintln!("warn: {driver:?} smoke cleanup failed: {error}");
    }
    pool.close().await;
}

#[tokio::test]
async fn postgres_graph_smoke_env_gated() {
    external_graph_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_graph_smoke_env_gated() {
    external_graph_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
