#![cfg(all(feature = "kv", feature = "vectorizer"))]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router};
use se_memory_core::config::{AppConfig, DbUrlConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::kv::{KvStore, RedbKvStore};
use se_memory_core::repo::{Chat, Event, Message, Participant, Repository, Source};
use se_memory_core::vectorizer::{
    OpenAiEmbeddingProvider, VectorFilter, Vectorizer, VectorizerError, register_vectorizer_hook,
};
#[cfg(feature = "vectorizer-sqlite")]
use se_memory_core::vectorizer::{SqliteVecStore, VectorStore};
use se_memory_core::{DbDriver, new_ulid};
use serde_json::{Value, json};

const SECRET_KEY: &str = "sk-vectorizer-test-secret-DO-NOT-LEAK";

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-modules23-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create test directory");
    path
}

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

fn sqlite_config(path: &Path) -> AppConfig {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = path.to_string_lossy().into_owned();
    config.modules.kv = true;
    config.modules.vectorizer = true;
    config.vectorizer.backend = "auto".into();
    config.vectorizer.embedding_model = "mock-a".into();
    config.vectorizer.poll_interval_ms = 20;
    config.vectorizer.batch_size = 32;
    config
}

// ---------------------------------------------------------------------------
// KV tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn kv_redb_crud_scan_namespaces_and_restart_persistence() {
    let dir = temp_dir("kv");
    let path = dir.join("nested/kv.redb");
    let store = RedbKvStore::open(&path).unwrap();
    assert_eq!(store.get("ai_cache", b"missing").await.unwrap(), None);
    assert!(!store.contains("ai_cache", b"k1").await.unwrap());

    store.put("ai_cache", b"k1", b"value-one").await.unwrap();
    store.put("ai_cache", b"k2", b"value-two").await.unwrap();
    store.put("ai_cache", b"k3", b"value-three").await.unwrap();
    store.put("dedup", b"k1", b"other-ns").await.unwrap();
    assert_eq!(
        store.get("ai_cache", b"k1").await.unwrap(),
        Some(b"value-one".to_vec())
    );
    assert_eq!(
        store.get("dedup", b"k1").await.unwrap(),
        Some(b"other-ns".to_vec())
    );
    assert!(store.contains("ai_cache", b"k2").await.unwrap());
    assert_eq!(
        store.scan("ai_cache", b"k").await.unwrap(),
        vec![
            (b"k1".to_vec(), b"value-one".to_vec()),
            (b"k2".to_vec(), b"value-two".to_vec()),
            (b"k3".to_vec(), b"value-three".to_vec()),
        ]
    );
    assert_eq!(
        store.scan("ai_cache", b"k2").await.unwrap(),
        vec![(b"k2".to_vec(), b"value-two".to_vec())]
    );
    assert!(store.delete("ai_cache", b"k2").await.unwrap());
    assert!(!store.delete("ai_cache", b"k2").await.unwrap());
    assert!(
        store
            .scan("ai_cache", b"k")
            .await
            .unwrap()
            .iter()
            .all(|(k, _)| k != b"k2")
    );

    // Persistence across close/reopen.
    drop(store);
    assert!(path.exists());
    let disk_size: u64 = std::fs::metadata(&path).unwrap().len();
    assert!(disk_size > 0);
    let reopened = RedbKvStore::open(&path).unwrap();
    assert_eq!(
        reopened.get("ai_cache", b"k1").await.unwrap(),
        Some(b"value-one".to_vec())
    );
    assert_eq!(
        reopened.get("ai_cache", b"k3").await.unwrap(),
        Some(b"value-three".to_vec())
    );
    assert_eq!(
        reopened.get("dedup", b"k1").await.unwrap(),
        Some(b"other-ns".to_vec())
    );
    assert_eq!(reopened.clear("ai_cache").await.unwrap(), 2);
    assert!(reopened.scan("ai_cache", b"").await.unwrap().is_empty());
    assert_eq!(
        reopened.get("dedup", b"k1").await.unwrap(),
        Some(b"other-ns".to_vec())
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn kv_config_defaults_and_validation() {
    let cfg = AppConfig::load_from_str("{}").unwrap();
    assert_eq!(cfg.kv.backend, "redb");
    assert_eq!(cfg.kv.path, "data/kv.redb");
    assert_eq!(cfg.vectorizer.backend, "auto");
    assert_eq!(cfg.vectorizer.embedding_model, "text-embedding-3-small");
    assert_eq!(cfg.vectorizer.max_text_chars, 8000);
    assert_eq!(cfg.vectorizer.cache_ttl_days, 30);
    assert!(cfg.validate().is_ok());
    let err = AppConfig::load_from_str("vectorizer: {max_text_chars: 0}\n").unwrap_err();
    assert!(matches!(
        err,
        se_memory_core::config::ConfigError::InvalidVectorizer(_)
    ));

    let err = AppConfig::load_from_str("kv: {backend: sled}\n").unwrap_err();
    assert!(matches!(
        err,
        se_memory_core::config::ConfigError::InvalidKv(_)
    ));
    let err = AppConfig::load_from_str("vectorizer: {backend: faiss}\n").unwrap_err();
    assert!(matches!(
        err,
        se_memory_core::config::ConfigError::InvalidVectorizer(_)
    ));
    let err = AppConfig::load_from_str("vectorizer: {backend: qdrant}\n").unwrap_err();
    assert!(matches!(
        err,
        se_memory_core::config::ConfigError::InvalidVectorizer(_)
    ));
    let ok = AppConfig::load_from_str(
        "vectorizer: {backend: qdrant, qdrant_url: \"http://127.0.0.1:6334\"}\n",
    )
    .unwrap();
    assert_eq!(ok.vectorizer.backend, "qdrant");
}

// ---------------------------------------------------------------------------
// sqlite-vec gate (audit A7)
// ---------------------------------------------------------------------------

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn sqlite_vec_gate_registers_every_pool_connection_and_survives_restart() {
    let dir = temp_dir("vec-gate");
    let db_path = dir.join("db.sqlite");
    let config = sqlite_config(&db_path);
    let pool = db::init_with_env(&config, &migrations_dir(), &|_| None)
        .await
        .unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite pool");
    };

    // Hold multiple simultaneous pooled connections; every one must have
    // sqlite-vec registered (auto_extension is process-wide and runs before
    // the pool opens connections).
    let mut c1 = sqlite.acquire().await.unwrap();
    let mut c2 = sqlite.acquire().await.unwrap();
    let mut c3 = sqlite.acquire().await.unwrap();
    for conn in [&mut c1, &mut c2, &mut c3] {
        let version: String = sqlx::query_scalar("SELECT vec_version()")
            .fetch_one(&mut **conn)
            .await
            .unwrap();
        assert!(
            version.starts_with('v'),
            "unexpected vec_version: {version}"
        );
    }
    drop(c1);
    drop(c2);
    drop(c3);

    // Concurrent pool queries really run in parallel across pooled connections.
    let p1 = sqlite.clone();
    let p2 = sqlite.clone();
    let p3 = sqlite.clone();
    let (v1, v2, v3) = tokio::join!(
        async move {
            sqlx::query_scalar::<_, String>("SELECT vec_version()")
                .fetch_one(&p1)
                .await
                .unwrap()
        },
        async move {
            sqlx::query_scalar::<_, String>("SELECT vec_version()")
                .fetch_one(&p2)
                .await
                .unwrap()
        },
        async move {
            sqlx::query_scalar::<_, String>("SELECT vec_version()")
                .fetch_one(&p3)
                .await
                .unwrap()
        }
    );
    for version in [v1, v2, v3] {
        assert!(
            version.starts_with('v'),
            "unexpected vec_version: {version}"
        );
    }

    let store = SqliteVecStore::new(pool.clone()).unwrap();
    store
        .upsert(
            "doc-a",
            &[1.0, 0.0, 0.0],
            json!({"embedding_model": "gate-model", "chat_id": "c1"}),
        )
        .await
        .unwrap();
    store
        .upsert(
            "doc-b",
            &[0.0, 1.0, 0.0],
            json!({"embedding_model": "gate-model", "chat_id": "c1"}),
        )
        .await
        .unwrap();
    store
        .upsert(
            "doc-c",
            &[0.0, 0.0, 1.0],
            json!({"embedding_model": "gate-model", "chat_id": "c2"}),
        )
        .await
        .unwrap();
    // Mixing models is rejected by the store itself.
    let err = store
        .upsert(
            "doc-d",
            &[1.0, 0.0, 0.0],
            json!({"embedding_model": "other-model"}),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, VectorizerError::ModelMismatch { .. }));

    let hits = store
        .knn(
            &[1.0, 0.0, 0.0],
            2,
            VectorFilter::new().with_embedding_model("gate-model"),
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].id, "doc-a");
    assert!(hits[0].score > 0.9, "score {}", hits[0].score);
    assert!(matches!(hits[1].id.as_str(), "doc-b" | "doc-c"));
    // Filter by metadata.
    let filtered = store
        .knn(
            &[1.0, 0.0, 0.0],
            2,
            VectorFilter::new()
                .with_embedding_model("gate-model")
                .with_chat_id("c2"),
        )
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, "doc-c");

    // Restart the pool: the vec0 virtual table lives in the SQLite file and
    // remains readable after close/reopen.
    drop(store);
    pool.close().await;
    let pool2 = db::init_with_env(&config, &migrations_dir(), &|_| None)
        .await
        .unwrap();
    let store2 = SqliteVecStore::new(pool2.clone()).unwrap();
    assert_eq!(store2.count().await.unwrap(), 3);
    let hits2 = store2
        .knn(
            &[0.0, 1.0, 0.0],
            2,
            VectorFilter::new().with_embedding_model("gate-model"),
        )
        .await
        .unwrap();
    assert_eq!(hits2[0].id, "doc-b");
    assert_eq!(hits2.len(), 2);
    pool2.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn filtered_knn_iterates_past_oversampling_window() {
    let dir = temp_dir("knn-filter");
    let config = sqlite_config(&dir.join("db.sqlite"));
    let pool = db::init_with_env(&config, &migrations_dir(), &|_| None)
        .await
        .unwrap();
    let store = SqliteVecStore::new(pool.clone()).unwrap();

    // 100 closer "noise" neighbors that do not match the filter, plus 2
    // relevant documents further away. A fixed k*8/64 window would miss them.
    for i in 0..100 {
        store
            .upsert(
                &format!("noise-{i:03}"),
                &[1.0, 0.0, 0.0],
                json!({
                    "embedding_model": "gate-model",
                    "chat_id": "noise",
                    "project_id": "other",
                    "entity_type": "message",
                }),
            )
            .await
            .unwrap();
    }
    store
        .upsert(
            "target-1",
            &[0.0, 1.0, 0.0],
            json!({
                "embedding_model": "gate-model",
                "chat_id": "target",
                "project_id": "p1",
                "entity_type": "message",
            }),
        )
        .await
        .unwrap();
    store
        .upsert(
            "target-2",
            &[0.0, 0.0, 1.0],
            json!({
                "embedding_model": "gate-model",
                "chat_id": "target",
                "project_id": "p1",
                "entity_type": "note",
            }),
        )
        .await
        .unwrap();
    assert_eq!(store.count().await.unwrap(), 102);

    let hits = store
        .knn(
            &[1.0, 0.0, 0.0],
            2,
            VectorFilter::new()
                .with_embedding_model("gate-model")
                .with_chat_id("target"),
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 2, "must expand past 100 non-matching neighbors");
    let ids: Vec<&str> = hits.iter().map(|hit| hit.id.as_str()).collect();
    assert!(
        ids.contains(&"target-1") && ids.contains(&"target-2"),
        "{ids:?}"
    );

    let typed = store
        .knn(
            &[1.0, 0.0, 0.0],
            1,
            VectorFilter::new()
                .with_embedding_model("gate-model")
                .with_project_id("p1")
                .with_chat_id("target"),
        )
        .await
        .unwrap();
    assert_eq!(typed.len(), 1);
    assert!(typed[0].id.starts_with("target-"));

    // A filter with no matching rows returns empty only after exact fallback.
    let none = store
        .knn(
            &[1.0, 0.0, 0.0],
            1,
            VectorFilter::new()
                .with_embedding_model("gate-model")
                .with_chat_id("does-not-exist"),
        )
        .await
        .unwrap();
    assert!(none.is_empty());
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Mock embeddings HTTP endpoint
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
    authorization: Option<String>,
    body: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MockMode {
    Ok,
    Error500,
    Delay(u64),
    /// Return HTTP 400 for any input containing "poison", normal response otherwise.
    RejectPoison,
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

    fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().unwrap().requests.clone()
    }
}

fn deterministic_embedding(text: &str) -> Vec<f32> {
    if text.contains("кот") {
        vec![1.0, 0.0, 0.0]
    } else if text.contains("собака") {
        vec![0.0, 1.0, 0.0]
    } else if text.contains("птица") {
        vec![0.0, 0.0, 1.0]
    } else {
        vec![0.5, 0.5, 0.0]
    }
}

async fn mock_embeddings_handler(
    State(state): State<Arc<Mutex<MockState>>>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let (mode, recorded_count) = {
        let mut guard = state.lock().unwrap();
        guard.requests.push(RecordedRequest {
            path: uri.path().to_string(),
            authorization: headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            body: body.clone(),
        });
        let mode = guard.mode.unwrap_or(MockMode::Ok);
        (mode, guard.requests.len())
    };
    let _ = recorded_count;
    if let MockMode::Delay(ms) = mode {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    if mode == MockMode::RejectPoison {
        let has_poison = match body.get("input") {
            Some(Value::String(text)) => text.contains("poison"),
            Some(Value::Array(items)) => items
                .iter()
                .any(|item| item.as_str().is_some_and(|text| text.contains("poison"))),
            _ => false,
        };
        if has_poison {
            return Response::builder()
                .status(400)
                .header("content-type", "application/json")
                .body(Body::from(format!(
                    "{{\"error\":\"rejected input {SECRET_KEY}\"}}"
                )))
                .unwrap();
        }
    }
    match mode {
        MockMode::Error500 => Response::builder()
            .status(500)
            .header("content-type", "application/json")
            .body(Body::from(format!(
                "{{\"error\":\"upstream exploded with {SECRET_KEY}\"}}"
            )))
            .unwrap(),
        MockMode::Ok | MockMode::Delay(_) | MockMode::RejectPoison => {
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
    }
}

async fn spawn_mock() -> MockServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockState::default()));
    let app = Router::new()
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

async fn setup_sqlite(label: &str) -> (PathBuf, AppConfig, DbPool) {
    let dir = temp_dir(label);
    let config = sqlite_config(&dir.join("db.sqlite"));
    let pool = db::init_with_env(&config, &migrations_dir(), &|_| None)
        .await
        .unwrap();
    (dir, config, pool)
}

fn sample_source() -> Source {
    Source {
        source_id: "source-1".into(),
        source_type: "matrix".into(),
        external_id: Some("matrix-hs".into()),
        display_name: Some("Test source".into()),
        avatar_sha256: None,
        config: None,
        created_at: "2026-12-17T00:00:00Z".into(),
        updated_at: "2026-12-17T00:00:00Z".into(),
    }
}

fn sample_chat() -> Chat {
    Chat {
        chat_id: "chat-1".into(),
        source_id: "source-1".into(),
        external_id: Some("!room-1:example.org".into()),
        chat_type: "group".into(),
        title: Some("Vector test".into()),
        topic: None,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: Some(1_765_843_200_000),
        backfill_cursor: None,
        metadata: None,
        created_at: "2026-12-17T00:00:00Z".into(),
        updated_at: "2026-12-17T00:00:00Z".into(),
    }
}

fn sample_participant() -> Participant {
    Participant {
        participant_id: "user-1".into(),
        source_id: "source-1".into(),
        external_id: Some("@alice:example.org".into()),
        display_name: Some("Алиса".into()),
        username: Some("alice".into()),
        avatar_sha256: None,
        is_bot: false,
        metadata: None,
        created_at: "2026-12-17T00:00:00Z".into(),
        updated_at: "2026-12-17T00:00:00Z".into(),
    }
}

async fn seed_base(pool: &DbPool) {
    let repo = Repository::new(pool);
    repo.upsert_source(&sample_source()).await.unwrap();
    repo.upsert_chat(&sample_chat()).await.unwrap();
    repo.upsert_participant(&sample_participant())
        .await
        .unwrap();
}

async fn seed_message(pool: &DbPool, event_id: &str, text: &str, ts: i64) {
    let repo = Repository::new(pool);
    let event = Event {
        event_id: event_id.into(),
        chat_id: "chat-1".into(),
        sender_id: Some("user-1".into()),
        event_type: "m.room.message".into(),
        origin_server_ts: ts,
        received_at: "2026-12-17T00:00:00Z".into(),
        provenance: "live".into(),
        json: "{}".into(),
    };
    let message = Message {
        event_id: event_id.into(),
        chat_id: "chat-1".into(),
        sender_id: Some("user-1".into()),
        origin_server_ts: ts,
        msg_type: "text".into(),
        text_body: Some(text.into()),
        reply_to_event_id: None,
        thread_root_id: None,
        is_edited: false,
        is_deleted: false,
        edit_ts: None,
        provenance: "live".into(),
        project_id: None,
        metadata: None,
    };
    assert!(
        repo.insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );
}

fn build_vectorizer(
    pool: &DbPool,
    config: &AppConfig,
    base_url: &str,
    model: &str,
    timeout: Duration,
) -> Vectorizer {
    let provider =
        OpenAiEmbeddingProvider::new(base_url, model, Some(SECRET_KEY.to_string()), timeout)
            .unwrap();
    let store = SqliteVecStore::new(pool.clone()).unwrap();
    Vectorizer::new(
        pool.clone(),
        config.vectorizer.clone(),
        Arc::new(provider),
        Arc::new(store),
    )
}

async fn sqlite_scalar(pool: &DbPool, sql: &str) -> String {
    use sqlx::Row as _;
    match pool {
        DbPool::Sqlite(sqlite) => {
            let row = sqlx::query(sql).fetch_one(sqlite).await.unwrap();
            if let Ok(value) = row.try_get::<Option<i64>, _>(0) {
                value.unwrap_or_default().to_string()
            } else if let Ok(value) = row.try_get::<Option<String>, _>(0) {
                value.unwrap_or_default()
            } else {
                panic!("unsupported scalar type for {sql}");
            }
        }
        _ => panic!("sqlite only"),
    }
}

// ---------------------------------------------------------------------------
// Embedding pipeline: cache/dedup, KNN, errors, model reindex
// ---------------------------------------------------------------------------

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn embedding_pipeline_cache_dedup_knn_errors_and_model_reindex() {
    let mock = spawn_mock().await;
    let (dir, config, pool) = setup_sqlite("pipeline").await;
    seed_base(&pool).await;
    seed_message(&pool, "evt-cat", "кот спит на окне", 1000).await;
    seed_message(&pool, "evt-dog", "собака бежит по парку", 2000).await;
    seed_message(&pool, "evt-bird", "птица летит высоко", 3000).await;

    let vectorizer = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    );

    // Backfill indexes all committed messages via one HTTP batch and stores
    // embedding_model in the index table.
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 3);
    assert_eq!(stats.http_requests, 1);
    assert_eq!(stats.embedded, 3);
    assert_eq!(stats.cache_hits, 0);
    assert_eq!(mock.count(), 1);
    let requests = mock.requests();
    assert_eq!(requests[0].path, "/v1/embeddings");
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some(format!("Bearer {SECRET_KEY}").as_str())
    );
    assert_eq!(requests[0].body["model"], "mock-a");
    assert_eq!(requests[0].body["input"].as_array().unwrap().len(), 3);

    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "3"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-a' AND dim = 3"
        )
        .await,
        "3"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT embedding_model FROM core_vector_index_meta WHERE index_name = 'messages'"
        )
        .await,
        "mock-a"
    );

    // KNN returns the nearest message; metadata filter works.
    let hits = vectorizer
        .search(&[1.0, 0.0, 0.0], 2, VectorFilter::new())
        .await
        .unwrap();
    assert!(
        hits.iter().any(|hit| hit.id == "evt-cat"),
        "expected evt-cat in nearest hits: {hits:?}"
    );
    assert!(hits[0].score > 0.9, "score {}", hits[0].score);
    assert_eq!(hits[0].meta["embedding_model"], "mock-a");
    assert_eq!(hits[0].meta["chat_id"], "chat-1");
    let filtered = vectorizer
        .search(
            &[0.0, 1.0, 0.0],
            2,
            VectorFilter::new().with_chat_id("chat-1"),
        )
        .await
        .unwrap();
    assert_eq!(filtered[0].id, "evt-dog");

    // Duplicate text hits the persistent cache: no second HTTP call.
    seed_message(&pool, "evt-cat2", "кот спит на окне", 4000).await;
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.cache_hits, 1);
    assert_eq!(stats.embedded, 0);
    assert_eq!(stats.http_requests, 0);
    assert_eq!(mock.count(), 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "4"
    );

    // Error/timeout must not write index metadata/cache rows; retry succeeds.
    seed_message(&pool, "evt-err", "ошибка текста", 5000).await;
    mock.set_mode(MockMode::Error500);
    let before_requests = mock.count();
    let err = vectorizer.backfill(100).await.unwrap_err();
    match &err {
        VectorizerError::HttpStatus { status, excerpt } => {
            assert_eq!(*status, 500);
            assert!(!excerpt.contains(SECRET_KEY), "key leaked: {excerpt}");
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(!err.to_string().contains(SECRET_KEY));
    assert_eq!(mock.count(), before_requests + 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "4"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embedding_cache WHERE embedding_model = 'mock-a'"
        )
        .await,
        "3" // the 3 initial unique texts; failed text was not cached
    );

    mock.set_mode(MockMode::Ok);
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "5"
    );

    // Timeout path with a short-timeout provider.
    seed_message(&pool, "evt-slow", "медленный запрос", 6000).await;
    let fast_vectorizer = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_millis(100),
    );
    mock.set_mode(MockMode::Delay(400));
    let err = fast_vectorizer.backfill(100).await.unwrap_err();
    assert!(
        matches!(err, VectorizerError::Timeout { .. }),
        "got {err:?}"
    );
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "5"
    );
    mock.set_mode(MockMode::Ok);
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "6"
    );

    // Changing embedding_model is rejected until an explicit reindex: no HTTP
    // request, no mixed vectors.
    let vectorizer_b = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-b",
        Duration::from_secs(2),
    );
    let requests_before = mock.count();
    let err = vectorizer_b.backfill(100).await.unwrap_err();
    assert!(
        matches!(err, VectorizerError::ModelMismatch { .. }),
        "got {err:?}"
    );
    assert_eq!(mock.count(), requests_before);
    let err = vectorizer_b
        .index_text("extra", "кот новый", json!({"chat_id": "chat-1"}))
        .await
        .unwrap_err();
    assert!(matches!(err, VectorizerError::ModelMismatch { .. }));
    assert_eq!(mock.count(), requests_before);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-b'"
        )
        .await,
        "0"
    );
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "6"
    );

    // Explicit reindex clears model-a vectors and rebuilds with model-b.
    let stats = vectorizer_b.reindex(1000).await.unwrap();
    assert_eq!(stats.processed, 6);
    assert!(stats.http_requests >= 1);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-a'"
        )
        .await,
        "0"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-b'"
        )
        .await,
        "6"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT embedding_model FROM core_vector_index_meta WHERE index_name = 'messages'"
        )
        .await,
        "mock-b"
    );
    let hits = vectorizer_b
        .search(&[1.0, 0.0, 0.0], 2, VectorFilter::new())
        .await
        .unwrap();
    assert!(hits.iter().any(|hit| hit.id == "evt-cat"));
    assert_eq!(hits[0].meta["embedding_model"], "mock-b");
    assert_eq!(vectorizer_b.store().count().await.unwrap(), 6);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn vectorizer_worker_hook_indexes_after_ingest_commit_and_shuts_down() {
    use se_memory_core::hooks::HookEngine;

    let mock = spawn_mock().await;
    let (dir, config, pool) = setup_sqlite("worker").await;
    seed_base(&pool).await;
    let hooks = HookEngine::new(pool.clone(), config.hooks.clone());
    let vectorizer = Arc::new(build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    ));
    register_vectorizer_hook(&hooks, vectorizer.clone());
    let worker = vectorizer.start_worker();

    // Slow mock: ingest must return without waiting for HTTP/indexing, and the
    // worker wakes via the post-commit hook to index asynchronously.
    mock.set_mode(MockMode::Delay(500));
    let event = NormalizedEvent::from_matrix(
        "source-1",
        "live",
        json!({
            "event_id": "$worker-event",
            "room_id": "!room-1:example.org",
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "origin_server_ts": 7_000,
            "content": {"msgtype": "m.text", "body": "кот после ingest"}
        }),
        None,
    )
    .unwrap();
    let start = Instant::now();
    Ingestor::with_hooks(&pool, hooks.clone())
        .ingest("source-1", "live", &[event])
        .await
        .unwrap();
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(300),
        "ingest blocked on embedding/indexing: {elapsed:?}"
    );
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "0"
    );

    // Wait for the background worker to finish the embedding call.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await == "1" {
            break;
        }
        if Instant::now() > deadline {
            panic!("vectorizer worker did not index the ingested message");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let id = sqlite_scalar(&pool, "SELECT id FROM core_embeddings").await;
    assert_eq!(id, "$worker-event");
    assert_eq!(
        sqlite_scalar(&pool, "SELECT embedding_model FROM core_embeddings").await,
        "mock-a"
    );

    worker.shutdown().await;
    vectorizer.wake();
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn poison_batch_skips_bad_text_and_applies_empty_long_policy() {
    let mock = spawn_mock().await;
    let (dir, mut config, pool) = setup_sqlite("poison").await;
    config.vectorizer.max_text_chars = 40;
    seed_base(&pool).await;
    let long_text = format!("кот {}", "x".repeat(120));
    seed_message(&pool, "evt-long", &long_text, 1000).await;
    seed_message(&pool, "evt-space", "   \n\t  ", 1500).await;
    seed_message(&pool, "evt-poison", "poison запрос", 2000).await;
    seed_message(&pool, "evt-dog", "собака после", 3000).await;

    let vectorizer = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    );
    mock.set_mode(MockMode::RejectPoison);
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 2);
    assert_eq!(stats.failed, 2); // whitespace skipped + poison failed
    assert_eq!(stats.http_requests, 4); // batch 400 + 3 per-item fallbacks
    assert_eq!(mock.count(), 4);

    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT status FROM core_embeddings WHERE id = 'evt-long'"
        )
        .await,
        "indexed"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT status FROM core_embeddings WHERE id = 'evt-dog'"
        )
        .await,
        "indexed"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT status FROM core_embeddings WHERE id = 'evt-poison'"
        )
        .await,
        "failed"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT status FROM core_embeddings WHERE id = 'evt-space'"
        )
        .await,
        "skipped"
    );
    let poison_error = sqlite_scalar(
        &pool,
        "SELECT error FROM core_embeddings WHERE id = 'evt-poison'",
    )
    .await;
    assert!(!poison_error.contains(SECRET_KEY));
    assert!(poison_error.contains("400"), "{poison_error}");
    assert_eq!(vectorizer.store().count().await.unwrap(), 2);

    // Every provider input was truncated to max_text_chars on a char boundary.
    for request in mock.requests() {
        if let Some(items) = request.body["input"].as_array() {
            for item in items {
                assert!(
                    item.as_str().unwrap().chars().count() <= 40,
                    "untruncated input: {item:?}"
                );
            }
        }
    }

    // Following messages are processed; poison/whitespace are not retried.
    seed_message(&pool, "evt-bird", "птица летит", 4000).await;
    let before = mock.count();
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.failed, 0);
    assert_eq!(stats.http_requests, 1);
    assert_eq!(mock.count(), before + 1);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE status = 'indexed'"
        )
        .await,
        "3"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE status = 'failed'"
        )
        .await,
        "1"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE status = 'skipped'"
        )
        .await,
        "1"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE id = 'evt-poison' AND status = 'failed'"
        )
        .await,
        "1"
    );
    assert_eq!(vectorizer.store().count().await.unwrap(), 3);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn cache_put_failure_is_nonfatal_and_index_succeeds() {
    let mock = spawn_mock().await;
    let (dir, config, pool) = setup_sqlite("cache-fail").await;
    seed_base(&pool).await;
    pool.execute(
        "CREATE TRIGGER fail_embedding_cache_insert BEFORE INSERT ON core_embedding_cache \
         BEGIN SELECT RAISE(ABORT, 'cache write failed'); END;",
    )
    .await
    .unwrap();
    let vectorizer = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    );
    let stats = vectorizer
        .index_text("evt-cache", "кот кэш", json!({"chat_id": "chat-1"}))
        .await
        .unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE id = 'evt-cache' AND status = 'indexed'"
        )
        .await,
        "1"
    );
    assert_eq!(vectorizer.store().count().await.unwrap(), 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embedding_cache").await,
        "0"
    );

    // process_pending also treats cache write failure as non-fatal.
    seed_message(&pool, "evt-cache-msg", "собака кэш", 1000).await;
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(vectorizer.store().count().await.unwrap(), 2);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE status = 'indexed'"
        )
        .await,
        "2"
    );
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embedding_cache").await,
        "0"
    );
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn process_pending_cleans_backend_vector_on_metadata_failure() {
    let mock = spawn_mock().await;
    let (dir, config, pool) = setup_sqlite("partial-write").await;
    seed_base(&pool).await;
    seed_message(&pool, "evt-good", "кот хороший", 1000).await;
    seed_message(&pool, "evt-bad", "собака плохая", 2000).await;
    pool.execute(
        "CREATE TRIGGER fail_embedding_bad BEFORE INSERT ON core_embeddings \
         WHEN NEW.id = 'evt-bad' \
         BEGIN SELECT RAISE(ABORT, 'metadata write failed'); END;",
    )
    .await
    .unwrap();
    let vectorizer = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    );
    let err = vectorizer.backfill(100).await.unwrap_err();
    assert!(
        err.to_string().contains("database error") || err.to_string().contains("metadata"),
        "{err}"
    );
    // evt-good was indexed; evt-bad vector must be removed (no orphan).
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "1"
    );
    assert_eq!(vectorizer.store().count().await.unwrap(), 1);
    assert!(!vectorizer.store().delete("evt-bad").await.unwrap());

    pool.execute("DROP TRIGGER fail_embedding_bad")
        .await
        .unwrap();
    let stats = vectorizer.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "2"
    );
    assert_eq!(vectorizer.store().count().await.unwrap(), 2);
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn purge_expired_cache_respects_ttl_and_zero_disables() {
    let (dir, config, pool) = setup_sqlite("cache-ttl").await;
    pool.execute(
        "INSERT INTO core_embedding_cache (content_hash, embedding_model, dim, vector, created_at) \
         VALUES ('old-hash', 'mock-a', 3, '[1,0,0]', '2000-01-01T00:00:00+00:00')",
    )
    .await
    .unwrap();
    pool.execute(
        "INSERT INTO core_embedding_cache (content_hash, embedding_model, dim, vector, created_at) \
         VALUES ('fresh-hash', 'mock-a', 3, '[0,1,0]', '2999-01-01T00:00:00+00:00')",
    )
    .await
    .unwrap();
    let vectorizer = build_vectorizer(
        &pool,
        &config,
        "http://127.0.0.1:1/v1",
        "mock-a",
        Duration::from_secs(1),
    );
    assert_eq!(vectorizer.purge_expired_cache().await.unwrap(), 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embedding_cache").await,
        "1"
    );
    assert_eq!(
        sqlite_scalar(&pool, "SELECT content_hash FROM core_embedding_cache").await,
        "fresh-hash"
    );

    let mut disabled_config = config.clone();
    disabled_config.vectorizer.cache_ttl_days = 0;
    let disabled = build_vectorizer(
        &pool,
        &disabled_config,
        "http://127.0.0.1:1/v1",
        "mock-a",
        Duration::from_secs(1),
    );
    assert_eq!(disabled.purge_expired_cache().await.unwrap(), 0);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embedding_cache").await,
        "1"
    );
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "vectorizer-sqlite")]
#[tokio::test]
async fn reindex_serializes_with_inflight_worker_and_partial_errors_leave_no_orphans() {
    let mock = spawn_mock().await;
    let (dir, config, pool) = setup_sqlite("reindex-race").await;
    seed_base(&pool).await;
    seed_message(&pool, "evt-a", "кот альфа", 1000).await;
    seed_message(&pool, "evt-b", "собака бета", 2000).await;
    let vectorizer_a = Arc::new(build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-a",
        Duration::from_secs(2),
    ));
    assert_eq!(vectorizer_a.backfill(100).await.unwrap().processed, 2);

    // Start an in-flight old-model batch with a slow mock; wait until the HTTP
    // request is inside the provider (and the write lock is held), then call
    // reindex with model B concurrently.
    seed_message(&pool, "evt-b2", "птица гамма", 3000).await;
    mock.set_mode(MockMode::Delay(200));
    let before = mock.count();
    let worker_vectorizer = Arc::clone(&vectorizer_a);
    let inflight = tokio::spawn(async move { worker_vectorizer.process_pending(10).await });
    let deadline = Instant::now() + Duration::from_secs(3);
    while mock.count() <= before {
        if Instant::now() > deadline {
            panic!("in-flight provider request did not start");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let vectorizer_b = build_vectorizer(
        &pool,
        &config,
        &mock.base_url,
        "mock-b",
        Duration::from_secs(2),
    );
    let reindex_stats = vectorizer_b.reindex(100).await.unwrap();
    let inflight_stats = inflight.await.unwrap().unwrap();
    assert_eq!(inflight_stats.processed, 1);
    assert_eq!(reindex_stats.processed, 3);

    // Only model B remains; no old model vectors or orphans.
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-a'"
        )
        .await,
        "0"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-b' AND status = 'indexed'"
        )
        .await,
        "3"
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT embedding_model FROM core_vector_index_meta WHERE index_name = 'messages'"
        )
        .await,
        "mock-b"
    );
    assert_eq!(vectorizer_b.store().count().await.unwrap(), 3);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_vec_embeddings WHERE embedding_model = 'mock-a'"
        )
        .await,
        "0"
    );
    let hits = vectorizer_b
        .search(&[1.0, 0.0, 0.0], 2, VectorFilter::new())
        .await
        .unwrap();
    assert!(hits.iter().any(|hit| hit.id == "evt-a"));

    // Partial error inside reindex cleans the failed item's backend vector;
    // a subsequent backfill completes with the new model and no orphans.
    mock.set_mode(MockMode::Ok);
    seed_message(&pool, "evt-d", "кот дельта", 4000).await;
    pool.execute(
        "CREATE TRIGGER fail_embedding_delta BEFORE INSERT ON core_embeddings \
         WHEN NEW.id = 'evt-d' \
         BEGIN SELECT RAISE(ABORT, 'delta write failed'); END;",
    )
    .await
    .unwrap();
    assert!(vectorizer_b.reindex(100).await.is_err());
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "3"
    );
    assert_eq!(vectorizer_b.store().count().await.unwrap(), 3);
    assert!(!vectorizer_b.store().delete("evt-d").await.unwrap());
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-b'"
        )
        .await,
        "3"
    );
    pool.execute("DROP TRIGGER fail_embedding_delta")
        .await
        .unwrap();
    let stats = vectorizer_b.backfill(100).await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(
        sqlite_scalar(&pool, "SELECT COUNT(*) FROM core_embeddings").await,
        "4"
    );
    assert_eq!(vectorizer_b.store().count().await.unwrap(), 4);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_embeddings WHERE embedding_model = 'mock-b' AND status = 'indexed'"
        )
        .await,
        "4"
    );
    assert_eq!(vectorizer_b.backfill(100).await.unwrap().processed, 0);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Env-gated PostgreSQL/MySQL smoke for the new common tables (skips without URL)
// ---------------------------------------------------------------------------

async fn external_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip modules_kv_vector {driver:?} smoke: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip modules_kv_vector {driver:?} smoke: {env_name} is empty");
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
    for table in [
        "core_embedding_cache",
        "core_embeddings",
        "core_vector_index_meta",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        pool.fetch(&sql)
            .await
            .unwrap_or_else(|error| panic!("{driver:?} missing table {table}: {error}"));
    }
    // Exercise insert/select/delete on all new tables with single statements
    // (no multi-statement raw SQL, which prepared drivers do not execute).
    let id = format!("smoke-{}", new_ulid());
    let now = "2026-12-17T00:00:00Z";
    pool.execute(&format!(
        "INSERT INTO core_embeddings (id, entity_type, entity_id, embedding_model, dim, content_hash, metadata, status, error, created_at, updated_at) VALUES ('{id}', 'smoke', '{id}', 'm', 3, '{id}', '{{}}', 'indexed', NULL, '{now}', '{now}')"
    ))
    .await
    .unwrap_or_else(|error| panic!("{driver:?} insert core_embeddings failed: {error}"));
    pool.execute(&format!(
        "INSERT INTO core_embedding_cache (content_hash, embedding_model, dim, vector, created_at) VALUES ('{id}', 'm', 3, '[1,0,0]', '{now}')"
    ))
    .await
    .unwrap_or_else(|error| panic!("{driver:?} insert core_embedding_cache failed: {error}"));
    pool.execute(&format!(
        "INSERT INTO core_vector_index_meta (index_name, embedding_model, dim, updated_at) VALUES ('{id}', 'm', 3, '{now}')"
    ))
    .await
    .unwrap_or_else(|error| panic!("{driver:?} insert core_vector_index_meta failed: {error}"));
    let embedding_rows = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM core_embeddings WHERE id = '{id}'"
        ))
        .await
        .unwrap();
    assert_eq!(embedding_rows, 1);
    let meta_rows = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM core_vector_index_meta WHERE index_name = '{id}'"
        ))
        .await
        .unwrap();
    assert_eq!(meta_rows, 1);
    // Separate cleanup statements, best effort (do not mask test failures).
    for sql in [
        format!("DELETE FROM core_embeddings WHERE id = '{id}'"),
        format!("DELETE FROM core_embedding_cache WHERE content_hash = '{id}'"),
        format!("DELETE FROM core_vector_index_meta WHERE index_name = '{id}'"),
    ] {
        if let Err(error) = pool.execute(&sql).await {
            eprintln!("warn: {driver:?} smoke cleanup failed: {error}");
        }
    }
    pool.close().await;
}

#[tokio::test]
async fn postgres_new_tables_smoke_env_gated() {
    external_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_new_tables_smoke_env_gated() {
    external_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
