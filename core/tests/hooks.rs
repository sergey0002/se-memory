use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use se_memory_core::config::{AppConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{
    ApprovalRequired, HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler, OnError,
    PreprocessorBinding,
};
use se_memory_core::ingest::{HookError, HookTx, Ingestor, NormalizedEvent};
use se_memory_core::new_ulid;
use serde_json::{Value, json};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogBufferGuard(Arc<Mutex<Vec<u8>>>);

impl Write for LogBufferGuard {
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
    type Writer = LogBufferGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogBufferGuard(Arc::clone(&self.0))
    }
}

struct TestHandler {
    pre_error: Option<String>,
    pre_delay: Duration,
    pre_sql: Option<&'static str>,
    post_error: Option<String>,
    post_delay: Duration,
    pool: Option<DbPool>,
    calls: AtomicUsize,
    saw_committed_event: AtomicBool,
}

impl TestHandler {
    fn new() -> Self {
        Self {
            pre_error: None,
            pre_delay: Duration::ZERO,
            pre_sql: None,
            post_error: None,
            post_delay: Duration::ZERO,
            pool: None,
            calls: AtomicUsize::new(0),
            saw_committed_event: AtomicBool::new(false),
        }
    }
}

struct NoopHandler;

#[async_trait]
impl InternalHandler for NoopHandler {}

struct EventRecorder(Arc<Mutex<Vec<HookEvent>>>);

#[async_trait]
impl InternalHandler for EventRecorder {
    async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }
}

#[async_trait]
impl InternalHandler for TestHandler {
    async fn pre_commit(&self, tx: &mut HookTx<'_>, _event: &HookEvent) -> Result<(), HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if !self.pre_delay.is_zero() {
            tokio::time::sleep(self.pre_delay).await;
        }
        if let Some(sql) = self.pre_sql {
            tx.execute(sql)
                .await
                .map_err(|error| HookError::new(error.to_string()))?;
        }
        if let Some(error) = &self.pre_error {
            return Err(HookError::new(error.clone()));
        }
        Ok(())
    }

    async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let (Some(pool), Some(event_id)) = (&self.pool, &event.event_id) {
            let count: i64 = match pool {
                DbPool::Sqlite(pool) => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_id = ?")
                        .bind(event_id)
                        .fetch_one(pool)
                        .await
                        .expect("post-commit handler can read the committed event")
                }
                DbPool::Postgres(pool) => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_id = $1")
                        .bind(event_id)
                        .fetch_one(pool)
                        .await
                        .expect("post-commit handler can read the committed event")
                }
                DbPool::MySql(pool) => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_id = ?")
                        .bind(event_id)
                        .fetch_one(pool)
                        .await
                        .expect("post-commit handler can read the committed event")
                }
            };
            self.saw_committed_event.store(count == 1, Ordering::SeqCst);
        }
        if !self.post_delay.is_zero() {
            tokio::time::sleep(self.post_delay).await;
        }
        if let Some(error) = &self.post_error {
            return Err(HookError::new(error.clone()));
        }
        Ok(())
    }
}

struct TestDb {
    pool: DbPool,
    dir: PathBuf,
}

impl TestDb {
    async fn create(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "se-memory-hooks-{label}-{}",
            new_ulid().to_lowercase()
        ));
        std::fs::create_dir_all(&dir).expect("create isolated hooks test directory");
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.db.sqlite.path = dir.join("test.sqlite").to_string_lossy().into_owned();
        let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let pool = db::init(&config, &migrations)
            .await
            .expect("init SQLite test DB");
        sqlx::query("INSERT INTO sources (source_id, source_type, external_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)")
            .bind("hooks-source")
            .bind("test")
            .bind(format!("ext-{}", new_ulid()))
            .bind("2026-12-16T00:00:00Z")
            .bind("2026-12-16T00:00:00Z")
            .execute(match &pool {
                DbPool::Sqlite(pool) => pool,
                _ => unreachable!("test database uses SQLite"),
            })
            .await
            .expect("insert fixture source");
        Self { pool, dir }
    }

    async fn close(self) {
        self.pool.close().await;
        std::fs::remove_dir_all(self.dir).expect("remove isolated hooks test directory");
    }
}

fn normalized(event_id: &str, kind: &str) -> NormalizedEvent {
    NormalizedEvent::from_matrix(
        "hooks-source",
        "live",
        json!({
            "event_id": event_id,
            "room_id": "!hooks:example.org",
            "sender": "@alice:example.org",
            "type": kind,
            "origin_server_ts": 123,
            "content": {"msgtype":"m.text", "body":"hello"}
        }),
        None,
    )
    .expect("normalize test event")
}

fn register(
    engine: &HookEngine,
    plugin: &str,
    event: &str,
    phase: HookPhase,
    handler: TestHandler,
) {
    engine.register_internal(HookRegistration::new(plugin, event, phase), handler);
}

async fn failure_rows(pool: &DbPool) -> Vec<(String, String, String, i64)> {
    let DbPool::Sqlite(pool) = pool else {
        unreachable!("SQLite test")
    };
    sqlx::query_as(
        "SELECT hook, plugin, error, rolled_back FROM core_hook_failures ORDER BY created_at",
    )
    .fetch_all(pool)
    .await
    .expect("read hook failure audit")
}

#[tokio::test]
async fn registry_supports_preprocessors_and_plugin_namespace_chaining() {
    let db = TestDb::create("registry").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let handler = Arc::new(TestHandler::new());
    engine.register_shared(
        HookRegistration::new("observer", "plugin.demo.*", HookPhase::PostCommit),
        handler.clone(),
    );
    engine.register_preprocessor(PreprocessorBinding {
        registration: HookRegistration::new(
            "ai_summarizer",
            "message.created",
            HookPhase::PostCommit,
        ),
        config_ref: "preprocessors/hook/summary.yaml".into(),
    });

    assert!(
        engine
            .subscribed_events()
            .contains(&"plugin.demo.*".to_owned())
    );
    assert_eq!(engine.preprocessor_bindings().len(), 1);
    engine
        .emit_plugin_event("demo", "message.created", json!({"value": 1}))
        .await;
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    db.close().await;
}

#[tokio::test]
async fn plugin_namespace_pre_commit_emission_uses_registered_handler() {
    let db = TestDb::create("plugin-pre").await;
    let DbPool::Sqlite(pool) = &db.pool else {
        unreachable!()
    };
    sqlx::query("CREATE TABLE plugin_marker (value TEXT NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_sql = Some("INSERT INTO plugin_marker (value) VALUES ('emitted')");
    register(
        &engine,
        "plugin_observer",
        "plugin.demo.task.created",
        HookPhase::PreCommit,
        handler,
    );

    let mut tx = pool.begin().await.unwrap();
    {
        let mut hook_tx = HookTx::Sqlite(&mut tx);
        engine
            .emit_plugin_event_pre_commit(
                &mut hook_tx,
                "demo",
                "task.created",
                json!({"task_id": 1}),
            )
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let value: String = sqlx::query_scalar("SELECT value FROM plugin_marker")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(value, "emitted");
    db.close().await;
}

#[tokio::test]
async fn default_internal_handler_is_a_noop_in_both_phases() {
    let db = TestDb::create("noop-handler").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    engine.register_internal(
        HookRegistration::new("noop", "message.created", HookPhase::PreCommit),
        NoopHandler,
    );
    engine.register_internal(
        HookRegistration::new("noop", "message.created", HookPhase::PostCommit),
        NoopHandler,
    );
    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$noop-handler", "m.room.message")],
        )
        .await
        .unwrap();
    db.close().await;
}

#[tokio::test]
async fn pre_commit_success_writes_inside_the_ingest_transaction() {
    let db = TestDb::create("success").await;
    let DbPool::Sqlite(pool) = &db.pool else {
        unreachable!()
    };
    sqlx::query("CREATE TABLE hook_marker (value TEXT NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_sql = Some("INSERT INTO hook_marker (value) VALUES ('called')");
    register(
        &engine,
        "builtin_writer",
        "message.created",
        HookPhase::PreCommit,
        handler,
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-success", "m.room.message")],
        )
        .await
        .expect("successful handler should allow ingest");
    let marker: String = sqlx::query_scalar("SELECT value FROM hook_marker")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(marker, "called");
    db.close().await;
}

#[tokio::test]
async fn rollback_failure_is_audited_after_the_batch_transaction_rolls_back() {
    let db = TestDb::create("rollback").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_error = Some("intentional rejection".into());
    register(
        &engine,
        "rollback_plugin",
        "message.created",
        HookPhase::PreCommit,
        handler,
    );

    let result = Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-rollback", "m.room.message")],
        )
        .await;
    assert!(result.is_err());
    assert_eq!(
        db.pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(),
        0
    );
    assert_eq!(
        failure_rows(&db.pool).await,
        vec![(
            "message.created".into(),
            "rollback_plugin".into(),
            "intentional rejection".into(),
            1,
        )]
    );
    db.close().await;
}

#[tokio::test]
async fn continue_failure_is_audited_and_ingest_commits() {
    let db = TestDb::create("continue").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_error = Some("recoverable".into());
    engine.register_internal(
        HookRegistration::new("continue_plugin", "message.created", HookPhase::PreCommit)
            .on_error(OnError::Continue),
        handler,
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-continue", "m.room.message")],
        )
        .await
        .expect("continue policy commits batch");
    assert_eq!(
        db.pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(),
        1
    );
    assert_eq!(failure_rows(&db.pool).await[0].3, 0);
    db.close().await;
}

#[tokio::test]
async fn pre_commit_timeout_uses_configured_default_and_continue_policy() {
    let db = TestDb::create("timeout").await;
    let engine = HookEngine::new(
        db.pool.clone(),
        HooksConfig {
            pre_commit_timeout_ms: 10,
            default_on_error: "continue".into(),
        },
    );
    let mut handler = TestHandler::new();
    handler.pre_delay = Duration::from_millis(100);
    register(
        &engine,
        "slow_plugin",
        "message.created",
        HookPhase::PreCommit,
        handler,
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-timeout", "m.room.message")],
        )
        .await
        .expect("configured continue policy keeps ingest running");
    let failures = failure_rows(&db.pool).await;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].1, "slow_plugin");
    assert!(failures[0].2.contains("timed out"));
    assert_eq!(failures[0].3, 0);
    db.close().await;
}

#[tokio::test]
async fn subscription_timeout_override_is_applied() {
    let db = TestDb::create("timeout-override").await;
    let engine = HookEngine::new(
        db.pool.clone(),
        HooksConfig {
            pre_commit_timeout_ms: 1000,
            default_on_error: "rollback".into(),
        },
    );
    let mut handler = TestHandler::new();
    handler.pre_delay = Duration::from_millis(100);
    engine.register_internal(
        HookRegistration::new("slow_override", "custom.event", HookPhase::PreCommit)
            .on_error(OnError::Continue)
            .timeout_ms(10),
        handler,
    );
    let DbPool::Sqlite(pool) = &db.pool else {
        unreachable!()
    };
    let mut tx = pool.begin().await.unwrap();
    {
        let mut hook_tx = HookTx::Sqlite(&mut tx);
        engine
            .emit_pre_commit(&mut hook_tx, &[HookEvent::new("custom.event", json!({}))])
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let failures = failure_rows(&db.pool).await;
    assert_eq!(failures.len(), 1);
    assert!(failures[0].2.contains("timed out after 10ms"));
    assert_eq!(failures[0].3, 0);
    db.close().await;
}

#[tokio::test]
async fn post_commit_timeout_is_logged_and_audited_without_rollback() {
    let db = TestDb::create("post-timeout").await;
    let engine = HookEngine::new(
        db.pool.clone(),
        HooksConfig {
            pre_commit_timeout_ms: 10,
            default_on_error: "rollback".into(),
        },
    );
    let mut handler = TestHandler::new();
    handler.post_delay = Duration::from_millis(100);
    register(
        &engine,
        "slow_post_plugin",
        "message.created",
        HookPhase::PostCommit,
        handler,
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-post-timeout", "m.room.message")],
        )
        .await
        .expect("post timeout cannot roll back");
    assert_eq!(
        db.pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(),
        1
    );
    let failures = failure_rows(&db.pool).await;
    assert_eq!(failures.len(), 1);
    assert!(failures[0].2.contains("timed out"));
    assert_eq!(failures[0].3, 0);
    db.close().await;
}

#[tokio::test]
async fn post_commit_runs_after_commit_and_failure_does_not_undo_ingest() {
    let db = TestDb::create("post").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pool = Some(db.pool.clone());
    handler.post_error = Some("post failure".into());
    let handler = Arc::new(handler);
    engine.register_shared(
        HookRegistration::new("post_plugin", "message.created", HookPhase::PostCommit),
        handler.clone(),
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-post", "m.room.message")],
        )
        .await
        .expect("post-commit errors do not propagate to ingest");
    assert!(handler.saw_committed_event.load(Ordering::SeqCst));
    assert_eq!(
        db.pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(),
        1
    );
    let failures = failure_rows(&db.pool).await;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].1, "post_plugin");
    assert_eq!(failures[0].3, 0);
    db.close().await;
}

#[tokio::test]
async fn message_created_payload_matches_system_hook_contract() {
    let db = TestDb::create("message-payload").await;
    let DbPool::Sqlite(pool) = &db.pool else {
        unreachable!()
    };
    sqlx::query(
        "INSERT INTO projects (project_id, name, created_at, updated_at) VALUES (?, ?, ?, ?)",
    )
    .bind("project-hooks")
    .bind("Hooks")
    .bind("2026-12-16T00:00:00Z")
    .bind("2026-12-16T00:00:00Z")
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO chats (chat_id, source_id, external_id, chat_type, is_archived, created_at, updated_at) VALUES (?, ?, ?, ?, FALSE, ?, ?)")
        .bind("!hooks:example.org")
        .bind("hooks-source")
        .bind("!hooks:example.org")
        .bind("room")
        .bind("2026-12-16T00:00:00Z")
        .bind("2026-12-16T00:00:00Z")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES (?, ?, ?, ?)",
    )
    .bind("project-hooks")
    .bind("!hooks:example.org")
    .bind("primary")
    .bind("2026-12-16T00:00:00Z")
    .execute(pool)
    .await
    .unwrap();
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let recorded = Arc::new(Mutex::new(Vec::new()));
    engine.register_internal(
        HookRegistration::new("payload_observer", "message.created", HookPhase::PostCommit),
        EventRecorder(recorded.clone()),
    );

    Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$payload", "m.room.message")],
        )
        .await
        .unwrap();
    {
        let events = recorded.lock().unwrap();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.event_id.as_deref(), Some("$payload"));
        assert_eq!(event.payload["event_id"], "$payload");
        assert_eq!(event.payload["chat_id"], "!hooks:example.org");
        assert_eq!(event.payload["sender_id"], "@alice:example.org");
        assert_eq!(event.payload["project_ids"], json!(["project-hooks"]));
        assert_eq!(event.payload["msg_type"], "text");
        assert_eq!(event.payload["text_body"], "hello");
        assert_eq!(event.payload["origin_server_ts"], 123);
        assert!(event.payload["reply_to_event_id"].is_null());
        assert!(event.payload["json"].is_object());
    }
    db.close().await;
}

#[tokio::test]
async fn ingest_maps_message_create_update_and_delete_hook_events() {
    let db = TestDb::create("message-event-map").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let created = Arc::new(TestHandler::new());
    let updated = Arc::new(TestHandler::new());
    let deleted = Arc::new(TestHandler::new());
    for (name, handler) in [
        ("message.created", created.clone()),
        ("message.updated", updated.clone()),
        ("message.deleted", deleted.clone()),
    ] {
        engine.register_shared(
            HookRegistration::new("message_observer", name, HookPhase::PostCommit),
            handler,
        );
    }

    let message = normalized("$mapped-created", "m.room.message");
    let edit = NormalizedEvent {
        content: json!({"m.relates_to":{"rel_type":"m.replace"}}),
        ..normalized("$mapped-updated", "m.room.message")
    };
    let redaction = normalized("$mapped-deleted", "m.room.redaction");
    Ingestor::with_hooks(&db.pool, engine)
        .ingest("hooks-source", "live", &[message, edit, redaction])
        .await
        .expect("all event shapes ingest");

    assert_eq!(created.calls.load(Ordering::SeqCst), 1);
    assert_eq!(updated.calls.load(Ordering::SeqCst), 1);
    assert_eq!(deleted.calls.load(Ordering::SeqCst), 1);
    db.close().await;
}

#[tokio::test]
async fn approval_required_is_a_reserved_fail_closed_gate() {
    let db = TestDb::create("approval").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_error = Some("approval denied".into());
    engine.register_internal(
        HookRegistration::new("approval_policy", "approval.required", HookPhase::PreCommit)
            .on_error(OnError::Continue),
        handler,
    );

    let result = engine
        .require_approval(ApprovalRequired {
            session_id: Some("session-123".into()),
            action: "external_send".into(),
            resource: "room-1".into(),
            actor: "alice".into(),
            plugin: "sender".into(),
        })
        .await;
    let error = result.expect_err("continue must not bypass approval fail-closed");
    assert!(error.message.contains("approval denied"));
    assert_eq!(
        error.failure.as_ref().map(|failure| failure.hook.as_str()),
        Some("approval.required")
    );
    assert_eq!(failure_rows(&db.pool).await[0].3, 1);
    db.close().await;
}

#[tokio::test]
async fn approval_required_without_rejecting_subscribers_commits() {
    let db = TestDb::create("approval-allowed").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    engine
        .require_approval(ApprovalRequired {
            session_id: None,
            action: "read".into(),
            resource: "room-2".into(),
            actor: "alice".into(),
            plugin: "reader".into(),
        })
        .await
        .expect("no rejecting subscriber permits the request");
    assert!(failure_rows(&db.pool).await.is_empty());
    db.close().await;
}

#[tokio::test]
async fn event_wildcards_require_the_declared_namespace_prefix() {
    let db = TestDb::create("wildcard").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let handler = Arc::new(TestHandler::new());
    engine.register_shared(
        HookRegistration::new("demo", "plugin.demo.*", HookPhase::PostCommit),
        handler.clone(),
    );
    engine
        .emit_post_commit(&[
            HookEvent::new("plugin.demo.task.created", Value::Null),
            HookEvent::new("plugin.other.task.created", Value::Null),
        ])
        .await;
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    db.close().await;
}

#[tokio::test]
async fn declared_system_event_names_are_available_to_registry_and_emitter() {
    let db = TestDb::create("system-events").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let events = [
        "source.created",
        "chat.created",
        "message.created",
        "message.updated",
        "message.deleted",
        "attachment.stored",
        "backfill.progress",
        "backfill.completed",
        "project.assigned",
        "plugin.installed",
        "plugin.removed",
        "approval.required",
    ];
    let handler = Arc::new(TestHandler::new());
    for event in events {
        engine.register_shared(
            HookRegistration::new("system_observer", event, HookPhase::PostCommit),
            handler.clone(),
        );
    }
    let emissions: Vec<_> = events
        .iter()
        .map(|name| HookEvent::new(*name, json!({"emitted": true})))
        .collect();
    engine.emit_post_commit(&emissions).await;
    assert_eq!(handler.calls.load(Ordering::SeqCst), events.len());
    db.close().await;
}

#[tokio::test]
async fn hook_failure_log_contains_plugin_field_for_grep() {
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(buffer.clone())
        .finish();
    use tracing_subscriber::util::SubscriberInitExt as _;
    subscriber
        .try_init()
        .expect("install test tracing subscriber");

    let db = TestDb::create("log").await;
    let engine = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let mut handler = TestHandler::new();
    handler.pre_error = Some("log assertion".into());
    register(
        &engine,
        "grep_plugin",
        "message.created",
        HookPhase::PreCommit,
        handler,
    );
    let _ = Ingestor::with_hooks(&db.pool, engine)
        .ingest(
            "hooks-source",
            "live",
            &[normalized("$hook-log", "m.room.message")],
        )
        .await;
    db.close().await;

    let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(output.contains("plugin=grep_plugin"), "{output}");
    assert!(output.contains("hook=message.created"), "{output}");
    assert!(output.contains("rolled_back=true"), "{output}");
}
