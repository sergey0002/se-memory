//! Acceptance tests for the builtin `demo_echo` plugin (task 11, M2).
//!
//! Install/uninstall come from the real `plugins/demo_echo` directory in this
//! repository. The Rust handlers are compiled into `core` and only attached
//! when `config.builtin_plugins` explicitly opts in.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use se_memory_core::builtin_plugins::register_builtin_plugins;
use se_memory_core::config::{AppConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::HookEngine;
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::new_ulid;
use se_memory_core::plugins::{PluginError, PluginLoader, PluginManifest, load_manifest};
use se_memory_core::repo::SendTxn;
use serde_json::json;
use tracing_subscriber::fmt::MakeWriter;

const SOURCE_ID: &str = "demo-source";
const ROOM_ID: &str = "!demo:example.org";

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

static LOG_BUFFER: OnceLock<LogBuffer> = OnceLock::new();

/// Install one process-global capturing subscriber for this integration test
/// binary. Individual tests assert on unique event ids in the shared buffer.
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

fn repo_plugin_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("plugins")
        .join("demo_echo")
}

struct TestDb {
    dir: PathBuf,
    pool: DbPool,
}

impl TestDb {
    async fn create(label: &str) -> Self {
        // Ensure the capturing subscriber is installed before any test action.
        let _ = logs();
        let dir = std::env::temp_dir().join(format!(
            "se-memory-demo-plugin-{label}-{}-{}",
            std::process::id(),
            new_ulid().to_lowercase()
        ));
        std::fs::create_dir_all(&dir).expect("create isolated demo_plugin test dir");
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.db.sqlite.path = dir.join("test.sqlite").to_string_lossy().into_owned();
        let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let pool = db::init(&config, &migrations)
            .await
            .expect("init SQLite test DB");
        let DbPool::Sqlite(sqlite) = &pool else {
            unreachable!("test database uses SQLite")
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
        Self { dir, pool }
    }

    async fn close(self) {
        self.pool.close().await;
        std::fs::remove_dir_all(self.dir).expect("remove isolated demo_plugin test dir");
    }
}

fn opt_in_config() -> AppConfig {
    let mut config = AppConfig::default();
    config.builtin_plugins.push("demo_echo".into());
    config
}

fn normalized(event_id: &str, body: &str) -> NormalizedEvent {
    NormalizedEvent::from_matrix(
        SOURCE_ID,
        "live",
        json!({
            "event_id": event_id,
            "room_id": ROOM_ID,
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "origin_server_ts": 1_765_843_240_000_i64,
            "content": {"msgtype": "m.text", "body": body}
        }),
        None,
    )
    .expect("normalize test event")
}

fn loader_with_builtins(pool: DbPool, hooks: HookEngine) -> PluginLoader {
    let mut loader = PluginLoader::new(pool, Some(hooks));
    register_builtin_plugins(&mut loader);
    loader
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

async fn seen_rows(pool: &DbPool) -> Vec<(String, String, String, String)> {
    let DbPool::Sqlite(sqlite) = pool else {
        unreachable!("these tests use SQLite")
    };
    sqlx::query_as(
        "SELECT event_id, chat_id, text_prefix, created_at FROM demo_echo_seen_messages ORDER BY created_at, event_id",
    )
    .fetch_all(sqlite)
    .await
    .unwrap()
}

#[tokio::test]
async fn install_ingest_writes_seen_row_and_post_commit_log() {
    let db = TestDb::create("success").await;
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    assert_eq!(
        descriptor.manifest.kind,
        se_memory_core::plugins::PluginKind::Builtin
    );
    let hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loader = loader_with_builtins(db.pool.clone(), hooks.clone());
    let config = opt_in_config();

    let info = loader
        .install(&descriptor, &config)
        .await
        .expect("install demo_echo");
    assert_eq!(info.name, "demo_echo");
    assert_eq!(info.schema_version, 1);
    assert!(info.enabled);
    assert_eq!(loader.list().await.unwrap().len(), 1);
    assert_eq!(
        sqlite_scalar(
            &db.pool,
            "SELECT COUNT(*) FROM core_plugins WHERE name = 'demo_echo'"
        )
        .await,
        1
    );
    assert_eq!(
        loader
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|plugin| plugin.name)
            .collect::<Vec<_>>(),
        vec!["demo_echo".to_string()]
    );
    assert_eq!(hooks.subscribed_events().len(), 2);

    let event_id = "$demo-ok";
    let long_body = format!("{}unique-tail", "x".repeat(70));
    assert!(long_body.chars().count() > 64);
    Ingestor::with_hooks(&db.pool, hooks)
        .ingest(SOURCE_ID, "live", &[normalized(event_id, &long_body)])
        .await
        .expect("ingest with demo_echo hooks");

    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM events").await,
        1
    );
    let rows = seen_rows(&db.pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, event_id);
    assert_eq!(rows[0].1, ROOM_ID);
    assert_eq!(rows[0].2, "x".repeat(64));
    assert_ne!(rows[0].2, long_body);
    assert!(!rows[0].3.is_empty());

    let output = logs();
    let line = output
        .lines()
        .find(|line| line.contains(event_id) && line.contains("demo_echo observed message"))
        .unwrap_or_else(|| panic!("missing post-commit log for {event_id}:\n{output}"));
    assert!(line.contains("plugin=demo_echo"), "{line}");
    assert!(line.contains("hook=message.created"), "{line}");
    assert!(!line.contains("plugin=\"demo_echo\""), "{line}");
    db.close().await;
}

#[tokio::test]
async fn boom_message_rolls_back_whole_batch_and_audits_failure() {
    let db = TestDb::create("boom").await;
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    let hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loader = loader_with_builtins(db.pool.clone(), hooks.clone());
    loader
        .install(&descriptor, &opt_in_config())
        .await
        .expect("install demo_echo");

    let result = Ingestor::with_hooks(&db.pool, hooks)
        .ingest(
            SOURCE_ID,
            "live",
            &[
                normalized("$demo-before-boom", "normal message"),
                normalized("$demo-boom", "BOOM"),
            ],
        )
        .await;
    let error = result.expect_err("fail_on_text must reject the batch");
    assert!(error.to_string().contains("fail_on_text"), "{error}");

    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM events").await,
        0
    );
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM messages").await,
        0
    );
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM demo_echo_seen_messages").await,
        0
    );
    let DbPool::Sqlite(sqlite) = &db.pool else {
        unreachable!("these tests use SQLite")
    };
    let row: (String, String, Option<String>, String, i64) =
        sqlx::query_as("SELECT hook, plugin, event_id, error, rolled_back FROM core_hook_failures")
            .fetch_one(sqlite)
            .await
            .expect("rollback failure audit row");
    assert_eq!(row.0, "message.created");
    assert_eq!(row.1, "demo_echo");
    assert_eq!(row.2.as_deref(), Some("$demo-boom"));
    assert!(row.3.contains("fail_on_text"), "{}", row.3);
    assert_eq!(row.4, 1);

    let output = logs();
    let failure_line = output
        .lines()
        .find(|line| line.contains("$demo-boom") && line.contains("hook handler failed"))
        .unwrap_or_else(|| panic!("missing rollback failure log for $demo-boom:\n{output}"));
    assert!(failure_line.contains("plugin=demo_echo"), "{failure_line}");
    assert!(
        !failure_line.contains("plugin=\"demo_echo\""),
        "{failure_line}"
    );
    assert!(
        failure_line.contains("hook=message.created"),
        "{failure_line}"
    );
    assert!(failure_line.contains("rolled_back=true"), "{failure_line}");
    assert!(failure_line.contains("fail_on_text"), "{failure_line}");
    assert!(
        !output.lines().any(|line| {
            line.contains("$demo-boom") && line.contains("demo_echo observed message")
        }),
        "rolled back message must not reach post-commit: {output}"
    );
    db.close().await;
}

#[tokio::test]
async fn uninstall_drops_only_plugin_table_and_reinstall_is_clean() {
    let db = TestDb::create("uninstall").await;
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    let hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loader = loader_with_builtins(db.pool.clone(), hooks.clone());
    let config = opt_in_config();

    db.pool
        .execute("CREATE TABLE foreign_data (value TEXT NOT NULL)")
        .await
        .expect("create unrelated table");
    db.pool
        .execute("INSERT INTO foreign_data (value) VALUES ('keep-me')")
        .await
        .expect("seed unrelated table");

    loader
        .install(&descriptor, &config)
        .await
        .expect("install demo_echo");
    Ingestor::with_hooks(&db.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &[normalized("$demo-first", "first")])
        .await
        .expect("first ingest");
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM demo_echo_seen_messages").await,
        1
    );

    loader
        .uninstall(&descriptor, false)
        .await
        .expect("uninstall demo_echo");
    assert_eq!(
        sqlite_scalar(
            &db.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'demo_echo_seen_messages'"
        )
        .await,
        0
    );
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM foreign_data").await,
        1
    );
    let kept: String = {
        let DbPool::Sqlite(sqlite) = &db.pool else {
            unreachable!("these tests use SQLite")
        };
        sqlx::query_scalar("SELECT value FROM foreign_data")
            .fetch_one(sqlite)
            .await
            .unwrap()
    };
    assert_eq!(kept, "keep-me");
    assert!(loader.list().await.unwrap().is_empty());
    assert!(hooks.subscribed_events().is_empty());

    // Hooks are unsubscribed after uninstall, so ingest no longer touches the
    // dropped plugin table.
    Ingestor::with_hooks(&db.pool, hooks.clone())
        .ingest(SOURCE_ID, "live", &[normalized("$demo-while-off", "off")])
        .await
        .expect("ingest after uninstall");

    loader
        .install(&descriptor, &config)
        .await
        .expect("reinstall demo_echo");
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM demo_echo_seen_messages").await,
        0
    );
    Ingestor::with_hooks(&db.pool, hooks)
        .ingest(SOURCE_ID, "live", &[normalized("$demo-second", "second")])
        .await
        .expect("ingest after reinstall");
    let rows = seen_rows(&db.pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "$demo-second");
    db.close().await;
}

#[tokio::test]
async fn builtin_opt_in_is_required_for_install_and_load_enabled() {
    let db = TestDb::create("opt-in").await;
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    let hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loader = loader_with_builtins(db.pool.clone(), hooks.clone());

    let error = loader
        .install(&descriptor, &AppConfig::default())
        .await
        .expect_err("without builtin_plugins opt-in install must fail");
    assert!(matches!(error, PluginError::BuiltinNotEnabled(name) if name == "demo_echo"));
    assert_eq!(
        sqlite_scalar(
            &db.pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'demo_echo_seen_messages'"
        )
        .await,
        0
    );
    assert!(hooks.subscribed_events().is_empty());

    let config = opt_in_config();
    loader
        .install(&descriptor, &config)
        .await
        .expect("opt-in install succeeds");
    assert_eq!(hooks.subscribed_events().len(), 2);

    // A fresh startup without the opt-in must refuse to attach handlers.
    let fresh_hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let fresh_loader = loader_with_builtins(db.pool.clone(), fresh_hooks.clone());
    let plugins_dir = repo_plugin_dir()
        .parent()
        .expect("plugins dir has parent")
        .to_path_buf();
    let error = fresh_loader
        .load_enabled(&plugins_dir, &AppConfig::default())
        .await
        .expect_err("load_enabled requires builtin_plugins opt-in");
    assert!(matches!(error, PluginError::BuiltinNotEnabled(name) if name == "demo_echo"));
    assert!(fresh_hooks.subscribed_events().is_empty());

    // With the opt-in, fresh startup restores persisted enabled subscriptions.
    let loaded_hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loaded_loader = loader_with_builtins(db.pool.clone(), loaded_hooks.clone());
    loaded_loader
        .load_enabled(&plugins_dir, &config)
        .await
        .expect("load_enabled with opt-in");
    assert_eq!(loaded_hooks.subscribed_events().len(), 2);
    db.close().await;
}

#[tokio::test]
async fn ingest_send_triggers_demo_hooks_once_per_transaction() {
    let db = TestDb::create("send").await;
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    let hooks = HookEngine::new(db.pool.clone(), HooksConfig::default());
    let loader = loader_with_builtins(db.pool.clone(), hooks.clone());
    loader
        .install(&descriptor, &opt_in_config())
        .await
        .expect("install demo_echo");

    let event = normalized("$demo-send", "sent through cs");
    let send = SendTxn {
        token_hash: "demo-send-token".into(),
        user_id: "@alice:example.org".into(),
        room_id: ROOM_ID.into(),
        event_type: "m.room.message".into(),
        txn_id: "demo-send-txn".into(),
        event_id: Some(event.event_id.clone()),
    };
    let ingestor = Ingestor::with_hooks(&db.pool, hooks);
    let first = ingestor
        .ingest_send(SOURCE_ID, &event, &send)
        .await
        .expect("ingest_send");
    assert_eq!(first, "$demo-send");
    let repeat = ingestor
        .ingest_send(SOURCE_ID, &event, &send)
        .await
        .expect("repeat ingest_send");
    assert_eq!(repeat, "$demo-send");

    let rows = seen_rows(&db.pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "$demo-send");
    assert_eq!(rows[0].2, "sent through cs");

    let boom = normalized("$demo-send-boom", "BOOM");
    let boom_send = SendTxn {
        token_hash: "demo-send-token".into(),
        user_id: "@alice:example.org".into(),
        room_id: ROOM_ID.into(),
        event_type: "m.room.message".into(),
        txn_id: "demo-send-boom-txn".into(),
        event_id: Some(boom.event_id.clone()),
    };
    let error = ingestor
        .ingest_send(SOURCE_ID, &boom, &boom_send)
        .await
        .expect_err("ingest_send BOOM must roll back");
    assert!(error.to_string().contains("fail_on_text"), "{error}");
    assert_eq!(
        sqlite_scalar(&db.pool, "SELECT COUNT(*) FROM events").await,
        1
    );
    let rows = seen_rows(&db.pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "$demo-send");
    let DbPool::Sqlite(sqlite) = &db.pool else {
        unreachable!("these tests use SQLite")
    };
    let failure: (String, String, Option<String>, i64) =
        sqlx::query_as("SELECT hook, plugin, event_id, rolled_back FROM core_hook_failures")
            .fetch_one(sqlite)
            .await
            .expect("ingest_send rollback audit row");
    assert_eq!(failure.0, "message.created");
    assert_eq!(failure.1, "demo_echo");
    assert_eq!(failure.2.as_deref(), Some("$demo-send-boom"));
    assert_eq!(failure.3, 1);
    db.close().await;
}

// Compile-time check that the descriptor exposes the expected manifest fields.
#[test]
fn manifest_declares_builtin_table_and_pre_post_hooks() {
    let descriptor = load_manifest(&repo_plugin_dir()).expect("load demo_echo manifest");
    let manifest: &PluginManifest = &descriptor.manifest;
    assert_eq!(manifest.name, "demo_echo");
    assert_eq!(manifest.kind, se_memory_core::plugins::PluginKind::Builtin);
    assert_eq!(manifest.tables, vec!["demo_echo_seen_messages".to_string()]);
    assert_eq!(
        manifest.config_schema.as_deref(),
        Some("config.schema.json")
    );
    assert_eq!(manifest.hooks.len(), 2);
    assert!(manifest.hooks.iter().all(|hook| hook.handler == "internal"));
    let names: Vec<_> = manifest
        .hooks
        .iter()
        .map(|hook| hook.event.as_str())
        .collect();
    assert_eq!(names, vec!["message.created", "message.created"]);
}
