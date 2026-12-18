//! Task 28 release hardening:
//! - loopback bind defaults + mandatory bearer for non-loopback exposure
//! - secret redaction in URLs / importer diagnostics / tailer parser errors /
//!   AI/Jira Debug and HTTP errors
//! - 0600 permission check for real Matrix appservice registration files
//! - plugin DDL guard regression cases
//! - SQLite + CAS backup/restore roundtrip on a clean directory
//! - ignored synthetic-corpus perf/scale benchmarks (batch ingest, multi-project
//!   JOIN vs materialized `message_projects`, 10k/100k SQLite scale probe)

#[path = "support/synthetic.rs"]
mod synthetic;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use se_memory_core::backup::{BACKUP_DATABASE_FILE, BACKUP_FILES_DIR, run_backup, run_restore};
use se_memory_core::bootstrap::bootstrap;
use se_memory_core::config::{AppConfig, ConfigError};
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::new_ulid;
use se_memory_core::plugins::{PluginError, validate_migration_sql};
use se_memory_core::repo::{FileRecord, MessageFilters, Repository};
use se_memory_core::sink::matrix_cs::{RegistryError, load_and_register};
use se_memory_core::transcript::{HARNESS_CLAUDE_CODE, TranscriptParser};
use serde_json::json;

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-release-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create temp test dir");
    path
}

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

async fn fresh_pool(config: &AppConfig) -> DbPool {
    db::init(config, &migrations_dir())
        .await
        .expect("init sqlite db")
}

fn sqlite_config(db_path: &Path) -> AppConfig {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = db_path.to_string_lossy().into_owned();
    config
}

#[test]
fn default_bind_is_loopback_and_non_loopback_requires_bearer_env() {
    let cfg = AppConfig::load_from_str("{}").expect("defaults");
    assert_eq!(cfg.server.bind, "127.0.0.1");
    let info = bootstrap(&cfg).expect("bootstrap");
    assert!(info.bind.is_loopback(), "default bind must be loopback");
    assert_eq!(info.appservice_port, 8080);
    assert_eq!(info.api_port, 8085);
    assert_eq!(info.mcp_port, 8090);

    let mut exposed = AppConfig::default();
    exposed.server.bind = "0.0.0.0".into();
    exposed.server.mcp_bearer_env = None;
    let err = exposed.validate().unwrap_err();
    assert!(matches!(err, ConfigError::UnsafeBind(_)), "{err:?}");
    assert!(err.to_string().contains("non-loopback"), "{err}");

    exposed.server.mcp_bearer_env = Some("CHATSINK_MCP_TOKEN".into());
    assert!(exposed.validate().is_ok());

    let mut ipv6_exposed = AppConfig::default();
    ipv6_exposed.server.bind = "::".into();
    assert!(ipv6_exposed.validate().is_ok());
    assert!(!bootstrap(&ipv6_exposed).unwrap().bind.is_loopback());
}

#[test]
fn endpoint_urls_reject_credentials_query_and_fragment() {
    for url in [
        "http://user:pass@127.0.0.1:8081/v1",
        "http://127.0.0.1:8081/v1?key=secret",
        "http://127.0.0.1:8081/v1#frag",
        "http://",
    ] {
        let mut cfg = AppConfig::default();
        cfg.ai.base_url = url.to_string();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, ConfigError::InvalidAi(_)), "{url}: {err:?}");
        let text = err.to_string();
        assert!(!text.contains("user:pass"), "{url}: {text}");
        assert!(!text.contains("key=secret"), "{url}: {text}");
    }

    let mut qdrant = AppConfig::default();
    qdrant.vectorizer.backend = "qdrant".into();
    qdrant.vectorizer.qdrant_url = Some("http://user:pass@127.0.0.1:6334".into());
    assert!(matches!(
        qdrant.validate(),
        Err(ConfigError::InvalidVectorizer(_))
    ));
    qdrant.vectorizer.qdrant_url = Some("http://127.0.0.1:6334".into());
    assert!(qdrant.validate().is_ok());
}

#[test]
fn shipped_config_and_connector_driver_validate() {
    use se_memory_core::backfill::{DriverMode, load_configured_drivers};

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("core is inside repo root");
    let config = AppConfig::load_from_path(&repo_root.join("config.yaml"))
        .expect("root config.yaml must stay valid");
    assert_eq!(config.server.bind, "127.0.0.1");
    assert!(bootstrap(&config).unwrap().bind.is_loopback());
    assert_eq!(config.db.driver, "sqlite");

    let drivers = load_configured_drivers(&repo_root.join("matrix_connectors"))
        .expect("telegram connector driver.yaml must stay valid");
    assert_eq!(drivers.len(), 1);
    assert_eq!(drivers[0].mode(), DriverMode::ConfigOnly);
}

#[tokio::test]
async fn backup_rejects_non_sqlite_driver_with_documented_dump_commands() {
    let mut config = AppConfig::default();
    config.db.driver = "postgres".into();
    let err = run_backup(&config, Path::new("never-created"))
        .await
        .expect_err("postgres backup is documented, not executed by CLI");
    let text = err.to_string();
    assert!(
        text.contains("pg_dump") && text.contains("mysqldump"),
        "{text}"
    );
    assert!(
        !Path::new("never-created").exists(),
        "unsupported driver must fail before creating output dirs"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn real_registration_tokens_require_0600_and_placeholders_are_exempt() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("registration-perms");
    let cfg = sqlite_config(&dir.join("db.sqlite"));
    let pool = fresh_pool(&cfg).await;
    let connectors = dir.join("connectors");

    let real_dir = connectors.join("telegram");
    std::fs::create_dir_all(&real_dir).unwrap();
    let real_path = real_dir.join("registration.yaml");
    std::fs::write(
        &real_path,
        "id: telegram-as\nas_token: real-secret-token\nsender_localpart: telegrambot\nnamespaces:\n  users:\n    - exclusive: false\n      regex: \"@telegram_.*:localhost\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&real_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let err = load_and_register(&pool, &connectors).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InsecurePermissions(_)),
        "{err:?}"
    );
    assert!(err.to_string().contains("0600"), "{err}");

    std::fs::set_permissions(&real_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(load_and_register(&pool, &connectors).await.unwrap(), 1);

    // Tracked placeholder stub (REPLACE_ME_*) is exempt even at git checkout mode.
    let stub_dir = connectors.join("placeholder");
    std::fs::create_dir_all(&stub_dir).unwrap();
    let stub_path = stub_dir.join("registration.yaml");
    std::fs::write(
        &stub_path,
        "id: placeholder-as\nas_token: REPLACE_ME_placeholder_token\nsender_localpart: placeholder\nnamespaces:\n  users: []\n",
    )
    .unwrap();
    std::fs::set_permissions(&stub_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(load_and_register(&pool, &connectors).await.unwrap(), 2);

    pool.close().await;
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn plugin_ddl_guard_rejects_foreign_prefix_drop_multistatement_and_injection() {
    let tables = vec!["demo_items".to_string()];
    assert!(
        validate_migration_sql(
            "demo",
            &tables,
            "install.sql",
            "CREATE TABLE demo_items(id TEXT PRIMARY KEY); CREATE INDEX demo_items_idx ON demo_items(id);",
        )
        .is_ok()
    );
    let forbidden = [
        // foreign prefix / unwhitelisted table
        "CREATE TABLE other_items(id TEXT)",
        "CREATE TABLE demo_other(id TEXT)",
        "CREATE TABLE main.demo_items(id TEXT)",
        "DROP TABLE core_plugins",
        "DROP TABLE IF EXISTS messages",
        "ALTER TABLE core_plugins ADD COLUMN pwned TEXT",
        "ALTER TABLE messages RENAME TO demo_items",
        // index name/table bypasses
        "CREATE INDEX foreign_idx ON demo_items(id)",
        "CREATE INDEX demo_idx ON messages(chat_id)",
        // multi-statement / injection chains
        "CREATE TABLE demo_items(id TEXT); DROP TABLE core_plugins",
        "CREATE TABLE demo_items(id TEXT); DROP TABLE messages;",
        "CREATE TABLE demo_items(id TEXT); INSERT INTO messages(event_id) VALUES ('x')",
        "CREATE TABLE demo_items(id TEXT);\n-- comment\nDROP TABLE core_plugins",
        "CREATE TABLE demo_items(id TEXT); ALTER TABLE core_plugins RENAME TO x",
        // data-source/other statement kinds
        "CREATE TABLE demo_items AS SELECT * FROM messages",
        "CREATE TABLE demo_items LIKE messages",
        "CREATE TABLE demo_items CLONE core_plugins",
        "DROP VIEW demo_items",
        "CREATE VIEW demo_view AS SELECT 1",
        "PRAGMA writable_schema=ON",
        "INSERT INTO demo_items(id) VALUES ('1')",
        // malformed / trailing garbage
        "CREATE TABLE demo_items(id TEXT); THIS IS NOT SQL",
    ];
    for sql in forbidden {
        let err = validate_migration_sql("demo", &tables, "unsafe.sql", sql)
            .expect_err(&format!("must reject: {sql}"));
        assert!(
            matches!(err, PluginError::UnsafeMigration { .. }),
            "expected UnsafeMigration for {sql}, got {err:?}"
        );
    }
}

#[tokio::test]
async fn backup_and_restore_roundtrip_sqlite_and_cas_on_clean_directory() {
    let dir = temp_dir("backup-restore");
    let live_dir = dir.join("live");
    let db_path = live_dir.join("chatsink.db");
    let files_dir = live_dir.join("files");
    let mut config = sqlite_config(&db_path);
    config.files_dir = files_dir.to_string_lossy().into_owned();
    config.logging.file = live_dir.join("logs/app.log").to_string_lossy().into_owned();
    std::fs::create_dir_all(&files_dir).unwrap();
    std::fs::create_dir_all(live_dir.join("logs")).unwrap();
    std::fs::write(live_dir.join("logs/app.log"), "log must not be backed up\n").unwrap();

    let pool = fresh_pool(&config).await;
    Repository::new(&pool)
        .upsert_source(&se_memory_core::repo::Source {
            source_id: "matrix:test".into(),
            source_type: "matrix".into(),
            external_id: Some("test".into()),
            display_name: Some("backup test".into()),
            avatar_sha256: None,
            config: None,
            created_at: "2026-12-18T00:00:00Z".into(),
            updated_at: "2026-12-18T00:00:00Z".into(),
        })
        .await
        .unwrap();
    let event = NormalizedEvent::from_matrix(
        "matrix:test",
        "live",
        json!({
            "event_id": "$backup-event-1",
            "room_id": "!backup-room:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 1_700_000_000_000i64,
            "content": {"msgtype": "m.text", "body": "backup roundtrip payload"}
        }),
        None,
    )
    .unwrap();
    let report = Ingestor::new(&pool)
        .ingest("matrix:test", "live", &[event])
        .await
        .unwrap();
    assert_eq!(report.inserted_events, 1);

    let cas_bytes = b"backup cas original bytes";
    let sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(cas_bytes));
    let disk_path = format!("{}/{}/{sha}.bin", &sha[..2], &sha[2..4]);
    let cas_path = files_dir.join(&disk_path);
    std::fs::create_dir_all(cas_path.parent().unwrap()).unwrap();
    std::fs::write(&cas_path, cas_bytes).unwrap();
    Repository::new(&pool)
        .insert_file(&FileRecord {
            sha256: sha.clone(),
            disk_path: disk_path.clone(),
            thumb_path: None,
            mime_type: "application/octet-stream".into(),
            size_bytes: cas_bytes.len() as i64,
            width: None,
            height: None,
            duration_ms: None,
            created_at: "2026-12-18T00:00:00Z".into(),
        })
        .await
        .unwrap();
    pool.close().await;

    let backup_dir = dir.join("backup");
    let manifest = run_backup(&config, &backup_dir).await.expect("backup");
    assert!(backup_dir.join(BACKUP_DATABASE_FILE).is_file());
    assert!(backup_dir.join("manifest.json").is_file());
    assert_eq!(manifest.cas_files, 1);
    assert_eq!(manifest.cas_bytes, cas_bytes.len() as u64);
    assert!(backup_dir.join(BACKUP_FILES_DIR).join(&disk_path).is_file());
    assert!(!backup_dir.join("logs").exists());
    assert!(!backup_dir.join("app.log").exists());

    // Restore into a clean directory/config.
    let restored_dir = dir.join("restored");
    let restored_db = restored_dir.join("chatsink.db");
    let restored_files = restored_dir.join("files");
    let mut restored_config = sqlite_config(&restored_db);
    restored_config.files_dir = restored_files.to_string_lossy().into_owned();
    restored_config.logging.file = restored_dir
        .join("logs/app.log")
        .to_string_lossy()
        .into_owned();
    let restored_manifest = run_restore(&restored_config, &backup_dir)
        .await
        .expect("restore");
    assert_eq!(restored_manifest, manifest);
    assert!(restored_db.is_file());
    assert_eq!(
        std::fs::read(restored_files.join(&disk_path)).unwrap(),
        cas_bytes
    );
    assert!(!restored_dir.join("logs/app.log").exists());

    // Second restore into the same (now non-clean) location must be refused.
    let err = run_restore(&restored_config, &backup_dir)
        .await
        .expect_err("restore must not clobber existing DB");
    assert!(err.to_string().contains("already exists"), "{err}");

    // Restored database is usable and still writable through the normal ingest path.
    let restored_pool = db::init(&restored_config, &migrations_dir())
        .await
        .expect("init restored db");
    let repository = Repository::new(&restored_pool);
    let messages = repository
        .list_messages(&MessageFilters {
            chat_id: None,
            project_id: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].text_body.as_deref(),
        Some("backup roundtrip payload")
    );
    let file = repository.get_file(&sha).await.unwrap().expect("file row");
    assert_eq!(file.disk_path, disk_path);
    let extra = NormalizedEvent::from_matrix(
        "matrix:test",
        "live",
        json!({
            "event_id": "$backup-event-2",
            "room_id": "!backup-room:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 1_700_000_001_000i64,
            "content": {"msgtype": "m.text", "body": "post-restore write"}
        }),
        None,
    )
    .unwrap();
    let extra_report = Ingestor::new(&restored_pool)
        .ingest("matrix:test", "live", &[extra])
        .await
        .unwrap();
    assert_eq!(extra_report.inserted_events, 1);
    restored_pool.close().await;
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn tailer_parser_error_does_not_echo_line_secret() {
    let secret = "sk-tailer-do-not-log-123";
    let line = format!(r#"{{"type":"user","api_key":"{secret}", BROKEN"#);
    let mut parser = TranscriptParser::new(HARNESS_CLAUDE_CODE, Some(Path::new("/tmp/s.jsonl")));
    let err = parser.parse_line(&line).unwrap_err().to_string();
    assert!(!err.contains(secret), "secret leaked: {err}");
    assert!(err.contains("malformed JSON"), "{err}");
}

#[test]
fn tailer_scan_logs_do_not_echo_malformed_line_secret() {
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    struct Guard(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Guard {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Buffer {
        type Writer = Guard;
        fn make_writer(&'a self) -> Self::Writer {
            Guard(Arc::clone(&self.0))
        }
    }

    let dir = temp_dir("tailer-log");
    let claude = dir.join("claude");
    let codex = dir.join("codex");
    let project = claude.join("proj");
    std::fs::create_dir_all(&project).unwrap();
    let secret = "sk-tailer-log-secret-456";
    std::fs::write(
        project.join("sess.jsonl"),
        format!("{{\"type\":\"user\",\"api_key\":\"{secret}\", BROKEN\n"),
    )
    .unwrap();
    let mut cfg = AppConfig::default();
    cfg.db.driver = "sqlite".into();
    cfg.db.sqlite.path = dir.join("db.sqlite").to_string_lossy().into_owned();
    cfg.tailer.claude_projects_dir = claude.to_string_lossy().into_owned();
    cfg.tailer.codex_sessions_dir = codex.to_string_lossy().into_owned();
    let pool = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fresh_pool(&cfg));
    let tailer = se_memory_core::tailer::Tailer::new(pool.clone(), cfg.tailer.clone());
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(buffer.clone())
        .finish();
    let report = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let _guard = tracing::subscriber::set_default(subscriber);
            tailer.scan_once().await
        })
        .unwrap();
    assert_eq!(report.errors, 1);
    let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(
        !logs.contains(secret),
        "tailer log leaked malformed line secret: {logs}"
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(pool.close());
    std::fs::remove_dir_all(&dir).ok();
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn ai_client_debug_and_http_error_redact_api_key() {
    use se_memory_core::ai::{AiClient, AiRequest};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let secret = "sk-release-hardening-ai-secret";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 8192];
        let _ = socket.read(&mut buf).await;
        let body = format!("upstream failure echoing {secret}");
        let response = format!(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = socket.write_all(response.as_bytes()).await;
        let _ = socket.shutdown().await;
    });
    let ai = se_memory_core::config::AiConfig {
        enabled: true,
        base_url: format!("http://{addr}/v1"),
        api_key_env: Some("SE_MEMORY_HARDENING_AI_KEY".into()),
        model: "test-model".into(),
        request_timeout_s: 5,
        ..Default::default()
    };
    let lookup = |name: &str| (name == "SE_MEMORY_HARDENING_AI_KEY").then(|| secret.to_string());
    let client = AiClient::from_config(&ai, &lookup).expect("client");
    assert!(client.is_enabled());
    let debug = format!("{client:?}");
    assert!(!debug.contains(secret), "Debug leaked key: {debug}");

    let error = client
        .complete(&AiRequest::new("prompt", json!({}), "test-model"))
        .await
        .expect_err("503 must fail");
    let text = error.to_string();
    assert!(!text.contains(secret), "error leaked key: {text}");
    assert!(text.contains("[REDACTED]"), "{text}");
    server.await.ok();
}

#[cfg(feature = "jira")]
#[test]
fn jira_auth_and_client_debug_redact_credentials() {
    use se_memory_core::jira::{JiraAuth, JiraClient, JiraSettings};
    use se_memory_core::plugins::load_manifest;

    let plugin_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../plugins/jira_connector");
    let descriptor = load_manifest(&plugin_dir).expect("jira plugin manifest");
    let settings = JiraSettings::from_descriptor(&descriptor).expect("jira settings");
    let email = "release-jira-user@example.test";
    let token = "release-jira-secret-token";
    let lookup = |name: &str| match name {
        "JIRA_EMAIL" => Some(email.to_string()),
        "JIRA_API_TOKEN" => Some(token.to_string()),
        _ => None,
    };
    let auth = JiraAuth::resolve(&settings, &lookup).expect("jira auth");
    let auth_debug = format!("{auth:?}");
    assert!(
        !auth_debug.contains(token) && !auth_debug.contains(email),
        "{auth_debug}"
    );
    let client = JiraClient::new(&settings, auth).expect("jira client");
    let client_debug = format!("{client:?}");
    assert!(
        !client_debug.contains(token) && !client_debug.contains(email),
        "{client_debug}"
    );
}

// ---------------------------------------------------------------------------
// Performance / scale benches (ignored by default; run explicitly in release).
// ---------------------------------------------------------------------------

#[ignore = "perf bench: synthetic batch ingest (run with --release -- --ignored --nocapture)"]
#[tokio::test]
async fn synthetic_batch_ingest_bench() {
    let dir = temp_dir("bench-ingest");
    let config = sqlite_config(&dir.join("bench.db"));
    let pool = fresh_pool(&config).await;
    let spec = synthetic::SyntheticSpec {
        total: 10_000,
        chats: 20,
        senders: 100,
        batch_size: 200,
        prefix: "bench-ingest".into(),
    };
    let result = synthetic::ingest_synthetic(&pool, "matrix:synthetic", "live", &spec).await;
    assert_eq!(result.inserted, spec.total);
    let rate = spec.total as f64 / result.elapsed.as_secs_f64();
    let db_bytes = std::fs::metadata(&config.db.sqlite.path)
        .map(|meta| meta.len())
        .unwrap_or(0);
    eprintln!(
        "BATCH_INGEST total={} batch_size={} elapsed_ms={} rate_msg_s={:.1} db_bytes={}",
        spec.total,
        spec.batch_size,
        result.elapsed.as_millis(),
        rate,
        db_bytes
    );
    pool.close().await;
    std::fs::remove_dir_all(&dir).ok();
}

#[ignore = "perf bench: SQLite scale probe 10k/100k (run with --release -- --ignored --nocapture)"]
#[tokio::test]
async fn sqlite_scale_probe_10k_100k() {
    for total in [10_000usize, 100_000usize] {
        let dir = temp_dir(&format!("scale-{total}"));
        let config = sqlite_config(&dir.join("scale.db"));
        let pool = fresh_pool(&config).await;
        let spec = synthetic::SyntheticSpec {
            total,
            chats: 50,
            senders: 500,
            batch_size: 500,
            prefix: format!("scale{total}"),
        };
        let result = synthetic::ingest_synthetic(&pool, "matrix:synthetic", "live", &spec).await;
        assert_eq!(result.inserted, total);
        let rate = total as f64 / result.elapsed.as_secs_f64();
        let db_bytes = std::fs::metadata(&config.db.sqlite.path)
            .map(|meta| meta.len())
            .unwrap_or(0);
        let messages: i64 = match &pool {
            DbPool::Sqlite(sqlite) => sqlx::query_scalar("SELECT COUNT(*) FROM messages")
                .fetch_one(sqlite)
                .await
                .unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(messages, total as i64);

        // Representative read: latest page and filtered project JOIN query.
        let repo = Repository::new(&pool);
        let list_started = std::time::Instant::now();
        let page = repo
            .list_messages(&MessageFilters {
                chat_id: None,
                project_id: None,
                limit: Some(50),
            })
            .await
            .unwrap();
        let list_elapsed = list_started.elapsed();
        assert_eq!(page.len(), 50);
        eprintln!(
            "SCALE total={} elapsed_ms={} rate_msg_s={:.1} db_bytes={} list50_ms={}",
            total,
            result.elapsed.as_millis(),
            rate,
            db_bytes,
            list_elapsed.as_millis()
        );
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[ignore = "perf bench: multi-project JOIN vs materialized message_projects (run with --release -- --ignored --nocapture)"]
#[tokio::test]
async fn multi_project_join_vs_materialized_bench() {
    let dir = temp_dir("bench-multiproject");
    let config = sqlite_config(&dir.join("bench.db"));
    let pool = fresh_pool(&config).await;
    let total = 20_000usize;
    let chats = 20usize;
    let spec = synthetic::SyntheticSpec {
        total,
        chats,
        senders: 100,
        batch_size: 200,
        prefix: "multiproject".into(),
    };
    let result = synthetic::ingest_synthetic(&pool, "matrix:synthetic", "live", &spec).await;
    assert_eq!(result.inserted, total);

    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };
    for project_id in ["proj-alpha", "proj-beta"] {
        sqlx::query(
            "INSERT INTO projects (project_id, name, description, status, created_at, updated_at) VALUES (?, ?, NULL, 'active', ?, ?)",
        )
        .bind(project_id)
        .bind(project_id)
        .bind("2026-12-18T00:00:00Z")
        .bind("2026-12-18T00:00:00Z")
        .execute(sqlite)
        .await
        .unwrap();
    }
    let projects = se_memory_core::projects::ProjectRepository::new(&pool);
    for index in 0..chats {
        let chat_id = format!("!room-{index}:localhost");
        for project_id in ["proj-alpha", "proj-beta"] {
            projects
                .assign_chat(project_id, &chat_id, "primary", None)
                .await
                .unwrap();
        }
    }
    // Multi-project chats must not carry a stale fast-path project_id.
    let fast_path_non_null: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE project_id IS NOT NULL")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(fast_path_non_null, 0);

    // Measure materialization write overhead once.
    let mat_started = std::time::Instant::now();
    sqlx::query("DROP TABLE IF EXISTS message_projects")
        .execute(sqlite)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE message_projects (event_id VARCHAR(255) NOT NULL, project_id VARCHAR(255) NOT NULL, PRIMARY KEY (event_id, project_id))",
    )
    .execute(sqlite)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO message_projects (event_id, project_id) SELECT m.event_id, pc.project_id FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id",
    )
    .execute(sqlite)
    .await
    .unwrap();
    sqlx::query(
        "CREATE INDEX message_projects_project_event ON message_projects(project_id, event_id)",
    )
    .execute(sqlite)
    .await
    .unwrap();
    let materialize_ms = mat_started.elapsed().as_millis();

    let join_page_sql = "SELECT m.event_id FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id WHERE pc.project_id = ? AND NOT m.is_deleted ORDER BY m.origin_server_ts DESC, m.event_id DESC LIMIT 100";
    let mat_page_sql = "SELECT m.event_id FROM messages m JOIN message_projects mp ON mp.event_id = m.event_id WHERE mp.project_id = ? AND NOT m.is_deleted ORDER BY m.origin_server_ts DESC, m.event_id DESC LIMIT 100";
    let join_count_sql = "SELECT COUNT(*) FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id WHERE pc.project_id = ? AND NOT m.is_deleted";
    let mat_count_sql = "SELECT COUNT(*) FROM messages m JOIN message_projects mp ON mp.event_id = m.event_id WHERE mp.project_id = ? AND NOT m.is_deleted";

    let join_count: i64 = sqlx::query_scalar(join_count_sql)
        .bind("proj-alpha")
        .fetch_one(sqlite)
        .await
        .unwrap();
    let mat_count: i64 = sqlx::query_scalar(mat_count_sql)
        .bind("proj-alpha")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(join_count, total as i64);
    assert_eq!(mat_count, total as i64);

    let join_page: Vec<String> = sqlx::query_scalar(join_page_sql)
        .bind("proj-alpha")
        .fetch_all(sqlite)
        .await
        .unwrap();
    let mat_page: Vec<String> = sqlx::query_scalar(mat_page_sql)
        .bind("proj-alpha")
        .fetch_all(sqlite)
        .await
        .unwrap();
    assert_eq!(join_page, mat_page, "both paths must return identical page");

    let iterations = 20usize;
    let mut join_page_us = Vec::new();
    let mut mat_page_us = Vec::new();
    let mut join_count_us = Vec::new();
    let mut mat_count_us = Vec::new();
    for _ in 0..iterations {
        let started = std::time::Instant::now();
        let _: Vec<String> = sqlx::query_scalar(join_page_sql)
            .bind("proj-alpha")
            .fetch_all(sqlite)
            .await
            .unwrap();
        join_page_us.push(started.elapsed().as_micros());
        let started = std::time::Instant::now();
        let _: Vec<String> = sqlx::query_scalar(mat_page_sql)
            .bind("proj-alpha")
            .fetch_all(sqlite)
            .await
            .unwrap();
        mat_page_us.push(started.elapsed().as_micros());
        let started = std::time::Instant::now();
        let _: i64 = sqlx::query_scalar(join_count_sql)
            .bind("proj-alpha")
            .fetch_one(sqlite)
            .await
            .unwrap();
        join_count_us.push(started.elapsed().as_micros());
        let started = std::time::Instant::now();
        let _: i64 = sqlx::query_scalar(mat_count_sql)
            .bind("proj-alpha")
            .fetch_one(sqlite)
            .await
            .unwrap();
        mat_count_us.push(started.elapsed().as_micros());
    }
    let median = |values: &mut Vec<u128>| -> u128 {
        values.sort_unstable();
        values[values.len() / 2]
    };
    eprintln!(
        "MULTI_PROJECT total={} projects=2 chats={} materialize_ms={} join_page_med_us={} mat_page_med_us={} join_count_med_us={} mat_count_med_us={}",
        total,
        chats,
        materialize_ms,
        median(&mut join_page_us),
        median(&mut mat_page_us),
        median(&mut join_count_us),
        median(&mut mat_count_us),
    );
    pool.close().await;
    std::fs::remove_dir_all(&dir).ok();
}
