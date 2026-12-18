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

use se_memory_core::backup::{
    BACKUP_DATABASE_FILE, BACKUP_FILES_DIR, BACKUP_MANIFEST_FILE, BackupManifest, backup_sqlite,
    restore_cas, run_backup, run_restore,
};
use se_memory_core::bootstrap::bootstrap;
use se_memory_core::config::{AppConfig, ConfigError};
use se_memory_core::db::{self, DbPool};
use se_memory_core::importers::{ImportKind, ImportOptions, import_path};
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

async fn live_backup_fixture(root: &Path, cas_files: &[(&str, &[u8])]) -> AppConfig {
    let db_path = root.join("live/chatsink.db");
    let files_dir = root.join("live/files");
    let mut config = sqlite_config(&db_path);
    config.files_dir = files_dir.to_string_lossy().into_owned();
    let pool = fresh_pool(&config).await;
    pool.close().await;
    for (relative, bytes) in cas_files {
        let path = files_dir.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
    }
    config
}

fn copy_dir_recursive(source: &Path, dest: &Path) {
    std::fs::create_dir_all(dest).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let target = dest.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

fn read_manifest(dir: &Path) -> BackupManifest {
    serde_json::from_str(&std::fs::read_to_string(dir.join(BACKUP_MANIFEST_FILE)).unwrap()).unwrap()
}

fn write_manifest(dir: &Path, manifest: &BackupManifest) {
    std::fs::write(
        dir.join(BACKUP_MANIFEST_FILE),
        serde_json::to_vec_pretty(manifest).unwrap(),
    )
    .unwrap();
}

fn assert_no_staging_leftovers(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        assert!(
            !name.contains(".tmp") && !name.contains(".restore"),
            "staging leftover must be cleaned up: {name}"
        );
    }
}

async fn assert_restore_fails_without_target(
    config: &AppConfig,
    backup_dir: &Path,
    message_part: &str,
) -> String {
    let err = run_restore(config, backup_dir)
        .await
        .expect_err("tampered backup must be rejected");
    let text = err.to_string();
    assert!(
        text.contains(message_part),
        "error should mention '{message_part}': {text}"
    );
    assert!(
        !Path::new(&config.db.sqlite.path).exists(),
        "target database must not be created on failed restore"
    );
    assert!(
        !Path::new(&config.files_dir).exists(),
        "target files_dir must not be created on failed restore"
    );
    assert_no_staging_leftovers(
        Path::new(&config.db.sqlite.path)
            .parent()
            .unwrap_or_else(|| Path::new(".")),
    );
    text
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

    fn write_reg(connectors: &Path, name: &str, contents: &str, mode: u32) -> PathBuf {
        let connector_dir = connectors.join(name);
        std::fs::create_dir_all(&connector_dir).unwrap();
        let path = connector_dir.join("registration.yaml");
        std::fs::write(&path, contents).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        path
    }

    let real = "id: telegram-as\nas_token: real-as-secret-token\nhs_token: real-hs-secret-token\nsender_localpart: telegrambot\nnamespaces:\n  users:\n    - exclusive: false\n      regex: \"@telegram_.*:localhost\"\n";
    let path = write_reg(&connectors, "telegram", real, 0o644);
    let err = load_and_register(&pool, &connectors).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InsecurePermissions(_)),
        "{err:?}"
    );
    let text = err.to_string();
    assert!(text.contains("0600"), "{text}");
    assert!(
        !text.contains("real-as-secret-token") && !text.contains("real-hs-secret-token"),
        "token leaked in error: {text}"
    );

    // 0600 and stricter 0400 are accepted; no token appears in errors.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(load_and_register(&pool, &connectors).await.unwrap(), 1);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    assert_eq!(load_and_register(&pool, &connectors).await.unwrap(), 1);

    // Both-token placeholder stub is exempt even at git checkout mode 0644.
    let connectors2 = dir.join("connectors-placeholder");
    write_reg(
        &connectors2,
        "placeholder",
        "id: placeholder-as\nas_token: REPLACE_ME_placeholder_as\nhs_token: REPLACE_ME_placeholder_hs\nsender_localpart: placeholder\nnamespaces:\n  users: []\n",
        0o644,
    );
    assert_eq!(load_and_register(&pool, &connectors2).await.unwrap(), 1);

    // Only real token or missing hs_token is NOT a placeholder -> 0644 rejected.
    let mixed1 = dir.join("connectors-mixed1");
    write_reg(
        &mixed1,
        "mixed",
        "id: mixed1-as\nas_token: real-mixed-secret\nhs_token: REPLACE_ME_placeholder_hs\nsender_localpart: mixed1\nnamespaces:\n  users: []\n",
        0o644,
    );
    let err = load_and_register(&pool, &mixed1).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InsecurePermissions(_)),
        "{err:?}"
    );
    assert!(!err.to_string().contains("real-mixed-secret"), "{err}");

    let mixed2 = dir.join("connectors-mixed2");
    write_reg(
        &mixed2,
        "mixed2",
        "id: mixed2-as\nas_token: REPLACE_ME_placeholder_as\nhs_token: real-hs-mixed-secret\nsender_localpart: mixed2\nnamespaces:\n  users: []\n",
        0o644,
    );
    let err = load_and_register(&pool, &mixed2).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InsecurePermissions(_)),
        "{err:?}"
    );
    assert!(!err.to_string().contains("real-hs-mixed-secret"), "{err}");

    let missing_hs = dir.join("connectors-missing-hs");
    write_reg(
        &missing_hs,
        "missing-hs",
        "id: missing-hs-as\nas_token: real-missing-hs-secret\nsender_localpart: missing\nnamespaces:\n  users: []\n",
        0o644,
    );
    let err = load_and_register(&pool, &missing_hs).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InsecurePermissions(_)),
        "{err:?}"
    );
    assert!(!err.to_string().contains("real-missing-hs-secret"), "{err}");

    // Symlink registration is rejected even if the target is a valid 0600 file.
    let symlink_root = dir.join("connectors-symlink");
    let target_dir = dir.join("real-registration");
    std::fs::create_dir_all(&target_dir).unwrap();
    let target_file = target_dir.join("registration.yaml");
    std::fs::write(
        &target_file,
        "id: symlink-as\nas_token: symlink-as-secret-token\nhs_token: symlink-hs-secret-token\nsender_localpart: symlinkbot\nnamespaces:\n  users: []\n",
    )
    .unwrap();
    std::fs::set_permissions(&target_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let link_dir = symlink_root.join("linked");
    std::fs::create_dir_all(&link_dir).unwrap();
    std::os::unix::fs::symlink(&target_file, link_dir.join("registration.yaml")).unwrap();
    let err = load_and_register(&pool, &symlink_root).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::UnsafeRegistration(_)),
        "{err:?}"
    );
    let text = err.to_string();
    assert!(text.contains("symlink"), "{text}");
    assert!(!text.contains("symlink-as-secret-token"), "{text}");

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
    assert!(backup_dir.join(BACKUP_MANIFEST_FILE).is_file());
    assert_eq!(manifest.format_version, 2);
    assert_eq!(manifest.cas_files.len(), 1);
    assert_eq!(manifest.cas_files[0].path, disk_path);
    assert_eq!(manifest.cas_files[0].size_bytes, cas_bytes.len() as u64);
    assert_eq!(manifest.cas_files[0].sha256, sha);
    assert_eq!(manifest.cas_bytes, cas_bytes.len() as u64);
    assert!(backup_dir.join(BACKUP_FILES_DIR).join(&disk_path).is_file());
    assert!(!backup_dir.join("logs").exists());
    assert!(!backup_dir.join("app.log").exists());
    assert_eq!(read_manifest(&backup_dir), manifest);
    // Every manifest CAS digest matches actual backup bytes.
    for entry in &manifest.cas_files {
        let bytes = std::fs::read(backup_dir.join(BACKUP_FILES_DIR).join(&entry.path)).unwrap();
        assert_eq!(bytes.len() as u64, entry.size_bytes);
        let digest = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes));
        assert_eq!(digest, entry.sha256);
    }
    let db_digest = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
        std::fs::read(backup_dir.join(BACKUP_DATABASE_FILE)).unwrap(),
    ));
    assert_eq!(db_digest, manifest.database_sha256);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| {
            std::fs::symlink_metadata(path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode(&backup_dir), 0o700);
        assert_eq!(mode(&backup_dir.join(BACKUP_DATABASE_FILE)), 0o600);
        assert_eq!(mode(&backup_dir.join(BACKUP_MANIFEST_FILE)), 0o600);
        assert_eq!(mode(&backup_dir.join(BACKUP_FILES_DIR)), 0o700);
        assert_eq!(
            mode(&backup_dir.join(BACKUP_FILES_DIR).join(&disk_path)),
            0o600
        );
    }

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
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| {
            std::fs::symlink_metadata(path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode(&restored_db), 0o600);
        assert_eq!(mode(&restored_files), 0o700);
        assert_eq!(mode(&restored_files.join(&disk_path)), 0o600);
    }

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

#[tokio::test]
async fn restore_rejects_tampered_manifest_paths_symlinks_and_cas_mismatches() {
    let dir = temp_dir("backup-tamper");
    let config = live_backup_fixture(
        &dir.join("live"),
        &[
            ("aa/bb/data.bin", b"cas-data-one"),
            ("cc/dd/other.bin", b"cas-data-two"),
        ],
    )
    .await;
    let backup = dir.join("backup");
    let manifest = run_backup(&config, &backup).await.expect("backup");
    let original_manifest = std::fs::read(backup.join(BACKUP_MANIFEST_FILE)).unwrap();
    let original_db = std::fs::read(backup.join(BACKUP_DATABASE_FILE)).unwrap();
    let cas_one = backup.join(BACKUP_FILES_DIR).join("aa/bb/data.bin");
    let original_cas_one = std::fs::read(&cas_one).unwrap();

    let target_dir = dir.join("target");
    let target_db = target_dir.join("chatsink.db");
    let target_files = target_dir.join("files");
    let target_config = {
        let mut cfg = sqlite_config(&target_db);
        cfg.files_dir = target_files.to_string_lossy().into_owned();
        cfg
    };

    // 1. Manifest database_file: relative traversal + absolute path.
    for bad in ["../outside.sqlite", "/etc/passwd"] {
        let mut tampered = manifest.clone();
        tampered.database_file = bad.to_string();
        write_manifest(&backup, &tampered);
        assert_restore_fails_without_target(
            &target_config,
            &backup,
            "unsafe manifest database_file",
        )
        .await;
        assert!(!dir.join("outside.sqlite").exists());
    }
    // 2. Manifest files_dir traversal / absolute.
    for bad in ["../outside-files", "/tmp/outside-files"] {
        let mut tampered = manifest.clone();
        tampered.files_dir = bad.to_string();
        write_manifest(&backup, &tampered);
        assert_restore_fails_without_target(&target_config, &backup, "unsafe manifest files_dir")
            .await;
    }
    // 3. Manifest CAS path traversal / absolute.
    let mut tampered = manifest.clone();
    tampered.cas_files[0].path = "../outside.bin".into();
    write_manifest(&backup, &tampered);
    assert_restore_fails_without_target(&target_config, &backup, "path escapes").await;
    let mut tampered = manifest.clone();
    tampered.cas_files[0].path = "/etc/passwd".into();
    write_manifest(&backup, &tampered);
    assert_restore_fails_without_target(&target_config, &backup, "absolute path").await;
    std::fs::write(backup.join(BACKUP_MANIFEST_FILE), &original_manifest).unwrap();

    // 4. Symlink inside backup CAS (even if it points at matching bytes).
    let outside_copy = dir.join("outside-copy.bin");
    std::fs::write(&outside_copy, &original_cas_one).unwrap();
    std::fs::remove_file(&cas_one).unwrap();
    std::os::unix::fs::symlink(&outside_copy, &cas_one).unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "symlink").await;
    assert!(!dir.join("outside-copy-target").exists());
    std::fs::remove_file(&cas_one).unwrap();
    std::fs::write(&cas_one, &original_cas_one).unwrap();

    // 5. Symlink as backup DB / manifest.
    let db_copy = dir.join("db-copy.sqlite");
    std::fs::write(&db_copy, &original_db).unwrap();
    std::fs::remove_file(backup.join(BACKUP_DATABASE_FILE)).unwrap();
    std::os::unix::fs::symlink(&db_copy, backup.join(BACKUP_DATABASE_FILE)).unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "symlink").await;
    std::fs::remove_file(backup.join(BACKUP_DATABASE_FILE)).unwrap();
    std::fs::write(backup.join(BACKUP_DATABASE_FILE), &original_db).unwrap();

    // 6. Missing CAS file.
    std::fs::remove_file(&cas_one).unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "missing manifest file").await;
    std::fs::write(&cas_one, &original_cas_one).unwrap();

    // 7. Corrupted CAS file (same size, different bytes).
    let mut corrupted = original_cas_one.clone();
    corrupted[0] ^= 0xff;
    std::fs::write(&cas_one, &corrupted).unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "does not match manifest").await;
    std::fs::write(&cas_one, &original_cas_one).unwrap();

    // 8. Extra unlisted CAS file.
    let extra = backup.join(BACKUP_FILES_DIR).join("ee/ff/extra.bin");
    std::fs::create_dir_all(extra.parent().unwrap()).unwrap();
    std::fs::write(&extra, b"extra").unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "unlisted extra file").await;
    std::fs::remove_file(&extra).unwrap();

    // 9. Substituted CAS file + manifest size-only update (sha mismatch).
    let mut tampered = manifest.clone();
    std::fs::write(&cas_one, b"substituted-bytes").unwrap();
    tampered.cas_files[0].size_bytes = b"substituted-bytes".len() as u64;
    tampered.cas_bytes = tampered
        .cas_files
        .iter()
        .map(|entry| entry.size_bytes)
        .sum();
    write_manifest(&backup, &tampered);
    assert_restore_fails_without_target(&target_config, &backup, "does not match manifest").await;
    std::fs::write(&cas_one, &original_cas_one).unwrap();
    std::fs::write(backup.join(BACKUP_MANIFEST_FILE), &original_manifest).unwrap();

    // 10. Manifest cas_bytes / DB digest inconsistency.
    let mut tampered = manifest.clone();
    tampered.cas_bytes += 1;
    write_manifest(&backup, &tampered);
    assert_restore_fails_without_target(&target_config, &backup, "byte total").await;
    std::fs::write(backup.join(BACKUP_MANIFEST_FILE), &original_manifest).unwrap();
    let mut bad_db = original_db.clone();
    bad_db[0] ^= 0xff;
    std::fs::write(backup.join(BACKUP_DATABASE_FILE), &bad_db).unwrap();
    assert_restore_fails_without_target(&target_config, &backup, "database checksum mismatch")
        .await;
    std::fs::write(backup.join(BACKUP_DATABASE_FILE), &original_db).unwrap();

    // 11. Valid backup still restores after all tampering was reverted.
    let restored = run_restore(&target_config, &backup)
        .await
        .expect("valid restore");
    assert_eq!(restored, manifest);
    assert!(target_db.is_file());
    assert!(target_files.join("aa/bb/data.bin").is_file());
    assert_no_staging_leftovers(&target_dir);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn restore_is_staged_clean_only_and_retryable_after_cas_failure() {
    let dir = temp_dir("backup-atomic");
    let config =
        live_backup_fixture(&dir.join("live"), &[("aa/bb/data.bin", b"atomic-cas-data")]).await;
    let good_backup = dir.join("good-backup");
    let manifest = run_backup(&config, &good_backup).await.expect("backup");

    // CAS failure (missing file) must leave no target and must not block retry.
    let bad_backup = dir.join("bad-backup");
    copy_dir_recursive(&good_backup, &bad_backup);
    std::fs::remove_file(bad_backup.join(BACKUP_FILES_DIR).join("aa/bb/data.bin")).unwrap();
    let target_dir = dir.join("target");
    let target_db = target_dir.join("chatsink.db");
    let target_files = target_dir.join("files");
    let target_config = {
        let mut cfg = sqlite_config(&target_db);
        cfg.files_dir = target_files.to_string_lossy().into_owned();
        cfg
    };
    assert_restore_fails_without_target(&target_config, &bad_backup, "missing manifest file").await;
    assert!(
        !target_dir.exists(),
        "failed validation must not create target dirs"
    );
    // Fixed/valid backup retries successfully into the same clean target.
    let restored = run_restore(&target_config, &good_backup)
        .await
        .expect("retry restore");
    assert_eq!(restored, manifest);
    assert!(target_db.is_file());
    assert_eq!(
        std::fs::read(target_files.join("aa/bb/data.bin")).unwrap(),
        b"atomic-cas-data"
    );
    assert_no_staging_leftovers(&target_dir);

    // Non-empty files_dir is refused without modifying sentinel data.
    let nonempty_target = dir.join("nonempty-target");
    let sentinel_files = nonempty_target.join("files");
    std::fs::create_dir_all(&sentinel_files).unwrap();
    std::fs::write(sentinel_files.join("keep.txt"), b"do-not-touch").unwrap();
    let nonempty_config = {
        let mut cfg = sqlite_config(&nonempty_target.join("chatsink.db"));
        cfg.files_dir = sentinel_files.to_string_lossy().into_owned();
        cfg
    };
    let err = run_restore(&nonempty_config, &good_backup)
        .await
        .expect_err("non-empty files_dir must be refused");
    assert!(err.to_string().contains("must be empty"), "{err}");
    assert_eq!(
        std::fs::read(sentinel_files.join("keep.txt")).unwrap(),
        b"do-not-touch"
    );
    assert!(!nonempty_target.join("chatsink.db").exists());
    assert_no_staging_leftovers(&nonempty_target);

    // Existing DB is refused without clobbering its bytes; files_dir untouched.
    let existing_target = dir.join("existing-target");
    std::fs::create_dir_all(&existing_target).unwrap();
    let existing_db = existing_target.join("chatsink.db");
    std::fs::write(&existing_db, b"existing-db-bytes").unwrap();
    let existing_config = {
        let mut cfg = sqlite_config(&existing_db);
        cfg.files_dir = existing_target.join("files").to_string_lossy().into_owned();
        cfg
    };
    let err = run_restore(&existing_config, &good_backup)
        .await
        .expect_err("existing DB must be refused");
    assert!(err.to_string().contains("already exists"), "{err}");
    assert_eq!(std::fs::read(&existing_db).unwrap(), b"existing-db-bytes");
    assert!(!existing_target.join("files").exists());

    // restore_cas itself refuses a non-empty destination and accepts a clean one.
    let cas_target = dir.join("cas-target");
    std::fs::create_dir_all(&cas_target).unwrap();
    std::fs::write(cas_target.join("sentinel"), b"keep").unwrap();
    assert!(restore_cas(&good_backup.join(BACKUP_FILES_DIR), &cas_target).is_err());
    assert_eq!(std::fs::read(cas_target.join("sentinel")).unwrap(), b"keep");
    let cas_clean = dir.join("cas-clean");
    let (count, bytes) = restore_cas(&good_backup.join(BACKUP_FILES_DIR), &cas_clean).unwrap();
    assert_eq!(count, 1);
    assert_eq!(bytes, b"atomic-cas-data".len() as u64);
    assert_eq!(
        std::fs::read(cas_clean.join("aa/bb/data.bin")).unwrap(),
        b"atomic-cas-data"
    );

    // An existing EMPTY files_dir is allowed and replaced atomically.
    let empty_target = dir.join("empty-files-target");
    let empty_files = empty_target.join("files");
    std::fs::create_dir_all(&empty_files).unwrap();
    let empty_config = {
        let mut cfg = sqlite_config(&empty_target.join("chatsink.db"));
        cfg.files_dir = empty_files.to_string_lossy().into_owned();
        cfg
    };
    run_restore(&empty_config, &good_backup)
        .await
        .expect("empty target files_dir is allowed");
    assert!(empty_target.join("chatsink.db").is_file());
    assert!(empty_files.join("aa/bb/data.bin").is_file());

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn repeated_backup_requires_clean_out_dir_atomic_sqlite_replace_and_permissions() {
    let dir = temp_dir("backup-repeat");
    let config = live_backup_fixture(&dir.join("live"), &[("aa/bb/one.bin", b"backup-one")]).await;
    let out_dir = dir.join("backup");
    let first = run_backup(&config, &out_dir).await.expect("first backup");
    let old_manifest = std::fs::read(out_dir.join(BACKUP_MANIFEST_FILE)).unwrap();
    let old_cas = std::fs::read(out_dir.join(BACKUP_FILES_DIR).join("aa/bb/one.bin")).unwrap();

    // Second backup into the same non-empty directory is rejected, leaving the
    // previous backup byte-for-byte intact.
    let second_cas = Path::new(&config.files_dir).join("cc/dd/two.bin");
    std::fs::create_dir_all(second_cas.parent().unwrap()).unwrap();
    std::fs::write(&second_cas, b"backup-two").unwrap();
    let err = run_backup(&config, &out_dir)
        .await
        .expect_err("non-empty out_dir must be rejected");
    assert!(err.to_string().contains("must be empty"), "{err}");
    assert_eq!(
        std::fs::read(out_dir.join(BACKUP_MANIFEST_FILE)).unwrap(),
        old_manifest
    );
    assert_eq!(
        std::fs::read(out_dir.join(BACKUP_FILES_DIR).join("aa/bb/one.bin")).unwrap(),
        old_cas
    );
    assert!(
        !out_dir
            .join(BACKUP_FILES_DIR)
            .join("cc/dd/two.bin")
            .exists(),
        "stale merge from a rejected backup must not happen"
    );
    assert_no_staging_leftovers(&dir);

    // Existing EMPTY output directory is accepted and replaced atomically.
    let empty_out = dir.join("backup-empty");
    std::fs::create_dir_all(&empty_out).unwrap();
    let empty_backup = run_backup(&config, &empty_out)
        .await
        .expect("empty out_dir is accepted");
    assert_eq!(empty_backup.cas_files.len(), 2);
    assert_eq!(read_manifest(&empty_out), empty_backup);

    // Fresh directory gets a consistent new manifest with the new CAS file.
    let fresh_out = dir.join("backup-fresh");
    let fresh = run_backup(&config, &fresh_out).await.expect("fresh backup");
    assert_eq!(fresh.cas_files.len(), 2);
    assert!(
        fresh_out
            .join(BACKUP_FILES_DIR)
            .join("aa/bb/one.bin")
            .is_file()
    );
    assert!(
        fresh_out
            .join(BACKUP_FILES_DIR)
            .join("cc/dd/two.bin")
            .is_file()
    );
    assert_eq!(read_manifest(&fresh_out), fresh);
    assert_eq!(first.cas_files.len(), 1);

    // backup_sqlite replaces an existing destination atomically without temp leftovers.
    let atomic_dest = dir.join("atomic.sqlite");
    backup_sqlite(Path::new(&config.db.sqlite.path), &atomic_dest)
        .await
        .expect("first atomic backup");
    backup_sqlite(Path::new(&config.db.sqlite.path), &atomic_dest)
        .await
        .expect("second atomic backup replaces dest");
    assert_no_staging_leftovers(&dir);
    let pool = fresh_pool(&sqlite_config(&atomic_dest)).await;
    pool.close().await;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| {
            std::fs::symlink_metadata(path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode(&fresh_out), 0o700);
        assert_eq!(mode(&fresh_out.join(BACKUP_FILES_DIR)), 0o700);
        assert_eq!(mode(&fresh_out.join(BACKUP_FILES_DIR).join("aa/bb")), 0o700);
        assert_eq!(
            mode(&fresh_out.join(BACKUP_FILES_DIR).join("aa/bb/one.bin")),
            0o600
        );
        assert_eq!(mode(&fresh_out.join(BACKUP_DATABASE_FILE)), 0o600);
        assert_eq!(mode(&fresh_out.join(BACKUP_MANIFEST_FILE)), 0o600);
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn importers_report_and_logs_redact_secret_from_error_path() {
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

    let dir = temp_dir("importers-redaction");
    let export_dir = dir.join("exports");
    std::fs::create_dir_all(&export_dir).unwrap();
    let secret = "import-secret-token-789";
    // A valid export + a malformed Discord JSON whose name contains
    // `token=<secret>`: the parse warning is non-fatal, includes the path, and
    // sanitize_error_message must redact the secret in report/log.
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("fixtures/discord-export.json");
    std::fs::copy(fixture, export_dir.join("ok.json")).unwrap();
    std::fs::write(
        export_dir.join(format!("broken?token={secret}.json")),
        "{not-valid-json",
    )
    .unwrap();
    let config = sqlite_config(&dir.join("db.sqlite"));
    let pool = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fresh_pool(&config));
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
            import_path(
                &pool,
                ImportKind::DiscordChatExporter,
                ImportOptions::new("discord_main", &export_dir),
            )
            .await
        })
        .expect("broken record in directory is non-fatal");
    assert!(report.errors >= 1, "errors={}", report.errors);
    let last_error = report.last_error.clone().unwrap_or_default();
    assert!(
        !last_error.contains(secret),
        "report.last_error leaked secret: {last_error}"
    );
    assert!(
        last_error.contains("[REDACTED]"),
        "last_error should show redaction marker: {last_error}"
    );
    let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(!logs.contains(secret), "import log leaked secret: {logs}");
    assert!(
        logs.contains("[REDACTED]"),
        "log should show redaction: {logs}"
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(pool.close());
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
