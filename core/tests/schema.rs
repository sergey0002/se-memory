//! Core schema, repository, and search integration coverage.
//!
//! SQLite always runs against a fresh temporary database. PostgreSQL/MySQL
//! reuse the disposable CI databases when their SEMEMORY_TEST_*_URL is set;
//! otherwise the tests skip without requiring external services.

use std::path::{Path, PathBuf};

use se_memory_core::config::{AppConfig, DbUrlConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::repo::{
    Appservice, Attachment, Chat, Event, FileRecord, Message, MessageFilters, Participant,
    Repository, SearchProvider, SendTxn, Source,
};
use se_memory_core::{DbDriver, new_ulid};

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-schema-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create isolated schema test directory");
    path
}

fn migration_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

fn sqlite_config(path: &Path) -> AppConfig {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = path.to_string_lossy().into_owned();
    config
}

fn sample_source(source_id: String) -> Source {
    Source {
        source_id,
        source_type: "matrix".into(),
        external_id: Some("matrix-hs".into()),
        display_name: Some("Test source".into()),
        avatar_sha256: None,
        config: Some("{}".into()),
        created_at: "2026-12-16T00:00:00Z".into(),
        updated_at: "2026-12-16T00:00:00Z".into(),
    }
}

fn sample_chat(chat_id: String, source_id: String) -> Chat {
    Chat {
        chat_id,
        source_id,
        external_id: Some("!schema-test:example.org".into()),
        chat_type: "group".into(),
        title: Some("Схема тест".into()),
        topic: None,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: Some(1_765_843_200_000),
        backfill_cursor: None,
        metadata: None,
        created_at: "2026-12-16T00:00:00Z".into(),
        updated_at: "2026-12-16T00:00:00Z".into(),
    }
}

fn sample_participant(participant_id: String, source_id: String) -> Participant {
    Participant {
        participant_id,
        source_id,
        external_id: Some("@alice:example.org".into()),
        display_name: Some("Алиса".into()),
        username: Some("alice".into()),
        avatar_sha256: None,
        is_bot: false,
        metadata: None,
        created_at: "2026-12-16T00:00:00Z".into(),
        updated_at: "2026-12-16T00:00:00Z".into(),
    }
}

fn sample_event(event_id: String, chat_id: String, sender_id: String) -> Event {
    Event {
        event_id,
        chat_id,
        sender_id: Some(sender_id),
        event_type: "m.room.message".into(),
        origin_server_ts: 1_765_843_200_000,
        received_at: "2026-12-16T00:00:00Z".into(),
        provenance: "live".into(),
        json: r#"{"type":"m.room.message"}"#.into(),
    }
}

fn sample_message(event_id: String, chat_id: String, sender_id: String, text: String) -> Message {
    Message {
        event_id,
        chat_id,
        sender_id: Some(sender_id),
        origin_server_ts: 1_765_843_200_000,
        msg_type: "text".into(),
        text_body: Some(text),
        reply_to_event_id: None,
        thread_root_id: None,
        is_edited: false,
        is_deleted: false,
        edit_ts: None,
        provenance: "live".into(),
        project_id: None,
        metadata: None,
    }
}

async fn run_repository_checks(pool: &DbPool, verify_search: bool, test_fallback: bool) {
    let source_id = new_ulid();
    let chat_id = new_ulid();
    let participant_id = new_ulid();
    let event_id = new_ulid();
    let repo = Repository::new(pool);

    assert!(repo.get_chat(&new_ulid()).await.unwrap().is_none());
    assert!(repo.get_message(&new_ulid()).await.unwrap().is_none());
    let mismatched_event = sample_event(new_ulid(), new_ulid(), new_ulid());
    let mismatched_message = sample_message(new_ulid(), new_ulid(), new_ulid(), "mismatch".into());
    assert!(matches!(
        repo.insert_event_and_message(&mismatched_event, &mismatched_message)
            .await,
        Err(se_memory_core::repo::RepoError::EventIdMismatch)
    ));

    repo.upsert_source(&sample_source(source_id.clone()))
        .await
        .unwrap();
    let mut chat = sample_chat(chat_id.clone(), source_id.clone());
    repo.upsert_chat(&chat).await.unwrap();
    chat.title = Some("Обновлённое название".into());
    chat.updated_at = "2026-12-16T00:01:00Z".into();
    repo.upsert_chat(&chat).await.unwrap();
    repo.upsert_participant(&sample_participant(
        participant_id.clone(),
        source_id.clone(),
    ))
    .await
    .unwrap();
    // NULL external_id must be idempotent via primary-key conflict on all dialects.
    let mut null_source = sample_source(source_id.clone());
    null_source.external_id = None;
    null_source.display_name = Some("Test source updated".into());
    repo.upsert_source(&null_source).await.unwrap();
    let mut null_chat = sample_chat(chat_id.clone(), source_id.clone());
    null_chat.external_id = None;
    null_chat.title = Some("Обновлённое название".into());
    repo.upsert_chat(&null_chat).await.unwrap();
    let mut null_participant = sample_participant(participant_id.clone(), source_id.clone());
    null_participant.external_id = None;
    null_participant.display_name = Some("Алиса".into());
    repo.upsert_participant(&null_participant).await.unwrap();
    // NULL -> Some external_id on an existing PK row must update in place on
    // every dialect instead of violating the PK or leaving NULL behind.
    null_source.external_id = Some("matrix-hs-renamed".into());
    repo.upsert_source(&null_source).await.unwrap();
    assert_eq!(
        pool.fetch(&format!(
            "SELECT COUNT(*) FROM sources WHERE source_id = '{source_id}' AND external_id = 'matrix-hs-renamed'"
        ))
        .await
        .unwrap(),
        1
    );
    null_chat.external_id = Some("!schema-test-renamed:example.org".into());
    repo.upsert_chat(&null_chat).await.unwrap();
    assert_eq!(
        pool.fetch(&format!(
            "SELECT COUNT(*) FROM chats WHERE chat_id = '{chat_id}' AND external_id = '!schema-test-renamed:example.org'"
        ))
        .await
        .unwrap(),
        1
    );
    null_participant.external_id = Some("@alice-renamed:example.org".into());
    repo.upsert_participant(&null_participant).await.unwrap();
    assert_eq!(
        pool.fetch(&format!(
            "SELECT COUNT(*) FROM participants WHERE participant_id = '{participant_id}' AND external_id = '@alice-renamed:example.org'"
        ))
        .await
        .unwrap(),
        1
    );
    // FK must reject an event referencing an unknown chat (real FK on PG/MySQL too).
    let bad_event_id = new_ulid();
    let bad_chat_id = new_ulid();
    let fk_sql = format!(
        "INSERT INTO events (event_id, chat_id, event_type, origin_server_ts, received_at, provenance, json) VALUES ('{bad_event_id}', '{bad_chat_id}', 'test', 0, 'x', 'live', '{{}}')"
    );
    assert!(
        pool.execute(&fk_sql).await.is_err(),
        "foreign key on events.chat_id must reject unknown chat"
    );

    assert_eq!(
        repo.get_chat(&chat_id)
            .await
            .unwrap()
            .unwrap()
            .title
            .as_deref(),
        Some("Обновлённое название")
    );

    let body = format!(
        "{} Встреча по проекту назначена на завтра. {}",
        "начало ".repeat(100),
        "конец ".repeat(100)
    );
    let event = sample_event(event_id.clone(), chat_id.clone(), participant_id.clone());
    let message = sample_message(
        event_id.clone(),
        chat_id.clone(),
        participant_id.clone(),
        body.clone(),
    );
    assert!(
        repo.insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );

    // Same event_id is fully idempotent and does not replace the first
    // projection with a replay's potentially different body.
    let duplicate = sample_message(
        event_id.clone(),
        chat_id.clone(),
        participant_id.clone(),
        "повтор".into(),
    );
    assert!(
        !repo
            .insert_event_and_message(&event, &duplicate)
            .await
            .unwrap()
    );
    // Task 24 review: salience must decode as Option<f64> on all dialects
    // (PostgreSQL REAL=FLOAT4 was incompatible with sqlx-postgres f64).
    pool.execute(&format!(
        "UPDATE messages SET salience = 0.75 WHERE event_id = '{event_id}'"
    ))
    .await
    .unwrap();
    let salience: Option<f64> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar("SELECT salience FROM messages WHERE event_id = ?")
                .bind(&event_id)
                .fetch_one(sqlite)
                .await
                .unwrap()
        }
        DbPool::Postgres(pg) => {
            sqlx::query_scalar("SELECT salience FROM messages WHERE event_id = $1")
                .bind(&event_id)
                .fetch_one(pg)
                .await
                .unwrap()
        }
        DbPool::MySql(mysql) => {
            sqlx::query_scalar("SELECT salience FROM messages WHERE event_id = ?")
                .bind(&event_id)
                .fetch_one(mysql)
                .await
                .unwrap()
        }
    };
    assert_eq!(salience, Some(0.75));
    let stored = repo.get_message(&event_id).await.unwrap().unwrap();
    assert_eq!(stored.text_body.as_deref(), Some(body.as_str()));
    assert_eq!(
        repo.list_messages(&MessageFilters {
            chat_id: Some(chat_id.clone()),
            project_id: None,
            limit: Some(10),
        })
        .await
        .unwrap()
        .len(),
        1
    );
    assert_eq!(
        repo.list_messages(&MessageFilters::default())
            .await
            .unwrap()
            .len(),
        1
    );

    let file_sha = format!("{:0<64}", new_ulid().to_lowercase());
    let file = FileRecord {
        sha256: file_sha.clone(),
        disk_path: "files/c/c/file".into(),
        thumb_path: None,
        mime_type: "application/octet-stream".into(),
        size_bytes: 3,
        width: None,
        height: None,
        duration_ms: None,
        created_at: "2026-12-16T00:00:00Z".into(),
    };
    assert!(repo.insert_file(&file).await.unwrap());
    assert!(!repo.insert_file(&file).await.unwrap());
    let attachment = Attachment {
        attachment_id: new_ulid(),
        event_id: event_id.clone(),
        sha256: file.sha256.clone(),
        filename: Some("sample.bin".into()),
        role: "file".into(),
    };
    assert!(repo.insert_attachment(&attachment).await.unwrap());

    let appservice = Appservice {
        token_hash: format!("{:0<64}", "a"),
        source_id: source_id.clone(),
        appservice_id: "schema-it".into(),
        connector: "test".into(),
        sender_localpart: "bridge".into(),
        namespaces: r#"{"users":[]}"#.into(),
        registered_at: "2026-12-16T00:00:00Z".into(),
    };
    repo.upsert_appservice(&appservice).await.unwrap();
    let send_txn = SendTxn {
        token_hash: appservice.token_hash,
        user_id: "@alice:example.org".into(),
        room_id: chat_id.clone(),
        event_type: "m.room.message".into(),
        txn_id: new_ulid(),
        event_id: Some(event_id.clone()),
    };
    assert!(repo.insert_send_txn(&send_txn).await.unwrap());
    assert!(!repo.insert_send_txn(&send_txn).await.unwrap());

    if verify_search {
        assert!(
            pool.search("", &MessageFilters::default())
                .await
                .unwrap()
                .is_empty()
        );
        let hits = pool
            .search(
                "\"встреча\" по*",
                &MessageFilters {
                    chat_id: Some(chat_id.clone()),
                    project_id: None,
                    limit: Some(10),
                },
            )
            .await
            .unwrap();
        assert!(hits.iter().any(|hit| hit.event_id == event_id));
        let hit = hits.iter().find(|hit| hit.event_id == event_id).unwrap();
        assert_ne!(
            hit.score, 0.0,
            "FTS rank must be non-zero (not LIKE fallback)"
        );
        assert!(hit.snippet.contains("Встреча"));
        assert!(hit.snippet.starts_with('…'));
        assert!(hit.snippet.ends_with('…'));
        assert!(hit.snippet.chars().count() <= 249);
        assert!(
            pool.search("несуществующийтермин", &MessageFilters::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    if test_fallback {
        // Simulate unavailable FTS: fallback must still return the projection.
        pool.execute(
            "DROP TRIGGER messages_fts_insert; DROP TRIGGER messages_fts_update; DROP TRIGGER messages_fts_delete; DROP TABLE messages_fts;",
        )
        .await
        .unwrap();
        let hits = pool
            .search(
                "Встреча по проекту",
                &MessageFilters {
                    chat_id: Some(chat_id.clone()),
                    project_id: None,
                    limit: Some(10),
                },
            )
            .await
            .unwrap();
        assert!(hits.iter().any(|hit| hit.event_id == event_id));
    }

    cleanup(
        pool,
        &source_id,
        &chat_id,
        &participant_id,
        &event_id,
        &file_sha,
    )
    .await;
}

async fn cleanup(
    pool: &DbPool,
    source_id: &str,
    chat_id: &str,
    participant_id: &str,
    event_id: &str,
    file_sha: &str,
) {
    // Identifiers are freshly generated ULIDs, not user input.
    let statements = [
        format!("DELETE FROM core_send_txns WHERE room_id = '{chat_id}'"),
        format!("DELETE FROM core_appservices WHERE source_id = '{source_id}'"),
        format!("DELETE FROM attachments WHERE event_id = '{event_id}'"),
        format!("DELETE FROM messages WHERE event_id = '{event_id}'"),
        format!("DELETE FROM events WHERE event_id = '{event_id}'"),
        format!("DELETE FROM chat_participants WHERE chat_id = '{chat_id}'"),
        format!("DELETE FROM chats WHERE chat_id = '{chat_id}'"),
        format!("DELETE FROM participants WHERE participant_id = '{participant_id}'"),
        format!("DELETE FROM sources WHERE source_id = '{source_id}'"),
        format!("DELETE FROM files WHERE sha256 = '{file_sha}'"),
    ];
    for sql in statements {
        pool.execute(&sql).await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_schema_repositories_fts_and_fallback() {
    let dir = temp_dir("sqlite");
    let config = sqlite_config(&dir.join("schema.sqlite"));
    let pool = db::connect_with_env(&config, &|_| None).await.unwrap();
    let applied = db::migrate(&pool, &migration_dir()).await.unwrap();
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
        db::migrate(&pool, &migration_dir())
            .await
            .unwrap()
            .is_empty()
    );

    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('projects','sources','chats','participants','chat_participants','project_chats','project_sources','project_participants','events','messages','files','attachments','reactions','mentions','core_transactions','core_plugins','core_plugin_migrations','core_plugin_dependencies','core_ai_tasks','core_ai_active_dedup','core_ai_cache','core_backfill_jobs','core_hook_failures','core_appservices','core_send_txns','core_media_map','agent_sessions','session_bindings','compaction_events','session_state','session_notes','session_checkpoints','summary_nodes','session_leases','core_file_cursors','core_embedding_cache','core_embeddings','core_vector_index_meta','relations')",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(tables, 39);
    let message_schema: String =
        sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='table' AND name='messages'")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(!message_schema.to_uppercase().contains("WITHOUT ROWID"));
    let rowid_fk: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pragma_foreign_key_list('messages') WHERE \"table\" = 'chats' AND \"from\" = 'chat_id'")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(rowid_fk, 1);
    let relation_schema: String =
        sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='table' AND name='relations'")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(
        relation_schema
            .to_uppercase()
            .contains("WEIGHT DOUBLE PRECISION"),
        "relations.weight must be DOUBLE PRECISION for PG/MySQL/SQLite compatibility: {relation_schema}"
    );
    run_repository_checks(&pool, true, true).await;

    pool.close().await;
    std::fs::remove_dir_all(dir).unwrap();
}

async fn external_backend_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip schema integration for {driver:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip schema integration for {driver:?}: {env_name} is empty");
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
        .unwrap_or_else(|error| panic!("{driver:?} connection failed: {error}"));
    db::migrate(&pool, &migration_dir())
        .await
        .unwrap_or_else(|error| panic!("{driver:?} schema migration failed: {error}"));
    run_repository_checks(&pool, true, false).await;
    pool.close().await;
}

#[tokio::test]
async fn postgres_schema_and_search_env_gated() {
    external_backend_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_schema_and_search_env_gated() {
    external_backend_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
