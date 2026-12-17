//! Task 22 acceptance tests: Telegram Desktop, DiscordChatExporter and bulk
//! Claude JSONL importers, CLI, backfill importer driver, idempotency and
//! tailer overlap (SQLite + repo fixtures).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use se_memory_core::backfill::store;
use se_memory_core::backfill::{
    BackfillBatchSink, BackfillConfig, BackfillOrchestrator, BackfillRange, BackfillRequest,
    BatchInsertion, ConnectorDriver, DriverError, api_router,
};
use se_memory_core::config::{AppConfig, TailerConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::importers::{
    ImportKind, ImportOptions, ImporterBackfillDriver, import_chat_id, import_participant_id,
    import_path,
};
use se_memory_core::ingest::deterministic_import_event_id;
use se_memory_core::new_ulid;
use se_memory_core::repo::Repository;
use se_memory_core::run_cli;
use se_memory_core::sessions::SessionRegistry;
use se_memory_core::tailer::Tailer;
use se_memory_core::transcript::{HARNESS_CLAUDE_CODE, deterministic_event_id};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-importers-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create importer test dir");
    dir
}

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .join("fixtures")
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(&config, &migrations_dir())
        .await
        .expect("init sqlite test db")
}

async fn count(pool: &DbPool, sql: &str) -> i64 {
    pool.fetch(sql).await.expect("count query")
}

async fn metadata_for_event(pool: &DbPool, event_id: &str) -> Value {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite");
    };
    let metadata: Option<String> =
        sqlx::query_scalar("SELECT metadata FROM messages WHERE event_id = ?")
            .bind(event_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    serde_json::from_str(&metadata.unwrap_or_else(|| "{}".into())).unwrap()
}

async fn raw_json_for_event(pool: &DbPool, event_id: &str) -> Value {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite");
    };
    let raw: String = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
        .bind(event_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

async fn message_row(
    pool: &DbPool,
    event_id: &str,
) -> (String, Option<String>, Option<String>, bool, i64) {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite");
    };
    let row: (String, String, Option<String>, Option<String>, bool, i64) = sqlx::query_as(
        "SELECT chat_id, msg_type, text_body, reply_to_event_id, is_edited, origin_server_ts FROM messages WHERE event_id = ?",
    )
    .bind(event_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    (row.1, row.2, row.3, row.4, row.5)
}

fn bearer_request(method: &str, uri: &str, token: &str, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    builder.body(body).unwrap()
}

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), 10 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

#[tokio::test]
async fn telegram_desktop_fixture_imports_all_fields_media_replies_and_is_idempotent() {
    let dir = temp_dir("telegram");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let options = ImportOptions::new("telegram_main", fixtures_dir().join("tg-export"))
        .with_files_dir(&files_dir)
        .with_server_name("localhost")
        .with_batch_size(3);
    let report = import_path(&pool, ImportKind::TelegramDesktop, options.clone())
        .await
        .expect("telegram import");
    assert_eq!(report.kind, "telegram-desktop");
    assert_eq!(report.source_id, "telegram_main");
    assert_eq!(report.sources_imported, 1);
    assert_eq!(report.chats, 2);
    assert_eq!(report.events_total, 8);
    assert_eq!(report.inserted_events, 8);
    assert_eq!(report.projected_messages, 7);
    assert_eq!(report.skipped_events, 0);
    assert_eq!(report.errors, 0);

    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        8
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        7
    );
    assert_eq!(
        chat_type_for(&pool, "telegram_main", "100").await,
        "private"
    );
    assert_eq!(chat_type_for(&pool, "telegram_main", "-200").await, "group");
    let participants = Repository::new(&pool);
    let alice = participants
        .get_participant("telegram_main", "user1")
        .await
        .unwrap()
        .expect("participant user1");
    assert_eq!(alice.display_name.as_deref(), Some("Alice"));
    assert_eq!(
        alice.participant_id,
        import_participant_id("telegram_main", "user1")
    );
    let lurker = participants
        .get_participant("telegram_main", "user9")
        .await
        .unwrap()
        .expect("chat participant user9");
    assert_eq!(lurker.display_name.as_deref(), Some("Lurker"));
    let chat_pk = import_chat_id("telegram_main", "100");
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let lurker_linked: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
    )
    .bind(&chat_pk)
    .bind(&lurker.participant_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(lurker_linked, 1);
    let carol = participants
        .get_participant("telegram_main", "@carol")
        .await
        .unwrap()
        .expect("mention participant @carol");
    let dan = participants
        .get_participant("telegram_main", "user4")
        .await
        .unwrap()
        .expect("text_mention participant user4");
    assert_eq!(dan.display_name.as_deref(), Some("Dan"));
    let mention_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT m.participant_id, p.external_id FROM mentions m JOIN participants p ON p.participant_id = m.participant_id WHERE m.event_id = ? ORDER BY p.external_id",
    )
    .bind(deterministic_import_event_id("telegram_main", "100:2"))
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(
        mention_rows,
        vec![
            (carol.participant_id.clone(), "@carol".to_string()),
            (dan.participant_id.clone(), "user4".to_string()),
        ]
    );

    let id1 = deterministic_import_event_id("telegram_main", "100:1");
    let id2 = deterministic_import_event_id("telegram_main", "100:2");
    let id3 = deterministic_import_event_id("telegram_main", "100:3");
    let id4 = deterministic_import_event_id("telegram_main", "100:4");
    let id5 = deterministic_import_event_id("telegram_main", "100:5");
    let id6 = deterministic_import_event_id("telegram_main", "100:6");
    assert_eq!(
        message_row(&pool, &id2).await.1.as_deref(),
        Some("Look: bold site @carol Dan")
    );
    let id2_chat: String = sqlx::query_scalar("SELECT chat_id FROM messages WHERE event_id = ?")
        .bind(&id2)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(id2_chat, chat_pk);
    assert_eq!(
        message_row(&pool, &id2).await.2.as_deref(),
        Some(id1.as_str())
    );
    assert_eq!(message_row(&pool, &id3).await.0, "system");
    assert_eq!(
        message_row(&pool, &id3).await.1.as_deref(),
        Some("phone_call: Call started")
    );
    // Unknown fields are preserved losslessly in events.json, not dropped.
    let raw1 = raw_json_for_event(&pool, &id1).await;
    assert_eq!(raw1["custom_unknown"]["keep"], true);
    assert_eq!(raw1["text"], "hello");

    // Existing local media goes to CAS + attachments; missing file stays metadata-only.
    let media_sha = hex::encode(Sha256::digest(
        std::fs::read(fixtures_dir().join("tg-export/photos/pic.jpg")).unwrap(),
    ));
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let attach_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM attachments a JOIN events e ON e.event_id = a.event_id WHERE e.event_id = ?",
    )
    .bind(&id4)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(attach_count, 1);
    let attached_sha: String =
        sqlx::query_scalar("SELECT sha256 FROM attachments WHERE event_id = ?")
            .bind(&id4)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(attached_sha, media_sha);
    let disk_path: String = sqlx::query_scalar("SELECT disk_path FROM files WHERE sha256 = ?")
        .bind(&media_sha)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert!(files_dir.join(&disk_path).is_file());
    let mxc: String = sqlx::query_scalar("SELECT mxc FROM core_media_map WHERE sha256 = ?")
        .bind(&media_sha)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(mxc, format!("mxc://localhost/{media_sha}"));
    let meta4 = metadata_for_event(&pool, &id4).await;
    assert_eq!(meta4["content"]["import_attachments"][0]["exists"], true);

    let missing_attach: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM attachments a JOIN events e ON e.event_id = a.event_id WHERE e.event_id = ?",
    )
    .bind(&id5)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(missing_attach, 0);
    let meta5 = metadata_for_event(&pool, &id5).await;
    assert_eq!(meta5["content"]["import_attachments"][0]["exists"], false);
    assert_eq!(
        meta5["content"]["import_attachments"][0]["source_path"],
        "files/missing.pdf"
    );
    assert_eq!(
        message_row(&pool, &id5).await.1.as_deref(),
        Some("file caption")
    );
    let raw5 = raw_json_for_event(&pool, &id5).await;
    assert_eq!(raw5["file"], "files/missing.pdf");

    // Edited/forwarded fields: metadata + m.replace event projected as is_edited.
    let edit_id = deterministic_import_event_id("telegram_main", "100:6:edit");
    assert!(message_row(&pool, &id6).await.3);
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let edit_ts: Option<i64> =
        sqlx::query_scalar("SELECT edit_ts FROM messages WHERE event_id = ?")
            .bind(&id6)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(
        edit_ts,
        Some(
            chrono::DateTime::parse_from_rfc3339("2023-11-15T00:00:00Z")
                .unwrap()
                .timestamp_millis()
        )
    );
    assert_eq!(
        count(
            &pool,
            &format!("SELECT COUNT(*) FROM events WHERE event_id = '{edit_id}'")
        )
        .await,
        1
    );
    let meta6 = metadata_for_event(&pool, &id6).await;
    assert_eq!(
        meta6["content"]["import_forward"]["forwarded_from"],
        "Channel X"
    );
    assert_eq!(meta6["content"]["import_edited"], "2023-11-15T00:00:00Z");

    // Re-import is a no-op by deterministic event_id; nothing is duplicated.
    let second = import_path(&pool, ImportKind::TelegramDesktop, options)
        .await
        .expect("second telegram import");
    assert_eq!(second.inserted_events, 0);
    assert_eq!(second.projected_messages, 0);
    assert_eq!(second.skipped_events, 8);
    assert_eq!(second.events_total, 8);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 8);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM messages").await, 7);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM attachments").await, 1);

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

async fn chat_type_for(pool: &DbPool, source_id: &str, chat_id: &str) -> String {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("sqlite")
    };
    let chat_type: String =
        sqlx::query_scalar("SELECT chat_type FROM chats WHERE source_id = ? AND external_id = ?")
            .bind(source_id)
            .bind(chat_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    chat_type
}

#[tokio::test]
async fn discord_exporter_fixture_reactions_mentions_embeds_attachments_and_idempotent() {
    let dir = temp_dir("discord");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let options = ImportOptions::new("discord_main", fixtures_dir().join("discord-export.json"))
        .with_files_dir(&files_dir)
        .with_batch_size(2);
    let report = import_path(&pool, ImportKind::DiscordChatExporter, options.clone())
        .await
        .expect("discord import");
    assert_eq!(report.sources_imported, 1);
    assert_eq!(report.chats, 1);
    assert_eq!(report.events_total, 6);
    assert_eq!(report.inserted_events, 6);
    assert_eq!(report.projected_messages, 3);
    assert_eq!(report.skipped_events, 0);
    assert_eq!(report.errors, 0);

    assert_eq!(chat_type_for(&pool, "discord_main", "555").await, "channel");
    let discord_chat_pk = import_chat_id("discord_main", "555");
    let chat = Repository::new(&pool)
        .get_chat(&discord_chat_pk)
        .await
        .unwrap()
        .expect("discord chat");
    assert_eq!(chat.title.as_deref(), Some("general"));
    let chat_meta: Value = serde_json::from_str(chat.metadata.as_deref().unwrap()).unwrap();
    assert_eq!(chat_meta["guild_id"], "g1");
    assert_eq!(chat_meta["guild_name"], "Test Guild");

    let msg1 = deterministic_import_event_id("discord_main", "555:9001");
    let msg2 = deterministic_import_event_id("discord_main", "555:9002");
    let msg3 = deterministic_import_event_id("discord_main", "555:9003");
    let row2 = message_row(&pool, &msg2).await;
    assert_eq!(row2.1.as_deref(), Some("Reply with embed"));
    assert_eq!(row2.2.as_deref(), Some(msg1.as_str()));
    assert!(row2.3);
    let meta2 = metadata_for_event(&pool, &msg2).await;
    assert_eq!(meta2["content"]["embeds"][0]["title"], "Embed title");
    assert_eq!(meta2["content"]["discord_reference"]["messageId"], "9001");
    assert_eq!(
        meta2["content"]["import_edited"],
        "2023-11-14T22:14:00.000+00:00"
    );
    // Unknown Discord field stays in the lossless raw event.
    let raw2 = raw_json_for_event(&pool, &msg2).await;
    assert_eq!(raw2["customUnknown"]["x"], 1);
    assert!(meta2["content"].get("customUnknown").is_none());

    // Local attachment (note.txt) is stored in CAS; remote URL is metadata-only.
    let note_sha = hex::encode(Sha256::digest(
        std::fs::read(fixtures_dir().join("attachments/note.txt")).unwrap(),
    ));
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let attachments1: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT a.sha256, a.filename, f.disk_path FROM attachments a JOIN files f ON f.sha256 = a.sha256 WHERE a.event_id = ?",
    )
    .bind(&msg1)
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(attachments1.len(), 1);
    assert_eq!(attachments1[0].0, note_sha);
    assert_eq!(attachments1[0].1, "note.txt");
    assert!(files_dir.join(&attachments1[0].2).is_file());
    let meta1 = metadata_for_event(&pool, &msg1).await;
    let import_attachments = meta1["content"]["import_attachments"].as_array().unwrap();
    assert_eq!(import_attachments.len(), 2);
    assert_eq!(import_attachments[1]["exists"], false);
    assert_eq!(
        import_attachments[1]["source_path"],
        "https://cdn.example/remote.png"
    );

    let pic_sha = hex::encode(Sha256::digest(
        std::fs::read(fixtures_dir().join("attachments/pic.bin")).unwrap(),
    ));
    let attached3: String = sqlx::query_scalar("SELECT sha256 FROM attachments WHERE event_id = ?")
        .bind(&msg3)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(attached3, pic_sha);
    let row3 = message_row(&pool, &msg3).await;
    assert_eq!(row3.0, "image");

    // Reactions -> reactions rows (2 users), mentions -> mentions rows.
    let reaction_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM reactions WHERE event_id = ?")
            .bind(&msg2)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(reaction_count, 2);
    let reaction_users: Vec<(String, String)> = sqlx::query_as(
        "SELECT participant_id, emoji FROM reactions WHERE event_id = ? ORDER BY participant_id",
    )
    .bind(&msg2)
    .fetch_all(sqlite)
    .await
    .unwrap();
    let bob_pk = import_participant_id("discord_main", "bob");
    let carol_pk = import_participant_id("discord_main", "carol");
    assert_eq!(
        reaction_users,
        vec![
            (bob_pk.clone(), "👍".to_string()),
            (carol_pk, "👍".to_string())
        ]
    );
    let mention_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM mentions WHERE event_id = ? AND participant_id = ?",
    )
    .bind(&msg2)
    .bind(&bob_pk)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(mention_count, 1);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        6
    );

    let second = import_path(&pool, ImportKind::DiscordChatExporter, options)
        .await
        .expect("second discord import");
    assert_eq!(second.inserted_events, 0);
    assert_eq!(second.skipped_events, 6);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 6);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM messages").await, 3);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM reactions").await, 2);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM mentions").await, 1);

    // Multi-channel export file: both channels become chats.
    let multi = import_path(
        &pool,
        ImportKind::DiscordChatExporter,
        ImportOptions::new("discord_multi", fixtures_dir().join("discord-multi.json"))
            .with_files_dir(&files_dir),
    )
    .await
    .expect("discord multi import");
    assert_eq!(multi.chats, 2);
    assert_eq!(multi.events_total, 2);
    assert_eq!(multi.inserted_events, 2);
    assert_eq!(
        chat_type_for(&pool, "discord_multi", "777").await,
        "channel"
    );
    assert_eq!(
        chat_type_for(&pool, "discord_multi", "778").await,
        "channel"
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

async fn tailer_config_for(claude_root: &Path, codex_root: &Path) -> TailerConfig {
    TailerConfig {
        enabled: true,
        poll_interval_ms: 20,
        claude_projects_dir: claude_root.to_string_lossy().into_owned(),
        codex_sessions_dir: codex_root.to_string_lossy().into_owned(),
        ..Default::default()
    }
}

#[tokio::test]
async fn claude_bulk_import_full_history_sidechains_sessions_timestamps_and_tailer_overlap() {
    let dir = temp_dir("claude");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let fixture_root = fixtures_dir().join("claude-projects");
    let options = ImportOptions::new("claude_main", &fixture_root)
        .with_files_dir(&files_dir)
        .with_batch_size(10);
    let report = import_path(&pool, ImportKind::ClaudeJsonl, options.clone())
        .await
        .expect("claude bulk import");
    assert_eq!(report.sources_imported, 3);
    assert_eq!(report.chats, 3);
    assert_eq!(report.events_total, 36);
    assert_eq!(report.inserted_events, 36);
    assert_eq!(report.projected_messages, 35);
    assert_eq!(report.skipped_events, 0);
    assert_eq!(report.errors, 0);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        36
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        35
    );

    // Sessions are registered via SessionRegistry (chat_type='session',
    // synthetic sessions:claude_code source), never as ad-hoc chats.
    let registry = SessionRegistry::new(&pool);
    let main = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "session-main")
        .await
        .unwrap()
        .expect("main session");
    assert_eq!(main.agent_kind, "main");
    assert_eq!(main.model.as_deref(), Some("claude-sonnet"));
    assert_eq!(main.cwd.as_deref(), Some("/work/repo"));
    let main_chat = Repository::new(&pool)
        .get_chat(&main.chat_id)
        .await
        .unwrap()
        .expect("session chat");
    assert_eq!(main_chat.chat_type, "session");
    assert_eq!(main_chat.source_id, "sessions:claude_code");

    let sub = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "session-main:agent-sub1")
        .await
        .unwrap()
        .expect("subagent session");
    assert_eq!(sub.agent_kind, "subagent");
    assert_eq!(
        sub.parent_session_id.as_deref(),
        Some(main.session_id.as_str())
    );
    assert_ne!(sub.chat_id, main.chat_id);
    let old = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "session-old")
        .await
        .unwrap()
        .expect("old session");
    assert_eq!(old.agent_kind, "main");
    assert_eq!(old.model.as_deref(), Some("claude-opus"));
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM agent_sessions").await, 3);

    // Full history > REPLAY_MAX_PAIRS=20 and original timestamps.
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let main_messages: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE chat_id = ?")
        .bind(&main.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(main_messages, 31);
    let sub_messages: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE chat_id = ?")
        .bind(&sub.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(sub_messages, 2);

    let u00 = deterministic_event_id("session-main", "u00");
    let expected_ts = chrono::DateTime::parse_from_rfc3339("2026-12-17T10:00:00Z")
        .unwrap()
        .timestamp_millis();
    let ts: i64 = sqlx::query_scalar("SELECT origin_server_ts FROM messages WHERE event_id = ?")
        .bind(&u00)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(ts, expected_ts);
    let meta_u00 = metadata_for_event(&pool, &u00).await;
    assert_eq!(meta_u00["role"], "user");
    assert_eq!(meta_u00["harness"], "claude_code");
    assert_eq!(meta_u00["session_id"], "session-main");
    assert_eq!(meta_u00["token_estimated"], true);

    let a00 = deterministic_event_id("session-main", "a00");
    let meta_a00 = metadata_for_event(&pool, &a00).await;
    assert_eq!(meta_a00["role"], "assistant");
    assert_eq!(meta_a00["kind"], "decision");
    let a05 = deterministic_event_id("session-main", "a05");
    let meta_a05 = metadata_for_event(&pool, &a05).await;
    assert_eq!(meta_a05["kind"], "tool_use");
    assert_eq!(meta_a05["files"][0], "/work/repo/src/lib.rs");

    let su1 = deterministic_event_id("session-main:agent-sub1", "su1");
    let meta_su1 = metadata_for_event(&pool, &su1).await;
    assert_eq!(meta_su1["agent_kind"], "subagent");
    assert_eq!(meta_su1["is_sidechain"], true);
    assert_eq!(meta_su1["parent_session_id"], "session-main");
    let sub_event_chat: String =
        sqlx::query_scalar("SELECT chat_id FROM events WHERE event_id = ?")
            .bind(&su1)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(sub_event_chat, sub.chat_id);

    // Compaction marker becomes a non-message event + deterministic fallback row.
    let comp_event = deterministic_event_id("session-main", "c01");
    let comp_type: String = sqlx::query_scalar("SELECT event_type FROM events WHERE event_id = ?")
        .bind(&comp_event)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(comp_type, "session.compaction");
    assert_eq!(
        count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM compaction_events WHERE session_id = '{}' AND summary_text = '' AND trigger_kind = 'manual'",
                main.session_id
            )
        )
        .await,
        1
    );

    // Repeated import: every event is deduplicated by the shared hash id.
    let second = import_path(&pool, ImportKind::ClaudeJsonl, options.clone())
        .await
        .expect("second claude import");
    assert_eq!(second.inserted_events, 0);
    assert_eq!(second.skipped_events, 36);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 36);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM messages").await, 35);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM agent_sessions").await, 3);

    // Bulk then live tailer on the same files: event_id overlap is a no-op.
    let codex_empty = dir.join("codex-empty");
    std::fs::create_dir_all(&codex_empty).unwrap();
    let tailer = Tailer::new(
        pool.clone(),
        tailer_config_for(&fixture_root, &codex_empty).await,
    );
    let tailer_report = tailer.scan_once().await.unwrap();
    assert_eq!(tailer_report.errors, 0);
    assert_eq!(tailer_report.events_inserted, 0);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 36);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        36
    );

    // Live tailer first, bulk second (reverse order, audit B5). Use a fresh DB.
    let dir2 = temp_dir("claude-reverse");
    let pool2 = fresh_pool(&dir2).await;
    let tailer2 = Tailer::new(
        pool2.clone(),
        tailer_config_for(&fixture_root, &codex_empty).await,
    );
    let first_live = tailer2.scan_once().await.unwrap();
    assert_eq!(first_live.errors, 0);
    assert_eq!(first_live.events_inserted, 36);
    let reverse = import_path(
        &pool2,
        ImportKind::ClaudeJsonl,
        ImportOptions::new("claude_main", &fixture_root).with_files_dir(dir2.join("files")),
    )
    .await
    .expect("reverse overlap import");
    assert_eq!(reverse.inserted_events, 0);
    assert_eq!(reverse.skipped_events, 36);
    assert_eq!(count(&pool2, "SELECT COUNT(*) FROM events").await, 36);
    assert_eq!(count(&pool2, "SELECT COUNT(*) FROM messages").await, 35);
    assert_eq!(
        count(
            &pool2,
            "SELECT COUNT(*) FROM events WHERE provenance = 'tailer'"
        )
        .await,
        36
    );

    pool.close().await;
    pool2.close().await;
    std::fs::remove_dir_all(dir).ok();
    std::fs::remove_dir_all(dir2).ok();
}

#[tokio::test]
async fn claude_bulk_skips_broken_lines_and_registers_missing_parent_placeholder() {
    let dir = temp_dir("claude-partial");
    let root = dir.join("projects");
    let file = root
        .join("proj")
        .join("parent-only")
        .join("subagents")
        .join("agent-kid.jsonl");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let record = json!({
        "type": "user",
        "uuid": "kid-u1",
        "sessionId": "parent-only",
        "agentId": "kid",
        "timestamp": "2026-12-17T11:00:00Z",
        "isSidechain": true,
        "message": {"role": "user", "content": "from child"}
    });
    std::fs::write(&file, format!("{{not valid json}}\n{}\n", record)).unwrap();
    let pool = fresh_pool(&dir).await;
    let report = import_path(
        &pool,
        ImportKind::ClaudeJsonl,
        ImportOptions::new("claude_partial", &root).with_files_dir(dir.join("files")),
    )
    .await
    .expect("partial claude import");
    assert_eq!(report.sources_imported, 1);
    assert_eq!(report.events_total, 1);
    assert_eq!(report.inserted_events, 1);
    assert_eq!(report.errors, 1);
    assert!(report.last_error.is_some());
    let registry = SessionRegistry::new(&pool);
    let parent = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "parent-only")
        .await
        .unwrap()
        .expect("parent placeholder");
    assert_eq!(parent.agent_kind, "main");
    let child = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "parent-only:agent-kid")
        .await
        .unwrap()
        .expect("child session");
    assert_eq!(child.agent_kind, "subagent");
    assert_eq!(
        child.parent_session_id.as_deref(),
        Some(parent.session_id.as_str())
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        1
    );
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn cli_import_telegram_fixture_reports_logs_and_repeat_is_noop() {
    let dir = temp_dir("cli");
    let db_path = dir.join("cli.db");
    let log_path = dir.join("logs/app.log");
    let files_dir = dir.join("files");
    let config_path = dir.join("config.yaml");
    std::fs::write(
        &config_path,
        format!(
            "db:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: false\nfiles_dir: {}\nlogging:\n  file: {}\n  level: info\n  rotate_mb: 50\n  keep_files: 7\n",
            db_path.display(),
            files_dir.display(),
            log_path.display()
        ),
    )
    .unwrap();
    let fixture = fixtures_dir().join("tg-export");
    let args = |extra: &[&str]| -> Vec<String> {
        let mut v = vec![
            "import".to_string(),
            "telegram-desktop".to_string(),
            fixture.to_string_lossy().into_owned(),
            "--source-id".to_string(),
            "cli_tg".to_string(),
            "--config".to_string(),
            config_path.to_string_lossy().into_owned(),
        ];
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    };
    let code = run_cli(args(&[]));
    assert_eq!(code, 0);
    let log = std::fs::read_to_string(&log_path).expect("log file");
    assert!(log.contains("plugin=importers"), "log: {log}");
    assert!(log.contains("kind=telegram-desktop"), "log: {log}");
    assert!(log.contains("source_id=cli_tg"), "log: {log}");
    assert!(log.contains("inserted=8"), "log: {log}");
    assert!(
        !log.contains("hello"),
        "report/log must not dump message text: {log}"
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let open_pool = |runtime: &tokio::runtime::Runtime| {
        runtime.block_on(async {
            let mut config = AppConfig::default();
            config.db.sqlite.path = db_path.to_string_lossy().into_owned();
            db::init(&config, &migrations_dir()).await.unwrap()
        })
    };
    let pool = open_pool(&runtime);
    let events = runtime.block_on(count(&pool, "SELECT COUNT(*) FROM events"));
    let messages = runtime.block_on(count(&pool, "SELECT COUNT(*) FROM messages"));
    assert_eq!(events, 8);
    assert_eq!(messages, 7);
    runtime.block_on(pool.close());

    // Second run reports skips and leaves the database untouched.
    assert_eq!(run_cli(args(&[])), 0);
    let log2 = std::fs::read_to_string(&log_path).expect("log file");
    assert_eq!(
        log2.matches("import kind=telegram-desktop source_id=cli_tg")
            .count(),
        2
    );
    assert!(log2.contains("import progress"), "log2: {log2}");
    assert!(log2.contains("inserted=0"), "log2: {log2}");
    assert!(log2.contains("skipped=8"), "log2: {log2}");
    assert!(
        !log2.contains("hello"),
        "log must not dump message text: {log2}"
    );
    let pool = open_pool(&runtime);
    assert_eq!(
        runtime.block_on(count(&pool, "SELECT COUNT(*) FROM events")),
        8
    );
    assert_eq!(
        runtime.block_on(count(&pool, "SELECT COUNT(*) FROM messages")),
        7
    );
    runtime.block_on(pool.close());

    // Clear errors for unknown kind and missing path.
    let unknown_kind = vec![
        "import".to_string(),
        "no-such-kind".to_string(),
        fixture.to_string_lossy().into_owned(),
        "--config".to_string(),
        config_path.to_string_lossy().into_owned(),
    ];
    assert_eq!(run_cli(unknown_kind), 2);
    let missing = vec![
        "import".to_string(),
        "telegram-desktop".to_string(),
        dir.join("does-not-exist").to_string_lossy().into_owned(),
        "--config".to_string(),
        config_path.to_string_lossy().into_owned(),
    ];
    assert_eq!(run_cli(missing), 1);
    assert_eq!(run_cli(vec!["import".to_string()]), 2);

    // CLI Claude bulk with --chat (external and internal chat id) and
    // --project: only the selected session is imported and linked.
    let claude_db = dir.join("claude.db");
    let claude_log = dir.join("claude-logs/app.log");
    let claude_config = dir.join("claude-config.yaml");
    std::fs::write(
        &claude_config,
        format!(
            "db:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: false\nfiles_dir: {}\nlogging:\n  file: {}\n  level: info\n  rotate_mb: 50\n  keep_files: 7\n",
            claude_db.display(),
            dir.join("claude-files").display(),
            claude_log.display()
        ),
    )
    .unwrap();
    let pool = runtime.block_on(async {
        let mut config = AppConfig::default();
        config.db.sqlite.path = claude_db.to_string_lossy().into_owned();
        let pool = db::init(&config, &migrations_dir()).await.unwrap();
        pool.execute_raw(
            "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) VALUES ('proj_cli', 'CLI project', NULL, 'active', NULL, '2026-12-17T00:00:00Z', '2026-12-17T00:00:00Z')",
        )
        .await
        .unwrap();
        pool
    });
    runtime.block_on(pool.close());

    let claude_args = |extra: &[&str]| -> Vec<String> {
        let mut v = vec![
            "import".to_string(),
            "claude-jsonl".to_string(),
            fixtures_dir()
                .join("claude-projects")
                .to_string_lossy()
                .into_owned(),
            "--source-id".to_string(),
            "claude_cli".to_string(),
            "--config".to_string(),
            claude_config.to_string_lossy().into_owned(),
            "--chat".to_string(),
            "session-old".to_string(),
            "--project".to_string(),
            "proj_cli".to_string(),
        ];
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    };
    assert_eq!(run_cli(claude_args(&[])), 0);
    let claude_summary_log = std::fs::read_to_string(&claude_log).expect("claude log");
    assert!(
        claude_summary_log.contains("import kind=claude-jsonl source_id=claude_cli"),
        "claude log: {claude_summary_log}"
    );
    let pool = {
        let mut config = AppConfig::default();
        config.db.sqlite.path = claude_db.to_string_lossy().into_owned();
        runtime
            .block_on(db::init(&config, &migrations_dir()))
            .unwrap()
    };
    assert_eq!(
        runtime.block_on(count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )),
        2
    );
    assert_eq!(
        runtime.block_on(count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )),
        2
    );
    assert_eq!(
        runtime.block_on(count(&pool, "SELECT COUNT(*) FROM agent_sessions")),
        1
    );
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let (external_session, project_id, chat_id): (String, Option<String>, String) = runtime
        .block_on(async {
            sqlx::query_as("SELECT external_session_id, project_id, chat_id FROM agent_sessions")
                .fetch_one(sqlite)
                .await
        })
        .unwrap();
    assert_eq!(external_session, "session-old");
    assert_eq!(project_id.as_deref(), Some("proj_cli"));
    assert_eq!(
        runtime.block_on(count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM project_chats WHERE project_id = 'proj_cli' AND chat_id = '{chat_id}'"
            )
        )),
        1
    );
    assert_eq!(
        runtime.block_on(count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM messages WHERE chat_id = '{chat_id}' AND project_id = 'proj_cli'"
            )
        )),
        2
    );
    assert_eq!(
        runtime.block_on(count(
            &pool,
            "SELECT COUNT(*) FROM agent_sessions WHERE external_session_id = 'session-main'"
        )),
        0
    );
    runtime.block_on(pool.close());

    // Internal chat_id is accepted as a --chat filter alias (no-op repeat).
    let repeat_args = vec![
        "import".to_string(),
        "claude-jsonl".to_string(),
        fixtures_dir()
            .join("claude-projects")
            .to_string_lossy()
            .into_owned(),
        "--source-id".to_string(),
        "claude_cli".to_string(),
        "--config".to_string(),
        claude_config.to_string_lossy().into_owned(),
        "--chat".to_string(),
        chat_id.clone(),
        "--project".to_string(),
        "proj_cli".to_string(),
    ];
    assert_eq!(run_cli(repeat_args), 0);
    let claude_log2 = std::fs::read_to_string(&claude_log).expect("claude log");
    assert!(
        claude_log2.contains("inserted=0"),
        "claude log2: {claude_log2}"
    );
    assert!(
        claude_log2.contains("skipped=2"),
        "claude log2: {claude_log2}"
    );
    let pool = {
        let mut config = AppConfig::default();
        config.db.sqlite.path = claude_db.to_string_lossy().into_owned();
        runtime
            .block_on(db::init(&config, &migrations_dir()))
            .unwrap()
    };
    assert_eq!(
        runtime.block_on(count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )),
        2
    );
    assert_eq!(
        runtime.block_on(count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )),
        2
    );
    runtime.block_on(pool.close());

    std::fs::remove_dir_all(dir).ok();
}

async fn api_backfill_job(app: &axum::Router, token: &str, body: Value) -> (String, Value) {
    let created = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/api/v1/backfill",
            token,
            Some(body),
        ))
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let created_json = json_body(created).await;
    let job_id = created_json["job_id"].as_str().unwrap().to_string();
    (job_id, created_json)
}

async fn api_get_job(app: &axum::Router, token: &str, job_id: &str) -> Value {
    let response = app
        .clone()
        .oneshot(bearer_request(
            "GET",
            &format!("/api/v1/backfill/{job_id}"),
            token,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    json_body(response).await
}

#[tokio::test]
async fn backfill_importer_driver_filters_period_chat_reports_stats_cursor_and_coverage() {
    let dir = temp_dir("backfill-tg");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let driver = ImporterBackfillDriver::new(
        pool.clone(),
        "telegram_bf",
        ImportKind::TelegramDesktop,
        fixtures_dir().join("tg-export"),
    )
    .with_files_dir(&files_dir)
    .with_batch_size(2);
    let orchestrator = Arc::new(BackfillOrchestrator::new(
        pool.clone(),
        BackfillConfig {
            cron: None,
            batch_pause_ms: 0,
        },
    ));
    orchestrator.register_driver(Arc::new(driver));
    let token = "import-backfill-token";
    let app = api_router(orchestrator.clone(), token);

    // Period 0..=1700000001000 selects Telegram messages 100:1 and 100:2 only.
    let (job_id, created) = api_backfill_job(
        &app,
        token,
        json!({"source_id":"telegram_bf","from_ts":0,"to_ts":1700000001000_i64}),
    )
    .await;
    assert_eq!(created["status"], "queued");
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let done = api_get_job(&app, token, &job_id).await;
    assert_eq!(done["status"], "done");
    assert_eq!(done["stats"]["downloaded"], 2);
    assert_eq!(done["stats"]["skipped"], 0);
    assert_eq!(done["stats"]["errors"], 0);
    assert_eq!(done["stats"]["sources"], 1);
    assert_eq!(done["stats"]["chats"], 1);
    assert_eq!(done["cursor"], "batch:1");
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        2
    );
    let msg2 = deterministic_import_event_id("telegram_bf", "100:2");
    assert_eq!(
        message_row(&pool, &msg2).await.2.as_deref(),
        Some(deterministic_import_event_id("telegram_bf", "100:1").as_str())
    );
    let stored = store::get_job(&pool, &job_id).await.unwrap().unwrap();
    assert_eq!(stored.status, "done");

    #[cfg(feature = "mcp")]
    {
        let coverage = se_memory_core::mcp::tools::get_coverage(
            &pool,
            se_memory_core::mcp::tools::GetCoverageParams {
                source_id: Some("telegram_bf".into()),
                chat_id: None,
                project_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(coverage["status"]["done"], 1);
        assert_eq!(coverage["jobs"][0]["id"], job_id);
        assert_eq!(coverage["jobs"][0]["stats"]["downloaded"], 2);
        assert_eq!(coverage["jobs"][0]["stats"]["sources"], 1);
        assert_eq!(coverage["chats"][0]["cursor"], "1700000001000");
    }

    // Repeat same period: idempotent no-op counted as skipped.
    let (job2, _) = api_backfill_job(
        &app,
        token,
        json!({"source_id":"telegram_bf","from_ts":0,"to_ts":1700000001000_i64}),
    )
    .await;
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let done2 = api_get_job(&app, token, &job2).await;
    assert_eq!(done2["status"], "done");
    assert_eq!(done2["stats"]["downloaded"], 2);
    assert_eq!(done2["stats"]["skipped"], 2);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM messages").await, 2);

    // Chat filter selects only the group chat message.
    let (job3, _) = api_backfill_job(
        &app,
        token,
        json!({"source_id":"telegram_bf","chat_id":"-200","from_ts":0,"to_ts":1700000010000_i64}),
    )
    .await;
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let done3 = api_get_job(&app, token, &job3).await;
    assert_eq!(done3["status"], "done");
    assert_eq!(done3["stats"]["downloaded"], 1);
    assert_eq!(done3["stats"]["skipped"], 0);
    assert_eq!(done3["cursor"], "batch:1");
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM messages").await, 3);
    let group_pk = import_chat_id("telegram_bf", "-200");
    assert_eq!(
        count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM messages WHERE chat_id = '{group_pk}' AND provenance = 'import'"
            )
        )
        .await,
        1
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn backfill_importer_driver_supports_discord_and_claude_exports() {
    let dir = temp_dir("backfill-both");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let orchestrator = Arc::new(BackfillOrchestrator::new(
        pool.clone(),
        BackfillConfig {
            cron: None,
            batch_pause_ms: 0,
        },
    ));
    orchestrator.register_driver(Arc::new(
        ImporterBackfillDriver::new(
            pool.clone(),
            "discord_bf",
            ImportKind::DiscordChatExporter,
            fixtures_dir().join("discord-export.json"),
        )
        .with_files_dir(&files_dir)
        .with_batch_size(1),
    ));
    orchestrator.register_driver(Arc::new(
        ImporterBackfillDriver::new(
            pool.clone(),
            "claude_bf",
            ImportKind::ClaudeJsonl,
            fixtures_dir().join("claude-projects"),
        )
        .with_files_dir(&files_dir)
        .with_batch_size(1),
    ));

    // Discord range covering only message 9001.
    let discord_ts = chrono::DateTime::parse_from_rfc3339("2023-11-14T22:13:20Z")
        .unwrap()
        .timestamp_millis();
    let discord_job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "discord_bf".into(),
            chat_id: None,
            from_ts: 0,
            to_ts: discord_ts,
        })
        .await
        .unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let discord_done = store::get_job(&pool, &discord_job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(discord_done.status, "done");
    assert_eq!(discord_done.parsed_stats().downloaded, 1);
    assert_eq!(discord_done.parsed_stats().skipped, 0);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        1
    );

    // Claude range covering only the old session (2026-12-16 09:00 UTC).
    let old_ts = chrono::DateTime::parse_from_rfc3339("2026-12-16T09:00:01Z")
        .unwrap()
        .timestamp_millis();
    let claude_job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "claude_bf".into(),
            chat_id: None,
            from_ts: 0,
            to_ts: old_ts,
        })
        .await
        .unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let claude_done = store::get_job(&pool, &claude_job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claude_done.status, "done");
    assert_eq!(claude_done.parsed_stats().downloaded, 2);
    assert_eq!(claude_done.parsed_stats().skipped, 0);
    let registry = SessionRegistry::new(&pool);
    let old = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, "session-old")
        .await
        .unwrap()
        .expect("old session");
    assert_eq!(
        count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM messages WHERE chat_id = '{}' AND provenance = 'import'",
                old.chat_id
            )
        )
        .await,
        2
    );
    assert!(
        registry
            .find_session_by_external(HARNESS_CLAUDE_CODE, "session-main")
            .await
            .unwrap()
            .is_none()
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn partial_corrupt_export_files_are_counted_and_do_not_lose_valid_data() {
    let dir = temp_dir("partial");
    let export = dir.join("tg");
    let good_dir = export.join("good");
    let bad_dir = export.join("broken");
    std::fs::create_dir_all(&good_dir).unwrap();
    std::fs::create_dir_all(&bad_dir).unwrap();
    std::fs::write(
        good_dir.join("result.json"),
        json!({
            "id": 42,
            "name": "Good chat",
            "type": "personal_chat",
            "messages": [
                {"id": 1, "type": "message", "date": 1700000100, "from": "A", "from_id": "a1", "text": "SECRET_MARKER_TEXT_12345"}
            ]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(bad_dir.join("result.json"), "{ broken json").unwrap();
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let report = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("tg_partial", &export).with_files_dir(&files_dir),
    )
    .await
    .expect("partial import");
    assert_eq!(report.sources_imported, 2);
    assert_eq!(report.events_total, 1);
    assert_eq!(report.inserted_events, 1);
    assert_eq!(report.errors, 1);
    assert!(report.last_error.is_some());
    let summary = report.summary_line();
    assert!(!summary.contains("SECRET_MARKER_TEXT_12345"));
    assert!(summary.contains("errors=1"));
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 1);

    // A single broken export file is a clear fatal error.
    let only_bad = dir.join("only-bad.py");
    std::fs::write(&only_bad, "{ broken").unwrap();
    let error = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("tg_bad", &only_bad).with_files_dir(&files_dir),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("parse") || error.to_string().contains("invalid"));
    let missing = import_path(
        &pool,
        ImportKind::DiscordChatExporter,
        ImportOptions::new("discord_missing", dir.join("absent.json")).with_files_dir(&files_dir),
    )
    .await
    .unwrap_err();
    assert!(missing.to_string().contains("does not exist") || missing.to_string().contains("path"));

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn importers_scope_chat_and_participant_pks_by_source_and_preserve_first_source() {
    let dir = temp_dir("pk-scope");
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;

    // Telegram: same export under two source ids, second with different
    // chat title to prove the first chat row/metadata is not overwritten.
    let tg_main = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("telegram_main", fixtures_dir().join("tg-export"))
            .with_files_dir(&files_dir),
    )
    .await
    .unwrap();
    assert_eq!(tg_main.inserted_events, 8);
    assert_eq!(tg_main.chats, 2);
    let mut tg_value: Value = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("tg-export/result.json")).unwrap(),
    )
    .unwrap();
    tg_value["chats"]["list"][0]["name"] = json!("Alice Other");
    let other_export = dir.join("tg-other");
    std::fs::create_dir_all(other_export.join("photos")).unwrap();
    std::fs::write(
        other_export.join("result.json"),
        serde_json::to_string(&tg_value).unwrap(),
    )
    .unwrap();
    std::fs::copy(
        fixtures_dir().join("tg-export/photos/pic.jpg"),
        other_export.join("photos/pic.jpg"),
    )
    .unwrap();
    let tg_other = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("telegram_other", &other_export).with_files_dir(&files_dir),
    )
    .await
    .unwrap();
    assert_eq!(tg_other.inserted_events, 8);
    assert_eq!(tg_other.chats, 2);

    let main_pk = import_chat_id("telegram_main", "100");
    let other_pk = import_chat_id("telegram_other", "100");
    assert_ne!(main_pk, other_pk);
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let main_title: String = sqlx::query_scalar(
        "SELECT title FROM chats WHERE source_id = 'telegram_main' AND external_id = '100'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let other_title: String = sqlx::query_scalar(
        "SELECT title FROM chats WHERE source_id = 'telegram_other' AND external_id = '100'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let main_meta: Option<String> = sqlx::query_scalar(
        "SELECT metadata FROM chats WHERE source_id = 'telegram_main' AND external_id = '100'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(main_title, "Alice");
    assert_eq!(other_title, "Alice Other");
    assert!(main_meta.unwrap().contains("personal_chat"));
    let main_chat_id_db: String = sqlx::query_scalar(
        "SELECT chat_id FROM chats WHERE source_id = 'telegram_main' AND external_id = '100'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(main_chat_id_db, main_pk);
    let other_chat_id_db: String = sqlx::query_scalar(
        "SELECT chat_id FROM chats WHERE source_id = 'telegram_other' AND external_id = '100'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(other_chat_id_db, other_pk);

    for (source, chat_pk) in [("telegram_main", &main_pk), ("telegram_other", &other_pk)] {
        let msg1 = deterministic_import_event_id(source, "100:1");
        let msg2 = deterministic_import_event_id(source, "100:2");
        let msg4 = deterministic_import_event_id(source, "100:4");
        let (chat_id, sender, reply) = {
            let row: (String, Option<String>, Option<String>) = sqlx::query_as(
                "SELECT chat_id, sender_id, reply_to_event_id FROM messages WHERE event_id = ?",
            )
            .bind(&msg2)
            .fetch_one(sqlite)
            .await
            .unwrap();
            row
        };
        assert_eq!(&chat_id, chat_pk);
        assert_eq!(
            sender.as_deref(),
            Some(import_participant_id(source, "user2").as_str())
        );
        assert_eq!(reply.as_deref(), Some(msg1.as_str()));
        let msg4_chat: String =
            sqlx::query_scalar("SELECT chat_id FROM messages WHERE event_id = ?")
                .bind(&msg4)
                .fetch_one(sqlite)
                .await
                .unwrap();
        assert_eq!(&msg4_chat, chat_pk);
        let attachment_event_chat: String = sqlx::query_scalar(
            "SELECT e.chat_id FROM attachments a JOIN events e ON e.event_id = a.event_id WHERE a.event_id = ?",
        )
        .bind(&msg4)
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(&attachment_event_chat, chat_pk);
        let mention_pks: Vec<String> = sqlx::query_scalar(
            "SELECT m.participant_id FROM mentions m WHERE m.event_id = ? ORDER BY m.participant_id",
        )
        .bind(&msg2)
        .fetch_all(sqlite)
        .await
        .unwrap();
        let mut expected = vec![
            import_participant_id(source, "@carol"),
            import_participant_id(source, "user4"),
        ];
        expected.sort();
        assert_eq!(mention_pks, expected);
        let user1: Option<String> = sqlx::query_scalar(
            "SELECT participant_id FROM participants WHERE source_id = ? AND external_id = 'user1'",
        )
        .bind(source)
        .fetch_optional(sqlite)
        .await
        .unwrap();
        assert_eq!(user1, Some(import_participant_id(source, "user1")));
        let lurker_pk = import_participant_id(source, "user9");
        let linked: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
        )
        .bind(chat_pk)
        .bind(&lurker_pk)
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(linked, 1);
    }
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM chats WHERE source_id LIKE 'telegram_%'"
        )
        .await,
        4
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        16
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        14
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM attachments").await, 2);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM files").await, 1);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM mentions").await, 4);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(DISTINCT participant_id) FROM participants WHERE source_id IN ('telegram_main','telegram_other')"
        )
        .await,
        12
    );

    // Discord: same external channel/user ids under a second source must stay
    // isolated for messages, reactions, mentions, replies and attachments.
    let d_main = import_path(
        &pool,
        ImportKind::DiscordChatExporter,
        ImportOptions::new("discord_main", fixtures_dir().join("discord-export.json"))
            .with_files_dir(&files_dir),
    )
    .await
    .unwrap();
    let mut discord_value: Value = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("discord-export.json")).unwrap(),
    )
    .unwrap();
    discord_value["channel"]["name"] = json!("other-general");
    discord_value["guild"]["name"] = json!("Other Guild");
    let other_discord_dir = dir.join("discord-other");
    std::fs::create_dir_all(other_discord_dir.join("attachments")).unwrap();
    std::fs::write(
        other_discord_dir.join("discord.json"),
        serde_json::to_string(&discord_value).unwrap(),
    )
    .unwrap();
    std::fs::copy(
        fixtures_dir().join("attachments/note.txt"),
        other_discord_dir.join("attachments/note.txt"),
    )
    .unwrap();
    std::fs::copy(
        fixtures_dir().join("attachments/pic.bin"),
        other_discord_dir.join("attachments/pic.bin"),
    )
    .unwrap();
    let d_other = import_path(
        &pool,
        ImportKind::DiscordChatExporter,
        ImportOptions::new("discord_other", &other_discord_dir).with_files_dir(&files_dir),
    )
    .await
    .unwrap();
    assert_eq!(d_main.inserted_events, 6);
    assert_eq!(d_other.inserted_events, 6);
    assert_eq!(d_main.chats, 1);
    assert_eq!(d_other.chats, 1);

    let d_main_pk = import_chat_id("discord_main", "555");
    let d_other_pk = import_chat_id("discord_other", "555");
    assert_ne!(d_main_pk, d_other_pk);
    let d_main_title: String = sqlx::query_scalar("SELECT title FROM chats WHERE chat_id = ?")
        .bind(&d_main_pk)
        .fetch_one(sqlite)
        .await
        .unwrap();
    let d_other_title: String = sqlx::query_scalar("SELECT title FROM chats WHERE chat_id = ?")
        .bind(&d_other_pk)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(d_main_title, "general");
    assert_eq!(d_other_title, "other-general");
    let d_main_guild: Option<String> =
        sqlx::query_scalar("SELECT metadata FROM chats WHERE chat_id = ?")
            .bind(&d_main_pk)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(d_main_guild.unwrap().contains("Test Guild"));

    for (source, chat_pk) in [("discord_main", &d_main_pk), ("discord_other", &d_other_pk)] {
        let msg2 = deterministic_import_event_id(source, "555:9002");
        let msg1 = deterministic_import_event_id(source, "555:9001");
        let chat_id: String = sqlx::query_scalar("SELECT chat_id FROM messages WHERE event_id = ?")
            .bind(&msg2)
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(&chat_id, chat_pk);
        let reactors: Vec<String> = sqlx::query_scalar(
            "SELECT participant_id FROM reactions WHERE event_id = ? ORDER BY participant_id",
        )
        .bind(&msg2)
        .fetch_all(sqlite)
        .await
        .unwrap();
        let mut expected_reactors = vec![
            import_participant_id(source, "bob"),
            import_participant_id(source, "carol"),
        ];
        expected_reactors.sort();
        assert_eq!(reactors, expected_reactors);
        let mentioned: Vec<String> =
            sqlx::query_scalar("SELECT participant_id FROM mentions WHERE event_id = ?")
                .bind(&msg2)
                .fetch_all(sqlite)
                .await
                .unwrap();
        assert_eq!(mentioned, vec![import_participant_id(source, "bob")]);
        let msg1_chat: String =
            sqlx::query_scalar("SELECT e.chat_id FROM attachments a JOIN events e ON e.event_id = a.event_id WHERE a.event_id = ?")
                .bind(&msg1)
                .fetch_one(sqlite)
                .await
                .unwrap();
        assert_eq!(&msg1_chat, chat_pk);
    }
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE provenance = 'import'"
        )
        .await,
        28
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE provenance = 'import'"
        )
        .await,
        20
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM attachments").await, 6);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM files").await, 3);

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn telegram_edited_unixtime_and_local_iso_and_mention_entities() {
    let dir = temp_dir("tg-edited-mentions");
    let export = dir.join("export");
    std::fs::create_dir_all(&export).unwrap();
    let value = json!({
        "id": 7,
        "name": "Edited chat",
        "type": "channel",
        "messages": [
            {
                "id": 1,
                "type": "message",
                "date": 1700000000,
                "from": "A",
                "from_id": "u1",
                "text": "synthetic z",
                "edited": "2023-11-15T00:00:00Z"
            },
            {
                "id": 2,
                "type": "message",
                "date": 1700000001,
                "from": "A",
                "from_id": "u1",
                "text": ["local ", {"type": "bold", "text": "with"}, {"type": "text_mention", "text": " Dan", "user": {"id": "u4", "first_name": "Dan"}}, {"type": "mention", "text": " @bob"}],
                "edited": "2023-11-15T03:00:00",
                "edited_unixtime": 1700006500
            },
            {
                "id": 3,
                "type": "message",
                "date": 1700000002,
                "from": "A",
                "from_id": "u1",
                "text": "local only",
                "edited": "2023-11-15T03:00:00"
            }
        ]
    });
    std::fs::write(export.join("result.json"), value.to_string()).unwrap();
    let pool = fresh_pool(&dir).await;
    let report = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("tg_edited", &export).with_files_dir(dir.join("files")),
    )
    .await
    .unwrap();
    assert_eq!(report.events_total, 6);
    assert_eq!(report.inserted_events, 6);
    assert_eq!(report.projected_messages, 3);
    assert_eq!(report.errors, 0);
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let expected_z = chrono::DateTime::parse_from_rfc3339("2023-11-15T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let expected_unixtime = 1_700_006_500_000i64;
    let expected_local =
        chrono::NaiveDateTime::parse_from_str("2023-11-15T03:00:00", "%Y-%m-%dT%H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_millis();
    for (message_id, expected_edit_ts) in [
        ("7:1", expected_z),
        ("7:2", expected_unixtime),
        ("7:3", expected_local),
    ] {
        let event_id = deterministic_import_event_id("tg_edited", message_id);
        let (is_edited, edit_ts): (bool, Option<i64>) =
            sqlx::query_as("SELECT is_edited, edit_ts FROM messages WHERE event_id = ?")
                .bind(&event_id)
                .fetch_one(sqlite)
                .await
                .unwrap();
        assert!(is_edited, "message {message_id} must be edited");
        assert_eq!(edit_ts, Some(expected_edit_ts), "message {message_id}");
        let edit_event = deterministic_import_event_id("tg_edited", &format!("{message_id}:edit"));
        assert_eq!(
            count(
                &pool,
                &format!("SELECT COUNT(*) FROM events WHERE event_id = '{edit_event}'")
            )
            .await,
            1
        );
    }
    let meta2 = metadata_for_event(&pool, &deterministic_import_event_id("tg_edited", "7:2")).await;
    assert_eq!(meta2["content"]["body"], "local with Dan @bob");
    let mention_external: Vec<String> = sqlx::query_scalar(
        "SELECT p.external_id FROM mentions m JOIN participants p ON p.participant_id = m.participant_id WHERE m.event_id = ? ORDER BY p.external_id",
    )
    .bind(deterministic_import_event_id("tg_edited", "7:2"))
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(mention_external, vec!["@bob".to_string(), "u4".to_string()]);
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn telegram_rejects_absolute_parent_and_symlink_media_paths() {
    let dir = temp_dir("tg-path-safety");
    let export = dir.join("export");
    std::fs::create_dir_all(&export).unwrap();
    let outside = dir.join("outside.jpg");
    std::fs::write(&outside, b"outside-secret-bytes").unwrap();
    let outside_abs = std::fs::canonicalize(&outside)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, export.join("link.jpg")).unwrap();
    let mut messages = vec![
        json!({"id": 1, "type": "message", "date": 1700000000, "from": "A", "from_id": "u1", "photo": outside_abs, "text": "abs"}),
        json!({"id": 2, "type": "message", "date": 1700000001, "from": "A", "from_id": "u1", "file": "../outside.jpg", "text": "parent"}),
        json!({"id": 3, "type": "message", "date": 1700000002, "from": "A", "from_id": "u1", "photo": format!("file://{}", outside_abs), "text": "file-url"}),
    ];
    #[cfg(unix)]
    messages.push(json!({"id": 4, "type": "message", "date": 1700000003, "from": "A", "from_id": "u1", "photo": "link.jpg", "text": "symlink"}));
    let value = json!({
        "id": 9,
        "name": "Path safety",
        "type": "personal_chat",
        "messages": messages
    });
    std::fs::write(export.join("result.json"), value.to_string()).unwrap();
    let files_dir = dir.join("files");
    let pool = fresh_pool(&dir).await;
    let report = import_path(
        &pool,
        ImportKind::TelegramDesktop,
        ImportOptions::new("tg_paths", &export).with_files_dir(&files_dir),
    )
    .await
    .unwrap();
    let expected = if cfg!(unix) { 4 } else { 3 };
    assert_eq!(report.events_total, expected);
    assert_eq!(report.inserted_events, expected);
    assert_eq!(report.errors, 0);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM attachments").await, 0);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM files").await, 0);
    assert!(!files_dir.exists() || std::fs::read_dir(&files_dir).unwrap().next().is_none());
    for id in 1..=expected {
        let meta = metadata_for_event(
            &pool,
            &deterministic_import_event_id("tg_paths", &format!("9:{id}")),
        )
        .await;
        assert_eq!(meta["content"]["import_attachments"][0]["exists"], false);
    }
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn discord_content_mentions_and_reactions_without_users() {
    let dir = temp_dir("discord-edge");
    let file = dir.join("edge.json");
    let value = json!({
        "guild": {"id": "g9", "name": "Edge Guild"},
        "channel": {"id": "888", "name": "edge", "type": "GuildText"},
        "messages": [
            {
                "id": "m1",
                "type": "Default",
                "timestamp": "2023-11-14T22:13:20Z",
                "content": "Hello <@777> and <@!888>",
                "author": {"id": "u1", "name": "u1"},
                "attachments": [],
                "embeds": [],
                "mentions": [],
                "reactions": [{"emoji": {"name": "🔥"}, "count": 5, "users": []}]
            }
        ]
    });
    std::fs::write(&file, value.to_string()).unwrap();
    let pool = fresh_pool(&dir).await;
    let report = import_path(
        &pool,
        ImportKind::DiscordChatExporter,
        ImportOptions::new("discord_edge", &file).with_files_dir(dir.join("files")),
    )
    .await
    .unwrap();
    assert_eq!(report.events_total, 1);
    assert_eq!(report.inserted_events, 1);
    assert_eq!(report.projected_messages, 1);
    assert_eq!(report.errors, 0);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM reactions").await, 0);
    let event_id = deterministic_import_event_id("discord_edge", "888:m1");
    let meta = metadata_for_event(&pool, &event_id).await;
    assert_eq!(meta["content"]["mentions"], json!(["777", "888"]));
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("sqlite")
    };
    let mut mentions: Vec<String> = sqlx::query_scalar(
        "SELECT p.external_id FROM mentions m JOIN participants p ON p.participant_id = m.participant_id WHERE m.event_id = ? ORDER BY p.external_id",
    )
    .bind(&event_id)
    .fetch_all(sqlite)
    .await
    .unwrap();
    mentions.sort();
    assert_eq!(mentions, vec!["777".to_string(), "888".to_string()]);
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn claude_explicit_file_errors_empty_directory_oversize_nonutf8_and_last_line_without_newline()
 {
    let dir = temp_dir("claude-limits");
    let pool = fresh_pool(&dir).await;

    let empty_dir = dir.join("empty-projects");
    std::fs::create_dir_all(&empty_dir).unwrap();
    let empty_error = import_path(
        &pool,
        ImportKind::ClaudeJsonl,
        ImportOptions::new("claude_empty", &empty_dir).with_files_dir(dir.join("files")),
    )
    .await
    .unwrap_err();
    assert!(
        empty_error.to_string().contains("no .jsonl"),
        "unexpected error: {empty_error}"
    );

    let broken_file = dir.join("broken.jsonl");
    std::fs::write(&broken_file, "{not json}\n").unwrap();
    let broken_error = import_path(
        &pool,
        ImportKind::ClaudeJsonl,
        ImportOptions::new("claude_bad", &broken_file).with_files_dir(dir.join("files")),
    )
    .await
    .unwrap_err();
    assert!(
        broken_error.to_string().contains("invalid")
            || broken_error.to_string().contains("malformed"),
        "unexpected error: {broken_error}"
    );

    let projects = dir.join("projects");
    let session_file = projects.join("proj").join("session-limits.jsonl");
    std::fs::create_dir_all(session_file.parent().unwrap()).unwrap();
    let valid = json!({
        "type": "user",
        "uuid": "u-last",
        "sessionId": "session-limits",
        "timestamp": "2026-12-17T12:00:00Z",
        "message": {"role": "user", "content": "last line without newline"}
    });
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&[0xff, 0xfe, b'\n']);
    bytes.extend_from_slice(&vec![b'x'; 700]);
    bytes.push(b'\n');
    bytes.extend_from_slice(valid.to_string().as_bytes());
    std::fs::write(&session_file, bytes).unwrap();
    let mut options = ImportOptions::new("claude_limits", &projects)
        .with_files_dir(dir.join("files"))
        .with_batch_size(1);
    options.max_line_bytes = 512;
    let report = import_path(&pool, ImportKind::ClaudeJsonl, options)
        .await
        .unwrap();
    assert_eq!(report.sources_imported, 1);
    assert_eq!(report.events_total, 1);
    assert_eq!(report.inserted_events, 1);
    assert_eq!(report.projected_messages, 1);
    assert_eq!(report.errors, 2);
    let event_id = deterministic_event_id("session-limits", "u-last");
    let meta = metadata_for_event(&pool, &event_id).await;
    assert_eq!(meta["role"], "user");
    assert_eq!(meta["session_id"], "session-limits");
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

struct RecordingImportSink {
    batches: Mutex<Vec<(Vec<String>, Option<String>)>>,
    stop_after_first: bool,
}

impl RecordingImportSink {
    fn new(stop_after_first: bool) -> Self {
        Self {
            batches: Mutex::new(Vec::new()),
            stop_after_first,
        }
    }

    fn event_ids(&self) -> Vec<String> {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(events, _)| events.clone())
            .collect()
    }

    fn cursors(&self) -> Vec<Option<String>> {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .map(|(_, cursor)| cursor.clone())
            .collect()
    }
}

#[async_trait]
impl BackfillBatchSink for RecordingImportSink {
    async fn write_batch(
        &self,
        events: Vec<se_memory_core::ingest::NormalizedEvent>,
        next_cursor: Option<String>,
    ) -> Result<BatchInsertion, DriverError> {
        let ids: Vec<String> = events.iter().map(|event| event.event_id.clone()).collect();
        self.batches.lock().unwrap().push((ids, next_cursor));
        if self.stop_after_first {
            return Err(DriverError::Shutdown);
        }
        Ok(BatchInsertion {
            inserted: events.len(),
            skipped: 0,
        })
    }

    async fn progress(&self, _message: &str) {}
}

#[tokio::test]
async fn importer_driver_resumes_from_batch_cursor_after_shutdown() {
    let dir = temp_dir("driver-resume");
    let pool = fresh_pool(&dir).await;
    let driver = ImporterBackfillDriver::new(
        pool.clone(),
        "resume_tg",
        ImportKind::TelegramDesktop,
        fixtures_dir().join("tg-export"),
    )
    .with_files_dir(dir.join("files"))
    .with_batch_size(2);
    driver.start().await.unwrap();
    let range = BackfillRange {
        job_id: "job-resume".into(),
        source_id: "resume_tg".into(),
        chat_id: None,
        from_ts: 0,
        to_ts: 10_000_000_000_000,
        cursor: None,
    };
    let first_sink = RecordingImportSink::new(true);
    let error = driver
        .backfill(range.clone(), &first_sink)
        .await
        .unwrap_err();
    assert!(
        matches!(error, DriverError::Shutdown),
        "unexpected error: {error:?}"
    );
    let first_ids = first_sink.event_ids();
    assert_eq!(first_ids.len(), 2);
    assert_eq!(
        first_ids[0],
        deterministic_import_event_id("resume_tg", "100:1")
    );
    assert_eq!(
        first_ids[1],
        deterministic_import_event_id("resume_tg", "100:2")
    );
    assert_eq!(first_sink.cursors(), vec![Some("batch:1".to_string())]);

    let second_sink = RecordingImportSink::new(false);
    let mut resumed_range = range.clone();
    resumed_range.cursor = Some("batch:1".to_string());
    driver.backfill(resumed_range, &second_sink).await.unwrap();
    let second_ids = second_sink.event_ids();
    assert_eq!(second_ids.len(), 6);
    assert_eq!(
        second_ids.first().map(String::as_str),
        Some(deterministic_import_event_id("resume_tg", "100:3").as_str())
    );
    assert_eq!(
        second_sink.cursors(),
        vec![
            Some("batch:2".to_string()),
            Some("batch:3".to_string()),
            Some("batch:4".to_string()),
        ]
    );
    let mut combined = first_ids;
    combined.extend(second_ids);
    combined.sort();
    combined.dedup();
    assert_eq!(combined.len(), 8);
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM events").await,
        0,
        "custom sink does not ingest; only cursor/batch behavior is checked"
    );
    driver.stop().await.unwrap();
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn importer_driver_uses_tailer_max_line_bytes_from_config() {
    let dir = temp_dir("driver-line-limit");
    let projects = dir.join("projects");
    let file = projects.join("p").join("s.jsonl");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let valid = json!({
        "type": "user", "uuid": "u1", "sessionId": "s",
        "timestamp": "2026-12-17T12:00:00Z",
        "message": {"role": "user", "content": "x"}
    });
    let mut bytes = vec![b'x'; 300];
    bytes.push(b'\n');
    bytes.extend_from_slice(valid.to_string().as_bytes());
    bytes.push(b'\n');
    std::fs::write(&file, bytes).unwrap();
    let mut config = AppConfig::default();
    config.tailer.max_line_bytes = 250;
    config.importers = vec![se_memory_core::config::ImporterConfig {
        source_id: "claude_driver_limits".into(),
        kind: "claude-jsonl".into(),
        path: projects.to_string_lossy().into_owned(),
        chat: None,
        project: None,
        batch_size: Some(1),
    }];
    let pool = fresh_pool(&dir).await;
    let driver =
        ImporterBackfillDriver::from_config_entry(pool.clone(), &config, &config.importers[0])
            .unwrap();
    driver.start().await.unwrap();
    let sink = RecordingImportSink::new(false);
    driver
        .backfill(
            BackfillRange {
                job_id: "job-limit".into(),
                source_id: "claude_driver_limits".into(),
                chat_id: None,
                from_ts: 0,
                to_ts: 10_000_000_000_000,
                cursor: None,
            },
            &sink,
        )
        .await
        .unwrap();
    // Oversized 300-byte line is skipped due to tailer.max_line_bytes=250;
    // only the valid record is emitted.
    assert_eq!(sink.event_ids().len(), 1);
    driver.stop().await.unwrap();
    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}
