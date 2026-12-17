//! Task 22 acceptance tests: Telegram Desktop, DiscordChatExporter and bulk
//! Claude JSONL importers, CLI, backfill importer driver, idempotency and
//! tailer overlap (SQLite + repo fixtures).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use se_memory_core::backfill::store;
use se_memory_core::backfill::{BackfillConfig, BackfillOrchestrator, BackfillRequest, api_router};
use se_memory_core::config::{AppConfig, TailerConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::importers::{ImportKind, ImportOptions, ImporterBackfillDriver, import_path};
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

    let id1 = deterministic_import_event_id("telegram_main", "100:1");
    let id2 = deterministic_import_event_id("telegram_main", "100:2");
    let id3 = deterministic_import_event_id("telegram_main", "100:3");
    let id4 = deterministic_import_event_id("telegram_main", "100:4");
    let id5 = deterministic_import_event_id("telegram_main", "100:5");
    let id6 = deterministic_import_event_id("telegram_main", "100:6");
    assert_eq!(
        message_row(&pool, &id2).await.1.as_deref(),
        Some("Look: bold site")
    );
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
        sqlx::query_scalar("SELECT chat_type FROM chats WHERE source_id = ? AND chat_id = ?")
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
    let chat = Repository::new(&pool)
        .get_chat("555")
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
    assert_eq!(
        reaction_users,
        vec![
            ("bob".to_string(), "👍".to_string()),
            ("carol".to_string(), "👍".to_string())
        ]
    );
    let mention_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM mentions WHERE event_id = ? AND participant_id = 'bob'",
    )
    .bind(&msg2)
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
        log2.lines()
            .filter(|line| line.contains("plugin=importers"))
            .count(),
        2
    );
    assert!(log2.contains("inserted=0"), "log2: {log2}");
    assert!(log2.contains("skipped=8"), "log2: {log2}");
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
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM messages WHERE chat_id = '-200' AND provenance = 'import'"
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
