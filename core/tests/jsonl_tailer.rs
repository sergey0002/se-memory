//! Task 19: JSONL transcript tailer, tool-noise normalization, token/salience
//! derivation and compression protocol tests (SQLite + temp files).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::config::{AppConfig, TailerConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::Ingestor;
use se_memory_core::new_ulid;
use se_memory_core::repo::{MessageFilters, SearchProvider, snippet};
use se_memory_core::session_protocol;
use se_memory_core::sessions::{CreateBinding, RegisterSession, SessionRegistry};
use se_memory_core::tailer::{Tailer, get_file_cursor};
use se_memory_core::transcript::{
    HARNESS_CLAUDE_CODE, HARNESS_CODEX, ParsedItem, TranscriptParser,
};
use serde_json::{Value, json};
use tokio::sync::watch;
use tower::ServiceExt;

const BEARER: &str = "test-protocol-bearer-secret";

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-tailer-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create tailer test dir");
    dir
}

fn migration_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(&config, &migration_dir())
        .await
        .expect("init sqlite test db")
}

fn tailer_config(claude_dir: &Path, codex_dir: &Path) -> TailerConfig {
    TailerConfig {
        enabled: true,
        poll_interval_ms: 20,
        claude_projects_dir: claude_dir.to_string_lossy().into_owned(),
        codex_sessions_dir: codex_dir.to_string_lossy().into_owned(),
        normalization: se_memory_core::config::NormalizationConfig {
            dump_budget_chars: 512,
            test_log_budget_chars: 400,
            tool_args_budget_chars: 80,
            repeated_min_chars: 600,
        },
        ..Default::default()
    }
}

fn claude_main_path(root: &Path, project: &str, session_id: &str) -> PathBuf {
    let path = root.join(project).join(format!("{session_id}.jsonl"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    path
}

fn append_line(path: &Path, line: &Value) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("open jsonl");
    writeln!(file, "{}", serde_json::to_string(line).unwrap()).unwrap();
    file.flush().unwrap();
}

fn append_raw(path: &Path, text: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("open jsonl raw");
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
}

fn claude_user(uuid: &str, session: &str, ts: &str, text: &str) -> Value {
    json!({
        "type": "user",
        "uuid": uuid,
        "parentUuid": null,
        "sessionId": session,
        "timestamp": ts,
        "isSidechain": false,
        "cwd": "/work/repo",
        "message": {"role": "user", "content": text}
    })
}

fn claude_assistant(uuid: &str, session: &str, ts: &str, content: Value) -> Value {
    json!({
        "type": "assistant",
        "uuid": uuid,
        "parentUuid": null,
        "sessionId": session,
        "timestamp": ts,
        "isSidechain": false,
        "message": {"role": "assistant", "model": "claude-sonnet", "content": content}
    })
}

fn claude_tool_result(uuid: &str, session: &str, ts: &str, text: &str) -> Value {
    json!({
        "type": "user",
        "uuid": uuid,
        "parentUuid": null,
        "sessionId": session,
        "timestamp": ts,
        "isSidechain": false,
        "message": {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "call-1", "content": text}]
        }
    })
}

async fn count_messages(pool: &DbPool, chat_id: &str) -> i64 {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite")
    };
    sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE chat_id = ?")
        .bind(chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap()
}

async fn metadata_for_event(pool: &DbPool, event_id: &str) -> Value {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite")
    };
    let metadata: Option<String> =
        sqlx::query_scalar("SELECT metadata FROM messages WHERE event_id = ?")
            .bind(event_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    serde_json::from_str(&metadata.unwrap_or_else(|| "{}".into())).unwrap()
}

fn bearer_request(
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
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
async fn claude_tailer_incremental_restart_cursor_roles_and_sidechain() {
    let dir = temp_dir("claude-inc");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session = "claude-sess-1";
    let source = claude_main_path(&claude_root, "proj-a", session);

    append_line(
        &source,
        &claude_user(
            "u1",
            session,
            "2026-12-17T10:00:00Z",
            "Please fix the parser",
        ),
    );
    append_line(
        &source,
        &claude_assistant(
            "a1",
            session,
            "2026-12-17T10:01:00Z",
            json!([{"type": "text", "text": "Decision: keep polling watcher"}]),
        ),
    );
    append_line(
        &source,
        &claude_assistant(
            "a2",
            session,
            "2026-12-17T10:02:00Z",
            json!([{"type": "tool_use", "name": "Read", "input": {"file_path": "/work/repo/src/parser.rs"}}]),
        ),
    );
    append_line(
        &source,
        &claude_tool_result(
            "t1",
            session,
            "2026-12-17T10:03:00Z",
            "fn parse() { ok(); }",
        ),
    );
    // Service record without uuid is skipped.
    append_line(
        &source,
        &json!({"type": "queue-operation", "sessionId": session, "ts": 1}),
    );
    // Sidechain subagent transcript lives under <project>/<session>/subagents/.
    let sub_path = claude_root
        .join("proj-a")
        .join(session)
        .join("subagents")
        .join("agent-sub42.jsonl");
    std::fs::create_dir_all(sub_path.parent().unwrap()).unwrap();
    append_line(
        &sub_path,
        &json!({
            "type": "user",
            "uuid": "su1",
            "sessionId": session,
            "agentId": "sub42",
            "timestamp": "2026-12-17T10:04:00Z",
            "isSidechain": true,
            "message": {"role": "user", "content": "sidechain question"}
        }),
    );

    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config.clone());
    let report = tailer.scan_once().await.unwrap();
    assert!(report.messages_processed >= 5, "report={report:?}");
    assert_eq!(report.errors, 0);

    let registry = SessionRegistry::new(&pool);
    let main_session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, session)
        .await
        .unwrap()
        .expect("main session registered");
    assert_eq!(main_session.agent_kind, "main");
    assert_eq!(main_session.model.as_deref(), Some("claude-sonnet"));
    let sub_session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, &format!("{session}:agent-sub42"))
        .await
        .unwrap()
        .expect("subagent session registered");
    assert_eq!(sub_session.agent_kind, "subagent");
    assert_eq!(
        sub_session.parent_session_id.as_deref(),
        Some(main_session.session_id.as_str())
    );
    assert_ne!(sub_session.chat_id, main_session.chat_id);

    // Roles/kinds in messages.metadata (no role column), deterministic IDs.
    let u1_id = se_memory_core::deterministic_event_id(session, "u1");
    let a1_id = se_memory_core::deterministic_event_id(session, "a1");
    let a2_id = se_memory_core::deterministic_event_id(session, "a2");
    let t1_id = se_memory_core::deterministic_event_id(session, "t1");
    assert_eq!(metadata_for_event(&pool, &u1_id).await["role"], "user");
    let decision_meta = metadata_for_event(&pool, &a1_id).await;
    assert_eq!(decision_meta["role"], "assistant");
    assert_eq!(decision_meta["kind"], "decision");
    let tool_use_meta = metadata_for_event(&pool, &a2_id).await;
    assert_eq!(tool_use_meta["role"], "assistant");
    assert_eq!(tool_use_meta["kind"], "tool_use");
    let tool_meta = metadata_for_event(&pool, &t1_id).await;
    assert_eq!(tool_meta["role"], "tool");
    assert_eq!(tool_meta["kind"], "tool_result");
    assert_eq!(tool_meta["token_estimated"], true);
    assert_eq!(tool_meta["token_estimator"], "heuristic_v1");
    // Decision salience is above tool noise; token_count/salience filled.
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let (decision_salience, decision_tokens): (f64, i64) =
        sqlx::query_as("SELECT salience, token_count FROM messages WHERE event_id = ?")
            .bind(&a1_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    let (tool_salience, tool_tokens): (f64, i64) =
        sqlx::query_as("SELECT salience, token_count FROM messages WHERE event_id = ?")
            .bind(&t1_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(decision_tokens > 0 && tool_tokens > 0);
    assert!(decision_salience > tool_salience);

    let cursor = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .expect("file cursor persisted");
    let first_offset = cursor.byte_offset;
    assert_eq!(
        first_offset,
        std::fs::metadata(&source).unwrap().len() as i64
    );
    assert_eq!(cursor.last_uuid.as_deref(), Some("t1"));
    assert_eq!(count_messages(&pool, &main_session.chat_id).await, 4);
    assert_eq!(count_messages(&pool, &sub_session.chat_id).await, 1);

    // Append new lines: only new ones are ingested.
    append_line(
        &source,
        &claude_user("u2", session, "2026-12-17T10:05:00Z", "second question"),
    );
    let report2 = tailer.scan_once().await.unwrap();
    assert_eq!(report2.messages_processed, 1);
    assert_eq!(count_messages(&pool, &main_session.chat_id).await, 5);
    let cursor2 = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert!(cursor2.byte_offset > first_offset);

    // Incomplete trailing line (no newline) waits; appending newline ingests it.
    let partial = serde_json::to_string(&claude_user(
        "u3",
        session,
        "2026-12-17T10:06:00Z",
        "partial line",
    ))
    .unwrap();
    append_raw(&source, &partial);
    tailer.scan_once().await.unwrap();
    assert_eq!(count_messages(&pool, &main_session.chat_id).await, 5);
    append_raw(&source, "\n");
    tailer.scan_once().await.unwrap();
    assert_eq!(count_messages(&pool, &main_session.chat_id).await, 6);

    // Malformed JSON line is logged/skipped without killing the scan.
    append_raw(&source, "{not valid json\n");
    append_line(
        &source,
        &claude_user("u4", session, "2026-12-17T10:07:00Z", "after bad line"),
    );
    let report_bad = tailer.scan_once().await.unwrap();
    assert!(report_bad.errors >= 1);
    assert_eq!(report_bad.messages_processed, 1);
    assert_eq!(count_messages(&pool, &main_session.chat_id).await, 7);

    // Restart: a fresh pool/tailer on the same DB does not re-ingest anything.
    drop(tailer);
    pool.close().await;
    let reopened = fresh_pool(&dir).await;
    let tailer2 = Tailer::new(reopened.clone(), config.clone());
    let restart_report = tailer2.scan_once().await.unwrap();
    assert_eq!(restart_report.messages_processed, 0);
    assert_eq!(count_messages(&reopened, &main_session.chat_id).await, 7);
    let total_events: i64 = reopened.fetch("SELECT COUNT(*) FROM events").await.unwrap();
    assert_eq!(total_events, 8); // 7 main + 1 subagent
    // Append after restart still works.
    append_line(
        &source,
        &claude_user("u5", session, "2026-12-17T10:08:00Z", "after restart"),
    );
    let report_after = tailer2.scan_once().await.unwrap();
    assert_eq!(report_after.messages_processed, 1);
    assert_eq!(count_messages(&reopened, &main_session.chat_id).await, 8);

    // Truncation (size decreased) resets offset; duplicate uuid dedups, new one lands.
    let old_offset = get_file_cursor(&reopened, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap()
        .byte_offset;
    assert!(old_offset > 100);
    let short_content = format!(
        "{}\n{}\n",
        serde_json::to_string(&claude_user(
            "u1",
            session,
            "2026-12-17T10:00:00Z",
            "replayed"
        ))
        .unwrap(),
        serde_json::to_string(&claude_user(
            "u6",
            session,
            "2026-12-17T10:09:00Z",
            "after truncate"
        ))
        .unwrap()
    );
    std::fs::write(&source, &short_content).unwrap();
    let trunc_report = tailer2.scan_once().await.unwrap();
    assert!(trunc_report.messages_processed >= 1);
    assert_eq!(count_messages(&reopened, &main_session.chat_id).await, 9);
    let cursor3 = get_file_cursor(&reopened, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor3.byte_offset,
        std::fs::metadata(&source).unwrap().len() as i64
    );
    let u1_id = se_memory_core::deterministic_event_id(session, "u1");
    let DbPool::Sqlite(sqlite) = &reopened else {
        panic!("expected sqlite")
    };
    let u1_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_id = ?")
        .bind(&u1_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(u1_count, 1);

    // Rotation/inode change with length >= old offset also resets and dedups.
    let _ = std::fs::remove_file(&source);
    let replaced = format!(
        "{}\n{}\n{}\n",
        serde_json::to_string(&claude_user(
            "u1",
            session,
            "2026-12-17T10:00:00Z",
            "replayed"
        ))
        .unwrap(),
        serde_json::to_string(&claude_user(
            "u6",
            session,
            "2026-12-17T10:09:00Z",
            "replayed2"
        ))
        .unwrap(),
        serde_json::to_string(&claude_user(
            "u7",
            session,
            "2026-12-17T10:10:00Z",
            "after rotate"
        ))
        .unwrap()
    );
    std::fs::write(&source, replaced).unwrap();
    let rotate_report = tailer2.scan_once().await.unwrap();
    assert!(rotate_report.messages_processed >= 1);
    assert_eq!(count_messages(&reopened, &main_session.chat_id).await, 10);

    reopened.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn codex_tailer_links_parent_and_detects_compaction_fallback_gap() {
    let dir = temp_dir("codex");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let parent_id = "codex-parent";
    let child_id = "codex-child";
    let parent_path = codex_root
        .join("2026/12/17")
        .join("rollout-2026-12-17T10-00-00-parent.jsonl");
    std::fs::create_dir_all(parent_path.parent().unwrap()).unwrap();
    let child_path = codex_root
        .join("2026/12/17")
        .join("rollout-2026-12-17T10-05-00-child.jsonl");

    let meta_parent = json!({
        "timestamp": "2026-12-17T10:00:00Z",
        "ordinal": 0,
        "type": "session_meta",
        "payload": {"id": parent_id, "cwd": "/work/codex"}
    });
    let meta_child = json!({
        "timestamp": "2026-12-17T10:05:00Z",
        "ordinal": 0,
        "type": "session_meta",
        "payload": {
            "id": child_id,
            "parent_thread_id": parent_id,
            "thread_source": "subagent",
            "source": {"subagent": {"thread_spawn": {"parent_thread_id": parent_id, "depth": 1}}}
        }
    });
    append_line(&parent_path, &meta_parent);
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:01Z",
            "ordinal": 1,
            "type": "event_msg",
            "payload": {"type": "user_message", "message": "codex user question"}
        }),
    );
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:02Z",
            "ordinal": 2,
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "Decision: use ordinal ids"}]
            }
        }),
    );
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:03Z",
            "ordinal": 3,
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "name": "shell",
                "arguments": "{\"command\":\"cat /work/codex/file.rs\",\"path\":\"/work/codex/file.rs\"}"
            }
        }),
    );
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:04Z",
            "ordinal": 4,
            "type": "response_item",
            "payload": {"type": "function_call_output", "output": "command output"}
        }),
    );
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:05Z",
            "ordinal": 5,
            "type": "response_item",
            "payload": {"type": "agent_message", "message": "response item agent message"}
        }),
    );
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:00:06Z",
            "ordinal": 6,
            "type": "response_item",
            "payload": {
                "type": "user_message",
                "content": [{"type": "input_text", "text": "response item user message"}]
            }
        }),
    );
    append_line(&child_path, &meta_child);
    append_line(
        &child_path,
        &json!({
            "timestamp": "2026-12-17T10:05:01Z",
            "ordinal": 1,
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "child subagent task"}]
            }
        }),
    );

    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config.clone());
    let report = tailer.scan_once().await.unwrap();
    assert_eq!(report.errors, 0);
    assert!(report.messages_processed >= 5, "report={report:?}");

    let registry = SessionRegistry::new(&pool);
    let parent = registry
        .find_session_by_external(HARNESS_CODEX, parent_id)
        .await
        .unwrap()
        .unwrap();
    let child = registry
        .find_session_by_external(HARNESS_CODEX, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.agent_kind, "main");
    assert_eq!(child.agent_kind, "subagent");
    assert_eq!(
        child.parent_session_id.as_deref(),
        Some(parent.session_id.as_str())
    );
    assert_eq!(count_messages(&pool, &parent.chat_id).await, 6);
    assert_eq!(count_messages(&pool, &child.chat_id).await, 1);
    let decision_id = se_memory_core::deterministic_event_id(parent_id, "2");
    assert_eq!(
        metadata_for_event(&pool, &decision_id).await["kind"],
        "decision"
    );
    // response_item agent_message/user_message are no longer dropped.
    let agent_item_id = se_memory_core::deterministic_event_id(parent_id, "5");
    let agent_item_meta = metadata_for_event(&pool, &agent_item_id).await;
    assert_eq!(agent_item_meta["role"], "assistant");
    assert_eq!(agent_item_meta["kind"], "message");
    let user_item_id = se_memory_core::deterministic_event_id(parent_id, "6");
    let user_item_meta = metadata_for_event(&pool, &user_item_id).await;
    assert_eq!(user_item_meta["role"], "user");
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let agent_raw: String = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
        .bind(&agent_item_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert!(agent_raw.contains("response item agent message"));
    assert!(agent_raw.contains("agent_message"));
    let agent_text: String =
        sqlx::query_scalar("SELECT text_body FROM messages WHERE event_id = ?")
            .bind(&agent_item_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(agent_text.contains("response item agent message"));

    // Fallback compaction marker without PreCompact hook: empty summary + gap.
    append_line(
        &parent_path,
        &json!({
            "timestamp": "2026-12-17T10:06:00Z",
            "ordinal": 7,
            "type": "compacted",
            "payload": {"message": ""}
        }),
    );
    let report2 = tailer.scan_once().await.unwrap();
    assert_eq!(report2.compactions_detected, 1, "report={report2:?}");
    let compactions = session_protocol::list_compactions(&pool, &parent.session_id)
        .await
        .unwrap();
    assert_eq!(compactions.len(), 1);
    assert_eq!(compactions[0]["summary_text"], "");
    assert_eq!(compactions[0]["gap"], true);
    assert_eq!(compactions[0]["trigger_kind"], "auto");
    assert!(compactions[0]["to_event_id"].is_string());
    assert_eq!(
        compactions[0]["compaction_id"].as_str().unwrap(),
        session_protocol::fallback_compaction_id(&parent.session_id, "7")
    );

    // Re-scan does not create a second fallback compaction row.
    tailer.scan_once().await.unwrap();
    let compactions = session_protocol::list_compactions(&pool, &parent.session_id)
        .await
        .unwrap();
    assert_eq!(compactions.len(), 1);

    // Replay the whole file via inode change/truncation: duplicate events and
    // the fallback compaction marker are idempotent (ON CONFLICT branch runs).
    let full_content = std::fs::read(&parent_path).unwrap();
    // Truncate explicitly so the cursor reset does not depend on whether the
    // filesystem reuses the inode after remove+create (some tmpfs setups do).
    std::fs::write(&parent_path, "").unwrap();
    let truncate_report = tailer.scan_once().await.unwrap();
    assert_eq!(truncate_report.errors, 0);
    std::fs::write(&parent_path, &full_content).unwrap();
    let replay_report = tailer.scan_once().await.unwrap();
    assert!(
        replay_report.messages_processed >= 6,
        "report={replay_report:?}"
    );
    assert_eq!(count_messages(&pool, &parent.chat_id).await, 6);
    let compactions = session_protocol::list_compactions(&pool, &parent.session_id)
        .await
        .unwrap();
    assert_eq!(compactions.len(), 1);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn checkpoint_compaction_hook_endpoints_auth_and_precompact_tail_sync() {
    let dir = temp_dir("protocol");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session_ext = "claude-compact-1";
    let source = claude_main_path(&claude_root, "proj-b", session_ext);
    append_line(
        &source,
        &claude_user("u1", session_ext, "2026-12-17T11:00:00Z", "first task"),
    );
    append_line(
        &source,
        &claude_assistant(
            "a1",
            session_ext,
            "2026-12-17T11:01:00Z",
            json!([{"type": "tool_use", "name": "Edit", "input": {"file_path": "/work/repo/src/lib.rs"}}]),
        ),
    );
    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config.clone());
    tailer.scan_once().await.unwrap();
    let registry = SessionRegistry::new(&pool);
    let session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, session_ext)
        .await
        .unwrap()
        .unwrap();

    // Seed deterministic state from session_state + notes.
    pool.execute(&format!(
        "INSERT INTO session_state (session_id, brief_md, current_task, decisions, constraints, open_questions, files_touched, version, updated_at) \
         VALUES ('{}', 'old brief', 'task from agent', '[\"decision from state\"]', '[\"constraint-1\"]', '[\"open-1\"]', '[\"/work/repo/base.rs\"]', 3, 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO session_notes (note_id, session_id, kind, body, pinned, evidence, supersedes, created_at, created_by) \
         VALUES ('n1', '{}', 'decision', 'noted decision', TRUE, '[\"a1\"]', NULL, 'now', 'agent')",
        session.session_id
    ))
    .await
    .unwrap();

    // The last message is appended to disk but NOT scanned by the watcher yet.
    append_line(
        &source,
        &claude_user(
            "u2",
            session_ext,
            "2026-12-17T11:02:00Z",
            "last message before compact",
        ),
    );
    let last_event_id = se_memory_core::deterministic_event_id(session_ext, "u2");
    let before_last: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM messages WHERE event_id = '{}'",
            last_event_id
        ))
        .await
        .unwrap();
    assert_eq!(before_last, 0);

    let app = session_protocol::router(Arc::new(pool.clone()), BEARER, config.clone());
    // Auth: missing/wrong token -> 401; binding of another session -> 403.
    let missing = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/checkpoint", session.session_id),
            None,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    let wrong = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/checkpoint", session.session_id),
            Some("wrong"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
    let unknown = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/sessions/no-such-session/checkpoint",
            Some(BEARER),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let other_session = registry
        .register(RegisterSession::new(HARNESS_CLAUDE_CODE, "other-session"))
        .await
        .unwrap();
    let other_binding = registry
        .create_binding(CreateBinding::new(&other_session.session_id, "http"))
        .await
        .unwrap();
    let forbidden = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/checkpoint", session.session_id),
            Some(&other_binding.token),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    // PreCompact checkpoint: syncs the tail (last message ingested) before saving.
    let checkpoint_resp = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/checkpoint", session.session_id),
            Some(BEARER),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(checkpoint_resp.status(), StatusCode::OK);
    let checkpoint_json = json_body(checkpoint_resp).await;
    assert_eq!(checkpoint_json["trigger_kind"], "pre_compact");
    assert_eq!(checkpoint_json["covered_to_event_id"], last_event_id);
    assert_eq!(checkpoint_json["deduplicated"], false);
    let after_last: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM messages WHERE event_id = '{}'",
            last_event_id
        ))
        .await
        .unwrap();
    assert_eq!(after_last, 1, "pre-compaction tail must be ingested");
    let state_json = &checkpoint_json["state_json"];
    assert_eq!(state_json["task"], "task from agent");
    assert_eq!(
        state_json["active_files"],
        json!(["/work/repo/base.rs", "/work/repo/src/lib.rs"])
    );
    let decisions = state_json["decisions"].as_array().unwrap();
    assert!(decisions.iter().any(|value| value == "noted decision"));
    assert!(decisions.iter().any(|value| value == "decision from state"));
    assert_eq!(state_json["constraints"], json!(["constraint-1"]));
    assert_eq!(state_json["covered_to_event_id"], last_event_id);

    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let (cp_rows, cp_trigger, cp_covered): (i64, String, Option<String>) = (
        sqlx::query_scalar("SELECT COUNT(*) FROM session_checkpoints WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        sqlx::query_scalar("SELECT trigger_kind FROM session_checkpoints WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        sqlx::query_scalar(
            "SELECT covered_to_event_id FROM session_checkpoints WHERE session_id = ?",
        )
        .bind(&session.session_id)
        .fetch_one(sqlite)
        .await
        .unwrap(),
    );
    assert_eq!(cp_rows, 1);
    assert_eq!(cp_trigger, "pre_compact");
    assert_eq!(cp_covered.as_deref(), Some(last_event_id.as_str()));

    // Repeated PreCompact with no new events does not duplicate the checkpoint.
    let checkpoint_again = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/checkpoint", session.session_id),
            Some(BEARER),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(checkpoint_again.status(), StatusCode::OK);
    let again_json = json_body(checkpoint_again).await;
    assert_eq!(again_json["deduplicated"], true);
    let cp_rows_again: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM session_checkpoints WHERE session_id = '{}'",
            session.session_id
        ))
        .await
        .unwrap();
    assert_eq!(cp_rows_again, 1);

    // Compaction endpoint (SessionStart source=compact): writes compaction_events
    // and schedules asynchronous session_state rebuild.
    let compaction_resp = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/compaction", session.session_id),
            Some(BEARER),
            Some(json!({
                "summary": "Compacted summary of the session",
                "covered_range": {"from_event_id": last_event_id, "to_event_id": last_event_id},
                "pre_tokens": 120000,
                "post_tokens": 3000,
                "model": "claude-sonnet",
                "prompt_hash": "hash-123",
                "trigger": "auto"
            })),
        ))
        .await
        .unwrap();
    assert_eq!(compaction_resp.status(), StatusCode::OK);
    let compaction_json = json_body(compaction_resp).await;
    assert_eq!(
        compaction_json["summary_text"],
        "Compacted summary of the session"
    );
    assert_eq!(compaction_json["pre_tokens"], 120000);
    assert_eq!(compaction_json["post_tokens"], 3000);
    assert_eq!(compaction_json["state_rebuild"]["scheduled"], true);
    type CompactionAggregate = (
        i64,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    let (c_count, c_from, c_to, c_pre, c_post, c_model, c_hash): CompactionAggregate = sqlx::query_as(
        "SELECT COUNT(*), MIN(from_event_id), MIN(to_event_id), MIN(pre_tokens), MIN(post_tokens), MIN(model), MIN(prompt_hash) FROM compaction_events WHERE session_id = ?",
    )
    .bind(&session.session_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(c_count, 1);
    assert_eq!(c_from.as_deref(), Some(last_event_id.as_str()));
    assert_eq!(c_to.as_deref(), Some(last_event_id.as_str()));
    assert_eq!(c_pre, Some(120000));
    assert_eq!(c_post, Some(3000));
    assert_eq!(c_model.as_deref(), Some("claude-sonnet"));
    assert_eq!(c_hash.as_deref(), Some("hash-123"));

    // Wait for background deterministic rebuild to bump session_state.version.
    let mut version = 0i64;
    for _ in 0..50 {
        version = sqlx::query_scalar("SELECT version FROM session_state WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
        if version > 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        version > 3,
        "session_state.version did not increment: {version}"
    );
    let brief: String =
        sqlx::query_scalar("SELECT brief_md FROM session_state WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(brief.contains("task from agent"));
    assert!(brief.contains("Compacted summary of the session"));

    // Compaction endpoint auth/errors.
    let compaction_no_auth = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/compaction", session.session_id),
            None,
            Some(json!({"summary": "x"})),
        ))
        .await
        .unwrap();
    assert_eq!(compaction_no_auth.status(), StatusCode::UNAUTHORIZED);
    let compaction_forbidden = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/compaction", session.session_id),
            Some(&other_binding.token),
            Some(json!({"summary": "x"})),
        ))
        .await
        .unwrap();
    assert_eq!(compaction_forbidden.status(), StatusCode::FORBIDDEN);

    // Post-compact hook hint: Claude hookSpecificOutput.additionalContext.
    let hint = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/post-compact-context", session.session_id),
            Some(BEARER),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(hint.status(), StatusCode::OK);
    let hint_json = json_body(hint).await;
    let context = hint_json["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert_eq!(
        hint_json["hookSpecificOutput"]["hookEventName"],
        "SessionStart"
    );
    assert!(context.contains("session_brief()"));
    assert!(context.contains("session_recall"));
    assert!(context.contains(session_ext));

    let hook = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/hooks/session-start",
            Some(BEARER),
            Some(json!({"source": "compact", "session_id": session_ext})),
        ))
        .await
        .unwrap();
    assert_eq!(hook.status(), StatusCode::OK);
    let hook_json = json_body(hook).await;
    assert!(
        hook_json["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("session_brief()")
    );
    let non_compact = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/hooks/session-start",
            Some(BEARER),
            Some(json!({"source": "startup", "session_id": session_ext})),
        ))
        .await
        .unwrap();
    assert_eq!(non_compact.status(), StatusCode::OK);
    assert_eq!(json_body(non_compact).await, json!({}));
    let missing_source = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/hooks/session-start",
            Some(BEARER),
            Some(json!({"session_id": session_ext})),
        ))
        .await
        .unwrap();
    assert_eq!(missing_source.status(), StatusCode::OK);
    assert_eq!(json_body(missing_source).await, json!({}));
    let unknown_hook_session = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/hooks/session-start",
            Some(BEARER),
            Some(json!({"source": "compact", "session_id": "no-such-session"})),
        ))
        .await
        .unwrap();
    assert_eq!(unknown_hook_session.status(), StatusCode::NOT_FOUND);
    let hook_no_auth = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            "/hooks/session-start",
            None,
            Some(json!({"source": "compact", "session_id": session_ext})),
        ))
        .await
        .unwrap();
    assert_eq!(hook_no_auth.status(), StatusCode::UNAUTHORIZED);

    // Binding token of the same session is accepted on session routes.
    let own_binding = registry
        .create_binding(CreateBinding::new(&session.session_id, "http"))
        .await
        .unwrap();
    let own_hint = app
        .clone()
        .oneshot(bearer_request(
            "POST",
            &format!("/sessions/{}/post-compact-context", session.session_id),
            Some(&own_binding.token),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(own_hint.status(), StatusCode::OK);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tool_dump_100kb_is_truncated_in_normalized_body_deduped_and_searchable() {
    let dir = temp_dir("noise");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session_ext = "claude-noise-1";
    let source = claude_main_path(&claude_root, "proj-noise", session_ext);
    append_line(
        &source,
        &claude_user("u1", session_ext, "2026-12-17T12:00:00Z", "user request"),
    );
    append_line(
        &source,
        &claude_assistant(
            "a1",
            session_ext,
            "2026-12-17T12:01:00Z",
            json!([{"type": "text", "text": "Decision: store full dump only in events"}]),
        ),
    );
    let dump = format!(
        "UNIQUE_VISIBLE_MARKER\n{}\nUNIQUE_DROPPED_NOISE_MARKER",
        "noise-line-for-tool-dump\n".repeat(5000)
    );
    assert!(dump.len() > 100 * 1024);
    append_line(
        &source,
        &claude_tool_result("t1", session_ext, "2026-12-17T12:02:00Z", &dump),
    );
    // Second identical dump should be deduplicated with duplicate_of metadata.
    append_line(
        &source,
        &claude_tool_result("t2", session_ext, "2026-12-17T12:03:00Z", &dump),
    );

    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config);
    let report = tailer.scan_once().await.unwrap();
    assert_eq!(report.errors, 0);
    assert_eq!(report.messages_processed, 4);

    let first_id = se_memory_core::deterministic_event_id(session_ext, "t1");
    let second_id = se_memory_core::deterministic_event_id(session_ext, "t2");
    let decision_id = se_memory_core::deterministic_event_id(session_ext, "a1");
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let event_json: String = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
        .bind(&first_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert!(event_json.len() >= dump.len());
    assert!(event_json.contains("UNIQUE_DROPPED_NOISE_MARKER"));
    let (text_body, normalized_body, token_count, salience): (
        Option<String>,
        Option<String>,
        i64,
        Option<f64>,
    ) = sqlx::query_as(
        "SELECT text_body, normalized_body, token_count, salience FROM messages WHERE event_id = ?",
    )
    .bind(&first_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    let text_body = text_body.unwrap();
    let normalized_body = normalized_body.unwrap();
    assert!(text_body.len() > 100 * 1024);
    assert!(
        normalized_body.len() < 2000,
        "normalized len {}",
        normalized_body.len()
    );
    assert!(normalized_body.contains("UNIQUE_VISIBLE_MARKER"));
    assert!(normalized_body.contains("truncated dump"));
    assert!(!normalized_body.contains("UNIQUE_DROPPED_NOISE_MARKER"));
    assert!(token_count > 0);
    assert!(salience.unwrap() > 0.0);
    let first_meta = metadata_for_event(&pool, &first_id).await;
    assert_eq!(first_meta["role"], "tool");
    assert_eq!(first_meta["noise_class"], "file_dump");
    assert_eq!(first_meta["token_estimated"], true);
    assert_eq!(first_meta["token_estimator"], "heuristic_v1");
    assert!(first_meta.get("duplicate_of").is_none());

    let second_meta = metadata_for_event(&pool, &second_id).await;
    assert_eq!(second_meta["duplicate_of"], first_id);
    let second_normalized: String =
        sqlx::query_scalar("SELECT normalized_body FROM messages WHERE event_id = ?")
            .bind(&second_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(second_normalized.contains(&first_id));
    assert!(!second_normalized.contains("UNIQUE_VISIBLE_MARKER"));
    let decision_meta = metadata_for_event(&pool, &decision_id).await;
    assert_eq!(decision_meta["kind"], "decision");
    let decision_salience: f64 =
        sqlx::query_scalar("SELECT salience FROM messages WHERE event_id = ?")
            .bind(&decision_id)
            .fetch_one(sqlite)
            .await
            .unwrap();

    // Search through SearchProvider (FTS on normalized_body, LIKE fallback too).
    let hits = pool
        .search(
            "UNIQUE_VISIBLE_MARKER",
            &MessageFilters {
                chat_id: None,
                project_id: None,
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1, "only the first dump should match");
    assert_eq!(hits[0].event_id, first_id);
    assert!(hits[0].snippet.contains("UNIQUE_VISIBLE_MARKER"));
    let dropped = pool
        .search("UNIQUE_DROPPED_NOISE_MARKER", &MessageFilters::default())
        .await
        .unwrap();
    assert!(dropped.is_empty(), "truncated noise must not be searchable");

    #[cfg(feature = "mcp")]
    {
        use se_memory_core::mcp::tools::{self, SearchMessagesParams};
        let mcp_hits = tools::search_messages(
            &pool,
            SearchMessagesParams {
                query: "UNIQUE_VISIBLE_MARKER".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(mcp_hits["hits"].as_array().unwrap().len(), 1);
        let mcp_dropped = tools::search_messages(
            &pool,
            SearchMessagesParams {
                query: "UNIQUE_DROPPED_NOISE_MARKER".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(mcp_dropped["hits"].as_array().unwrap().is_empty());
    }
    assert!(decision_salience > salience.unwrap());
    // snippet helper remains bounded on normalized body.
    assert!(snippet(&normalized_body, "UNIQUE_VISIBLE_MARKER").len() < 1000);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ingest_single_write_path_does_not_fill_derived_fields_in_tx() {
    let dir = temp_dir("ingest-only");
    let pool = fresh_pool(&dir).await;
    let registry = SessionRegistry::new(&pool);
    let session = registry
        .register(RegisterSession::new(
            HARNESS_CLAUDE_CODE,
            "ingest-only-session",
        ))
        .await
        .unwrap();
    let mut parser = TranscriptParser::new(HARNESS_CLAUDE_CODE, None);
    let line = serde_json::to_string(&claude_tool_result(
        "t1",
        "ingest-only-session",
        "2026-12-17T12:00:00Z",
        &"x".repeat(2000),
    ))
    .unwrap();
    let items = parser.parse_line(&line).unwrap();
    let ParsedItem::Message(message) = &items[0] else {
        panic!("expected message");
    };
    let event = message.to_normalized_event("ingest-only-session");
    let report = Ingestor::new(&pool)
        .ingest("sessions:claude_code", "tailer", &[event])
        .await
        .unwrap();
    assert_eq!(report.inserted_events, 1);
    assert_eq!(report.projected_messages, 1);
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let (normalized, token_count, salience, metadata): (
        Option<String>,
        i64,
        Option<f64>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT normalized_body, token_count, salience, metadata FROM messages WHERE event_id = ?",
    )
    .bind(&message.event_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert!(
        normalized.is_none(),
        "normalization is post-ingest derivation"
    );
    assert_eq!(token_count, 0);
    assert!(salience.is_none());
    let meta: Value = serde_json::from_str(&metadata.unwrap()).unwrap();
    assert_eq!(meta["role"], "tool");
    assert_eq!(meta["kind"], "tool_result");
    // Events store the original full text; chat is session-type.
    let event_json: String = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
        .bind(&message.event_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert!(event_json.len() > 2000);
    let chat_type: String = sqlx::query_scalar("SELECT chat_type FROM chats WHERE chat_id = ?")
        .bind(&session.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(chat_type, "session");
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn polling_watcher_ingests_appended_lines_and_stops_gracefully() {
    let dir = temp_dir("watch");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let source = claude_main_path(&claude_root, "proj-watch", "watch-sess");
    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tailer.spawn(shutdown_rx);

    append_line(
        &source,
        &claude_user("u1", "watch-sess", "2026-12-17T13:00:00Z", "watched line"),
    );
    let mut found = 0i64;
    for _ in 0..100 {
        found = pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap();
        if found == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(found, 1);
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("watcher stops on shutdown")
        .unwrap();
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn checkpoint_registers_new_session_from_disk_with_tailer_disabled_and_is_race_safe() {
    let dir = temp_dir("new-session");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session_ext = "brand-new-session";
    let source = claude_main_path(&claude_root, "proj-new", session_ext);
    // Equal timestamps: checkpoint coverage uses deterministic (ts, event_id)
    // ordering; both records are ingested from disk on the first sync.
    append_line(
        &source,
        &claude_user(
            "n1",
            session_ext,
            "2026-12-17T14:00:00Z",
            "first tied message",
        ),
    );
    append_line(
        &source,
        &claude_user(
            "n2",
            session_ext,
            "2026-12-17T14:00:00Z",
            "second tied message",
        ),
    );
    // Session does not exist in the DB and the polling watcher is disabled.
    let mut config = tailer_config(&claude_root, &codex_root);
    config.enabled = false;
    let app = session_protocol::router(Arc::new(pool.clone()), BEARER, config);

    let request = || {
        bearer_request(
            "POST",
            &format!("/sessions/{session_ext}/checkpoint"),
            Some(BEARER),
            None,
        )
    };
    let (first, second) = tokio::join!(
        app.clone().oneshot(request()),
        app.clone().oneshot(request())
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    let first_json = json_body(first).await;
    let second_json = json_body(second).await;
    assert_eq!(
        first_json["checkpoint_id"], second_json["checkpoint_id"],
        "concurrent checkpoint must deduplicate to the same checkpoint row"
    );
    let dedup_count = [
        first_json["deduplicated"].as_bool().unwrap(),
        second_json["deduplicated"].as_bool().unwrap(),
    ]
    .into_iter()
    .filter(|value| *value)
    .count();
    assert_eq!(dedup_count, 1);

    let e1 = se_memory_core::deterministic_event_id(session_ext, "n1");
    let e2 = se_memory_core::deterministic_event_id(session_ext, "n2");
    let expected_covered = std::cmp::max(e1.clone(), e2.clone());
    assert_eq!(first_json["covered_to_event_id"], expected_covered);
    assert_eq!(first_json["state_json"]["task"], Value::Null);
    assert_eq!(first_json["state_json"]["sources"]["task"], "unset");

    let registry = SessionRegistry::new(&pool);
    let session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, session_ext)
        .await
        .unwrap()
        .expect("session registered during checkpoint sync");
    assert_eq!(count_messages(&pool, &session.chat_id).await, 2);
    let checkpoints: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM session_checkpoints WHERE session_id = '{}'",
            session.session_id
        ))
        .await
        .unwrap();
    assert_eq!(checkpoints, 1);
    let cursor = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor.byte_offset,
        std::fs::metadata(&source).unwrap().len() as i64
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn oversized_line_is_bounded_skipped_counted_and_does_not_block_later_lines() {
    let dir = temp_dir("oversized");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session_ext = "oversized-session";
    let source = claude_main_path(&claude_root, "proj-big", session_ext);
    let mut config = tailer_config(&claude_root, &codex_root);
    config.max_line_bytes = 256;
    let tailer = Tailer::new(pool.clone(), config);

    // Huge incomplete line without newline: must not be read into memory as a
    // whole; bounded reader skips/advances cursor and counts an error.
    let huge_partial = "x".repeat(1_000_000);
    append_raw(&source, &huge_partial);
    let report = tokio::time::timeout(Duration::from_secs(5), tailer.scan_once())
        .await
        .expect("bounded scan must not hang")
        .unwrap();
    assert!(
        report.errors >= 1,
        "oversized partial error not counted: {report:?}"
    );
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        0
    );
    let cursor = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cursor.byte_offset, huge_partial.len() as i64);

    // Append newline + valid line, then a complete oversized line with newline,
    // then another valid line: errors counted, valid lines still ingested.
    append_raw(&source, "\n");
    append_line(
        &source,
        &claude_user("u1", session_ext, "2026-12-17T15:00:00Z", "valid one"),
    );
    let huge_complete = format!("{}\n", "y".repeat(4096));
    append_raw(&source, &huge_complete);
    append_line(
        &source,
        &claude_user("u2", session_ext, "2026-12-17T15:01:00Z", "valid two"),
    );
    let report2 = tokio::time::timeout(Duration::from_secs(5), tailer.scan_once())
        .await
        .expect("bounded scan must not hang")
        .unwrap();
    assert!(
        report2.errors >= 1,
        "oversized complete line error not counted: {report2:?}"
    );
    assert_eq!(report2.messages_processed, 2);
    let registry = SessionRegistry::new(&pool);
    let session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, session_ext)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count_messages(&pool, &session.chat_id).await, 2);
    let cursor = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor.byte_offset,
        std::fs::metadata(&source).unwrap().len() as i64
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn derivation_error_is_non_fatal_ingest_completes_and_cursor_advances() {
    let dir = temp_dir("derive-fail");
    let claude_root = dir.join("claude");
    let codex_root = dir.join("codex");
    let pool = fresh_pool(&dir).await;
    let session_ext = "derive-fail-session";
    let source = claude_main_path(&claude_root, "proj-fail", session_ext);
    append_line(
        &source,
        &claude_user("u1", session_ext, "2026-12-17T16:00:00Z", "first message"),
    );
    append_line(
        &source,
        &claude_user("u2", session_ext, "2026-12-17T16:01:00Z", "second message"),
    );
    let failing_id = se_memory_core::deterministic_event_id(session_ext, "u1");
    let ok_id = se_memory_core::deterministic_event_id(session_ext, "u2");
    // Inject a derivation-only failure: ingest INSERT succeeds, the post-commit
    // UPDATE on messages for u1 raises an error.
    pool.execute(&format!(
        "CREATE TRIGGER fail_derive BEFORE UPDATE ON messages WHEN NEW.event_id = '{failing_id}' \
         BEGIN SELECT RAISE(ABORT, 'derive boom'); END;"
    ))
    .await
    .unwrap();

    let config = tailer_config(&claude_root, &codex_root);
    let tailer = Tailer::new(pool.clone(), config);
    let report = tailer.scan_once().await.unwrap();
    assert!(
        report.errors >= 1,
        "derivation error not reported: {report:?}"
    );
    assert_eq!(report.messages_processed, 2);
    let registry = SessionRegistry::new(&pool);
    let session = registry
        .find_session_by_external(HARNESS_CLAUDE_CODE, session_ext)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count_messages(&pool, &session.chat_id).await, 2);
    let cursor = get_file_cursor(&pool, "sessions:claude_code", &source.to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor.byte_offset,
        std::fs::metadata(&source).unwrap().len() as i64
    );
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let failed_normalized: Option<String> =
        sqlx::query_scalar("SELECT normalized_body FROM messages WHERE event_id = ?")
            .bind(&failing_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(failed_normalized.is_none());
    let ok_normalized: Option<String> =
        sqlx::query_scalar("SELECT normalized_body FROM messages WHERE event_id = ?")
            .bind(&ok_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert!(ok_normalized.is_some());

    // Cursor moved past the file, so the next poll does not replay/retry it.
    let second = tailer.scan_once().await.unwrap();
    assert_eq!(second.messages_processed, 0);
    assert_eq!(second.errors, 0);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn parser_mixed_assistant_content_and_subagent_parent_directory() {
    let mut parser = TranscriptParser::new(HARNESS_CLAUDE_CODE, None);
    let line = serde_json::to_string(&claude_assistant(
        "m1",
        "sess-mixed",
        "2026-12-17T17:00:00Z",
        json!([
            {"type": "text", "text": "We will inspect the file"},
            {"type": "tool_use", "name": "Read", "input": {"file_path": "/work/repo/mixed.rs"}}
        ]),
    ))
    .unwrap();
    let items = parser.parse_line(&line).unwrap();
    let ParsedItem::Message(message) = &items[0] else {
        panic!("expected message");
    };
    assert!(message.text.contains("We will inspect the file"));
    assert!(message.text.contains("tool_use Read"));
    assert!(
        message
            .files
            .iter()
            .any(|path| path == "/work/repo/mixed.rs")
    );

    let mut sub_parser = TranscriptParser::new(
        HARNESS_CLAUDE_CODE,
        Some(Path::new("/root/proj/parent-sess/subagents/agent-a1.jsonl")),
    );
    let sub_line = json!({
        "type": "user",
        "uuid": "su1",
        "sessionId": "different-json-session-id",
        "agentId": "a1",
        "timestamp": "2026-12-17T17:01:00Z",
        "message": {"role": "user", "content": "subagent task"}
    })
    .to_string();
    let sub_items = sub_parser.parse_line(&sub_line).unwrap();
    let ParsedItem::Message(sub_message) = &sub_items[0] else {
        panic!("expected subagent message");
    };
    assert_eq!(
        sub_message.parent_session_id.as_deref(),
        Some("parent-sess")
    );
    assert_eq!(sub_message.session_id, "parent-sess:agent-a1");
    assert_eq!(sub_message.agent_kind.as_deref(), Some("subagent"));
    assert!(sub_message.is_sidechain);
}
