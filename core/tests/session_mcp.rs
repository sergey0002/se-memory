#![cfg(feature = "mcp")]
//! Task 20 acceptance tests: session MCP tools, deterministic brief, notes,
//! checkpoints, status/gaps, budgeted recall/timeline/expand, scope isolation,
//! ranking/diversity, summary_nodes and measurable §9 criteria.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::{Json as AxumJson, Router as AxumRouter};
use se_memory_core::config::{AppConfig, NormalizationConfig, SessionToolsConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::mcp::http::router;
use se_memory_core::new_ulid;
use se_memory_core::repo::{Event, Message, Repository};
use se_memory_core::session_mcp::{
    self, ExpandRequest, MIN_BUDGET_TOKENS, NoteInput, RecallRequest, TimelineRequest,
};
use se_memory_core::session_protocol;
use se_memory_core::sessions::{CreateBinding, RegisterSession, SessionRegistry, SessionScope};
use se_memory_core::tokens::{HeuristicTokenEstimator, TokenEstimator};
use se_memory_core::tool_noise::normalize_message;
use serde_json::{Value, json};
use tower::ServiceExt;

const NOW: &str = "2026-12-18T00:00:00Z";
const BEARER: &str = "global-session-mcp-bearer";

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-session-mcp-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create session mcp test dir");
    dir
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("init sqlite test db")
}

async fn insert_project(pool: &DbPool, project_id: &str, name: &str) {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite")
    };
    sqlx::query(
        "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) VALUES (?, ?, ?, 'active', NULL, ?, ?)",
    )
    .bind(project_id)
    .bind(name)
    .bind(format!("Goal of {name}"))
    .bind(NOW)
    .bind(NOW)
    .execute(sqlite)
    .await
    .expect("insert project");
}

async fn register_session(
    pool: &DbPool,
    external: &str,
    project_id: Option<&str>,
    parent: Option<&str>,
    agent_kind: Option<&str>,
) -> (se_memory_core::sessions::AgentSession, String) {
    let registry = SessionRegistry::new(pool);
    let mut input = RegisterSession::new("claude_code", external);
    input.project_id = project_id.map(str::to_string);
    input.parent_session_id = parent.map(str::to_string);
    input.agent_kind = agent_kind.map(str::to_string);
    input.compact_threshold_tokens = Some(128_000);
    let session = registry.register(input).await.expect("register session");
    let binding = registry
        .create_binding(CreateBinding::new(&session.session_id, "http"))
        .await
        .expect("create binding");
    (session, binding.token)
}

async fn scope_for_token(pool: &DbPool, token: &str) -> SessionScope {
    SessionRegistry::new(pool)
        .authenticate_token(token)
        .await
        .expect("authenticate token")
}

struct MsgSpec<'a> {
    event_id: &'a str,
    chat_id: &'a str,
    ts: i64,
    role: &'a str,
    kind: &'a str,
    text: &'a str,
    normalized: Option<&'a str>,
    salience: Option<f64>,
    token_count: Option<i64>,
    duplicate_of: Option<&'a str>,
}

impl<'a> MsgSpec<'a> {
    fn new(
        event_id: &'a str,
        chat_id: &'a str,
        ts: i64,
        role: &'a str,
        kind: &'a str,
        text: &'a str,
    ) -> Self {
        Self {
            event_id,
            chat_id,
            ts,
            role,
            kind,
            text,
            normalized: None,
            salience: None,
            token_count: None,
            duplicate_of: None,
        }
    }
}

fn default_salience(role: &str, kind: &str, duplicate: bool) -> f64 {
    se_memory_core::tokens::salience_for(role, kind, duplicate)
}

async fn insert_msg(pool: &DbPool, spec: MsgSpec<'_>) {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite")
    };
    let mut metadata = json!({
        "role": spec.role,
        "kind": spec.kind,
        "noise_class": if spec.kind == "tool_result" { "tool_result" } else { "message" },
    });
    if let Some(first) = spec.duplicate_of {
        metadata["duplicate_of"] = json!(first);
        metadata["noise_class"] = json!("duplicate");
    }
    let salience = spec
        .salience
        .unwrap_or_else(|| default_salience(spec.role, spec.kind, spec.duplicate_of.is_some()));
    let estimator = HeuristicTokenEstimator::new();
    let token_count = spec
        .token_count
        .unwrap_or_else(|| estimator.estimate(spec.normalized.unwrap_or(spec.text)) as i64);
    sqlx::query(
        "INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES (?, ?, NULL, 'm.room.message', ?, ?, 'live', '{}')",
    )
    .bind(spec.event_id)
    .bind(spec.chat_id)
    .bind(spec.ts)
    .bind(NOW)
    .execute(sqlite)
    .await
    .expect("insert event");
    sqlx::query(
        "INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, is_edited, is_deleted, provenance, project_id, metadata, normalized_body, salience, token_count) VALUES (?, ?, NULL, ?, 'text', ?, FALSE, FALSE, 'tailer', NULL, ?, ?, ?, ?)",
    )
    .bind(spec.event_id)
    .bind(spec.chat_id)
    .bind(spec.ts)
    .bind(spec.text)
    .bind(metadata.to_string())
    .bind(spec.normalized)
    .bind(salience)
    .bind(token_count)
    .execute(sqlite)
    .await
    .expect("insert message");
    // Keep chats activity coherent for project/list tools.
    sqlx::query("UPDATE chats SET last_activity_ts = MAX(COALESCE(last_activity_ts, 0), ?) WHERE chat_id = ?")
        .bind(spec.ts)
        .bind(spec.chat_id)
        .execute(sqlite)
        .await
        .ok();
}

fn cfg() -> SessionToolsConfig {
    SessionToolsConfig::default()
}

async fn parse_rpc_json(response: axum::response::Response) -> Value {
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

async fn call_tool_value(pool: &DbPool, token: &str, tool: &str, arguments: Value) -> Value {
    let app = router(Arc::new(pool.clone()), BEARER);
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "session-mcp-test", "version": "0.1.0"}
        }
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("http://127.0.0.1/mcp/s/{token}"))
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .body(Body::from(init.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mcp_session = response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let initialized = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    let ack = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("http://127.0.0.1/mcp/s/{token}"))
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", mcp_session.as_deref().unwrap_or(""))
                .body(Body::from(initialized.to_string()))
                .unwrap(),
        )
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
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("http://127.0.0.1/mcp/s/{token}"))
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", mcp_session.as_deref().unwrap_or(""))
                .body(Body::from(call.to_string()))
                .unwrap(),
        )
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

async fn call_global_tool(pool: &DbPool, tool: &str, arguments: Value) -> Value {
    let app = router(Arc::new(pool.clone()), BEARER);
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "session-mcp-global-test", "version": "0.1.0"}
        }
    });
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
    let response = app.clone().oneshot(request(init, None)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let sid = response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let initialized = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    let ack = app
        .clone()
        .oneshot(request(initialized, sid.as_deref()))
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
    if body.get("error").is_some() {
        return json!({"__rpc_error": body["error"]});
    }
    let text = body["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("tool {tool} returned non-text: {body}"));
    if body["result"]["isError"] == true {
        return json!({"__error": text});
    }
    serde_json::from_str(text).unwrap_or_else(|_| json!({"__raw": text}))
}

async fn insert_compaction(
    pool: &DbPool,
    session_id: &str,
    compaction_id: &str,
    from_event: Option<&str>,
    to_event: Option<&str>,
    summary: &str,
    created_at: &str,
) {
    let DbPool::Sqlite(sqlite) = pool else {
        panic!("expected sqlite")
    };
    let tokens = HeuristicTokenEstimator::new().estimate(summary) as i64;
    sqlx::query(
        "INSERT INTO compaction_events (compaction_id, session_id, trigger_kind, from_event_id, to_event_id, summary_text, summary_tokens, pre_tokens, post_tokens, model, prompt_hash, created_at) VALUES (?, ?, 'auto', ?, ?, ?, ?, 1000, 100, NULL, NULL, ?)",
    )
    .bind(compaction_id)
    .bind(session_id)
    .bind(from_event)
    .bind(to_event)
    .bind(summary)
    .bind(tokens)
    .bind(created_at)
    .execute(sqlite)
    .await
    .expect("insert compaction");
}

#[tokio::test]
async fn compaction_brief_and_recall_recover_pre_compact_decision() {
    let dir = temp_dir("compaction");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-1", "Project One").await;
    let (session, token) =
        register_session(&pool, "sess-compact", Some("proj-1"), None, None).await;
    let scope = scope_for_token(&pool, &token).await;

    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-task",
            &session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "Implement session memory recall after compaction",
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-decision",
            &session.chat_id,
            1_700_000_001_000,
            "assistant",
            "decision",
            "Decision: keep polling watcher instead of notify crate; full text stays in events",
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-tool",
            &session.chat_id,
            1_700_000_002_000,
            "tool",
            "tool_result",
            "tool dump noise ".repeat(200).as_str(),
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-late",
            &session.chat_id,
            1_700_000_003_000,
            "user",
            "message",
            "Please continue implementing the recall budget packer",
        ),
    )
    .await;

    // Pinned decision note with evidence.
    let note = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "Keep polling watcher (no notify dependency)".into(),
            kind: "decision".into(),
            evidence_event_ids: Some(vec!["ev-decision".into()]),
            supersedes: None,
            pinned: None,
            created_by: None,
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(note["pinned"], true);
    assert_eq!(note["created_by"], "agent");
    assert_eq!(note["brief_version"], 1);

    // PreCompact checkpoint, then simulated compaction marker and rebuild.
    let session_row = se_memory_core::sessions::SessionRegistry::new(&pool)
        .get_session(&session.session_id)
        .await
        .unwrap()
        .unwrap();
    let checkpoint =
        se_memory_core::session_protocol::create_pre_compact_checkpoint(&pool, &session_row)
            .await
            .unwrap();
    assert_eq!(checkpoint.covered_to_event_id.as_deref(), Some("ev-late"));
    let state_updated_at: String = {
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        sqlx::query_scalar("SELECT updated_at FROM session_state WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap()
    };
    let compaction_at = (chrono::DateTime::parse_from_rfc3339(&state_updated_at)
        .expect("state updated_at rfc3339")
        .with_timezone(&chrono::Utc)
        + chrono::Duration::nanoseconds(1))
    .to_rfc3339();
    insert_compaction(
        &pool,
        &session.session_id,
        &new_ulid(),
        Some("ev-late"),
        Some("ev-late"),
        "Compacted summary: implement budgeted session recall with polling tailer",
        &compaction_at,
    )
    .await;

    // Stale brief is visible before rebuild.
    let stale_brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
        .await
        .unwrap();
    assert_eq!(stale_brief["stale"], true);
    assert_eq!(stale_brief["version"], 1);
    assert!(
        stale_brief["brief_md"]
            .as_str()
            .unwrap()
            .contains("polling watcher")
    );

    // Post-compaction deterministic rebuild increments version and clears stale.
    se_memory_core::session_protocol::rebuild_session_state(&pool, &session.session_id, None)
        .await
        .unwrap();
    let brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
        .await
        .unwrap();
    assert_eq!(brief["stale"], false);
    assert!(brief["version"].as_i64().unwrap() >= 2);
    let brief_text = brief["brief_md"].as_str().unwrap();
    assert!(brief_text.contains("Текущая задача"));
    assert!(brief_text.contains("Принятые решения"));
    assert!(brief_text.contains("Ограничения"));
    assert!(brief_text.contains("Открытые вопросы"));
    assert!(brief_text.contains("Файлы/модули в работе"));
    assert!(brief_text.contains("Последние важные события"));
    assert!(brief_text.contains("Keep polling watcher"));
    assert!(brief_text.contains("note:"));
    assert!(brief_text.contains("Compacted summary"));
    assert!(brief_text.contains("ev-decision"));
    assert!(brief["used_tokens"].as_u64().unwrap() <= 1500);

    // Recall current task finds the pre-compaction decision via MCP tool.
    let recall = call_tool_value(
        &pool,
        &token,
        "session_recall",
        json!({"query": "polling watcher decision", "budget_tokens": 1000}),
    )
    .await;
    assert!(recall.get("__error").is_none(), "recall error: {recall}");
    assert_eq!(recall["scope"], "session");
    assert!(recall["used_tokens"].as_u64().unwrap() <= 1000);
    let items = recall["items"].as_array().unwrap();
    assert!(
        items.iter().any(|item| item["event_id"] == "ev-decision"),
        "decision from pre-compact archive missing: {recall}"
    );
    for item in items {
        assert!(
            item["expand"]
                .as_str()
                .unwrap()
                .contains("session_expand(event_id=")
        );
        assert!(item["snippet"].as_str().unwrap().len() < 800);
    }

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn budget_packing_huge_dumps_timeline_and_diversity() {
    let dir = temp_dir("budget");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-budget", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;

    let norm_cfg = NormalizationConfig::default();
    let big_dump = format!("DUMP_HEAD_MARKER {}", "BEGIN_DATA ".repeat(100_000));
    assert!(big_dump.len() > 1_000_000);
    let normalized = normalize_message("tool", "tool_result", &big_dump, &norm_cfg, None);
    assert!(normalized.text.chars().count() <= norm_cfg.dump_budget_chars + 200);
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-1mb",
            chat_id: &session.chat_id,
            ts: 1_700_000_010_000,
            role: "tool",
            kind: "tool_result",
            text: &big_dump,
            normalized: Some(&normalized.text),
            salience: Some(0.2),
            token_count: Some(5000),
            duplicate_of: None,
        },
    )
    .await;
    let hundred_k = format!("HUNDRED_K_MARKER {}", "x".repeat(100_000));
    let norm2 = normalize_message("tool", "tool_result", &hundred_k, &norm_cfg, None);
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-100k",
            chat_id: &session.chat_id,
            ts: 1_700_000_011_000,
            role: "tool",
            kind: "tool_result",
            text: &hundred_k,
            normalized: Some(&norm2.text),
            salience: Some(0.2),
            token_count: Some(500),
            duplicate_of: None,
        },
    )
    .await;
    // Several repeated dumps matching the query should collapse to one item.
    for index in 0..5 {
        let event_id = format!("ev-dup-{index}");
        insert_msg(
            &pool,
            MsgSpec {
                event_id: &event_id,
                chat_id: &session.chat_id,
                ts: 1_700_000_012_000 + index,
                role: "tool",
                kind: "tool_result",
                text: "REPEATED_DUMP_MARKER identical dump content",
                normalized: Some("REPEATED_DUMP_MARKER identical dump content"),
                salience: Some(0.2),
                token_count: Some(10),
                duplicate_of: if index == 0 { None } else { Some("ev-dup-0") },
            },
        )
        .await;
    }
    for index in 0..20 {
        let event_id = format!("ev-filler-{index}");
        let text = format!("filler message number {index} about session timeline and recall");
        insert_msg(
            &pool,
            MsgSpec::new(
                &event_id,
                &session.chat_id,
                1_700_000_020_000 + index * 1000,
                "user",
                "message",
                &text,
            ),
        )
        .await;
    }

    // Recall with a small budget respects budget and never returns full dumps.
    let recall = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "DUMP_HEAD_MARKER".into(),
            budget_tokens: Some(180),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(
        recall["used_tokens"].as_u64().unwrap() <= 180,
        "recall={recall}"
    );
    let serialized = serde_json::to_string(&recall).unwrap();
    assert!(
        serialized.len() < 2000,
        "response too big: {}",
        serialized.len()
    );
    assert!(!serialized.contains(&"BEGIN_DATA ".repeat(100)));
    let items = recall["items"].as_array().unwrap();
    assert!(!items.is_empty());
    for item in items {
        assert!(item["snippet"].as_str().unwrap().chars().count() <= 620);
        assert!(item["expand"].as_str().unwrap().contains("session_expand"));
    }
    let estimator = HeuristicTokenEstimator::new();
    assert!(estimator.estimate(&serialized) <= 180);

    // Repeated identical dumps collapse to one item with a marker.
    let dup = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "REPEATED_DUMP_MARKER".into(),
            budget_tokens: Some(1000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let dup_items = dup["items"].as_array().unwrap();
    assert_eq!(dup_items.len(), 1, "duplicates not collapsed: {dup}");
    assert!(
        dup_items[0]["snippet"]
            .as_str()
            .unwrap()
            .contains("similar duplicate(s) collapsed")
    );

    // Timeline respects budget, returns snippets + expand and a resumable cursor.
    let timeline_params = TimelineRequest {
        cursor: None,
        limit: Some(50),
        budget_tokens: Some(220),
        from_ts: None,
        to_ts: None,
    };
    let timeline = session_mcp::session_timeline(&pool, &scope, timeline_params, &cfg())
        .await
        .unwrap();
    assert!(
        timeline["used_tokens"].as_u64().unwrap() <= 220,
        "timeline={timeline}"
    );
    assert_eq!(timeline["truncated"], true);
    assert!(timeline["next_cursor"].is_string());
    let first_ids: Vec<String> = timeline["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap().to_string())
        .collect();
    assert!(!first_ids.is_empty());
    let mut seen = first_ids.clone();
    let mut cursor = timeline["next_cursor"].as_str().unwrap().to_string();
    for _ in 0..30 {
        let page = session_mcp::session_timeline(
            &pool,
            &scope,
            TimelineRequest {
                cursor: Some(cursor),
                limit: Some(50),
                budget_tokens: Some(220),
                from_ts: None,
                to_ts: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
        assert!(page["used_tokens"].as_u64().unwrap() <= 220);
        for item in page["items"].as_array().unwrap() {
            seen.push(item["event_id"].as_str().unwrap().to_string());
        }
        if let Some(next) = page["next_cursor"].as_str() {
            cursor = next.to_string();
        } else {
            assert_eq!(page["truncated"], false);
            break;
        }
    }
    seen.sort();
    seen.dedup();
    assert_eq!(
        seen.len(),
        27,
        "timeline paging lost/duplicated rows: {seen:?}"
    );
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn scope_isolation_tokens_auto_global_project_and_briefs() {
    let dir = temp_dir("scope");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-shared", "Shared Project").await;
    insert_project(&pool, "proj-other", "Other Project").await;
    let (session_a, token_a) =
        register_session(&pool, "sess-a", Some("proj-shared"), None, None).await;
    let (session_b, token_b) =
        register_session(&pool, "sess-b", Some("proj-shared"), None, None).await;
    let (child_c, token_c) = register_session(
        &pool,
        "sess-child",
        Some("proj-shared"),
        Some(&session_a.session_id),
        Some("subagent"),
    )
    .await;
    let (child_sibling, token_sibling) = register_session(
        &pool,
        "sess-child-sibling",
        Some("proj-shared"),
        Some(&session_a.session_id),
        Some("subagent"),
    )
    .await;
    let (_session_other, _token_other) =
        register_session(&pool, "sess-other", Some("proj-other"), None, None).await;

    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-a-1",
            &session_a.chat_id,
            1_700_000_000_000,
            "assistant",
            "decision",
            "SECRET_ALPHA_ONLY budget policy decision zebra",
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-b-1",
            &session_b.chat_id,
            1_700_000_001_000,
            "assistant",
            "decision",
            "SECRET_BETA_ONLY budget policy decision zebra",
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-c-1",
            &child_c.chat_id,
            1_700_000_002_000,
            "user",
            "message",
            "SECRET_CHILD_ONLY child task zebra",
        ),
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-sib-1",
            &child_sibling.chat_id,
            1_700_000_002_500,
            "user",
            "message",
            "SECRET_SIBLING_ONLY sibling task zebra",
        ),
    )
    .await;

    let scope_a = scope_for_token(&pool, &token_a).await;
    let scope_b = scope_for_token(&pool, &token_b).await;
    let _scope_c = scope_for_token(&pool, &token_c).await;

    // Default session scope only sees own chat; foreign session_id hint ignored.
    let recall_a = call_tool_value(
        &pool,
        &token_a,
        "session_recall",
        json!({"query": "zebra budget policy", "session_id": session_b.session_id}),
    )
    .await;
    assert_eq!(recall_a["scope"], "session");
    let serialized_a = recall_a.to_string();
    assert!(serialized_a.contains("SECRET_ALPHA_ONLY"));
    assert!(!serialized_a.contains("SECRET_BETA_ONLY"));
    assert!(!serialized_a.contains("SECRET_CHILD_ONLY"));

    let recall_b = session_mcp::session_recall(
        &pool,
        &scope_b,
        RecallRequest {
            query: "zebra".into(),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let serialized_b = recall_b.to_string();
    assert!(serialized_b.contains("SECRET_BETA_ONLY"));
    assert!(!serialized_b.contains("SECRET_ALPHA_ONLY"));

    // session_brief is also isolated.
    let brief_a = session_mcp::session_brief(&pool, &scope_a, None, &cfg())
        .await
        .unwrap();
    assert!(!brief_a.to_string().contains("SECRET_BETA_ONLY"));
    let brief_b = session_mcp::session_brief(&pool, &scope_b, None, &cfg())
        .await
        .unwrap();
    assert!(!brief_b.to_string().contains("SECRET_ALPHA_ONLY"));

    // timeline is own session only.
    let timeline_b =
        session_mcp::session_timeline(&pool, &scope_b, TimelineRequest::default(), &cfg())
            .await
            .unwrap();
    assert!(timeline_b.to_string().contains("SECRET_BETA_ONLY"));
    assert!(!timeline_b.to_string().contains("SECRET_ALPHA_ONLY"));

    // expand cannot touch a foreign session event.
    let foreign_expand = session_mcp::session_expand(
        &pool,
        &scope_a,
        ExpandRequest {
            event_id: "ev-b-1".into(),
            before: Some(1),
            after: Some(1),
            budget_tokens: None,
        },
        &cfg(),
    )
    .await;
    assert!(foreign_expand.is_err());
    let foreign_tool = call_tool_value(
        &pool,
        &token_a,
        "session_expand",
        json!({"event_id": "ev-b-1"}),
    )
    .await;
    assert!(
        foreign_tool.get("__error").is_some(),
        "foreign expand leaked: {foreign_tool}"
    );

    // Subtree: subagent sees its own session + parent context; main sees child in subtree.
    let subtree_child = call_tool_value(
        &pool,
        &token_c,
        "session_recall",
        json!({"query": "zebra", "scope": "subtree"}),
    )
    .await;
    assert_eq!(subtree_child["scope"], "subtree");
    assert!(subtree_child.to_string().contains("SECRET_ALPHA_ONLY"));
    assert!(subtree_child.to_string().contains("SECRET_CHILD_ONLY"));
    assert!(!subtree_child.to_string().contains("SECRET_BETA_ONLY"));
    assert!(
        !subtree_child.to_string().contains("SECRET_SIBLING_ONLY"),
        "subagent subtree leaked sibling: {subtree_child}"
    );
    // Default scope for a subagent is subtree (parent allowed, sibling hidden).
    let default_child =
        call_tool_value(&pool, &token_c, "session_recall", json!({"query": "zebra"})).await;
    assert_eq!(default_child["scope"], "subtree");
    assert!(default_child.to_string().contains("SECRET_ALPHA_ONLY"));
    assert!(!default_child.to_string().contains("SECRET_SIBLING_ONLY"));
    let sibling_view = call_tool_value(
        &pool,
        &token_sibling,
        "session_recall",
        json!({"query": "zebra"}),
    )
    .await;
    assert!(sibling_view.to_string().contains("SECRET_SIBLING_ONLY"));
    assert!(!sibling_view.to_string().contains("SECRET_CHILD_ONLY"));
    assert!(sibling_view.to_string().contains("SECRET_ALPHA_ONLY"));
    let subtree_main = session_mcp::session_recall(
        &pool,
        &scope_a,
        RecallRequest {
            query: "zebra".into(),
            scope: Some("subtree".into()),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(subtree_main.to_string().contains("SECRET_CHILD_ONLY"));
    assert!(subtree_main.to_string().contains("SECRET_SIBLING_ONLY"));
    assert!(!subtree_main.to_string().contains("SECRET_BETA_ONLY"));

    // scope=auto with few hits falls back to project and flags extension.
    let auto = call_tool_value(
        &pool,
        &token_a,
        "session_recall",
        json!({"query": "budget policy decision", "scope": "auto"}),
    )
    .await;
    assert_eq!(auto["scope_extended"], true);
    assert_eq!(auto["requested_scope"], "auto");
    assert!(auto["suggestion"].is_string());
    assert!(auto.to_string().contains("SECRET_BETA_ONLY"));

    // scope=session stays isolated even with few hits.
    let session_only = call_tool_value(
        &pool,
        &token_a,
        "session_recall",
        json!({"query": "nonexistent_token_zzz", "scope": "session"}),
    )
    .await;
    assert!(!session_only.to_string().contains("SECRET_BETA_ONLY"));

    // project_recall explicitly marks leaving session scope and enforces binding.
    let project = call_tool_value(
        &pool,
        &token_a,
        "project_recall",
        json!({"query": "zebra budget policy", "budget_tokens": 2000}),
    )
    .await;
    assert_eq!(project["scope"], "project");
    assert_eq!(project["scope_extended"], true);
    assert_eq!(project["outside_session_scope"], true);
    assert_eq!(project["explicit_project_scope"], true);
    assert!(project.to_string().contains("SECRET_BETA_ONLY"));
    let foreign_project = call_tool_value(
        &pool,
        &token_a,
        "project_recall",
        json!({"project_id": "proj-other", "query": "zebra"}),
    )
    .await;
    assert!(
        foreign_project.get("__error").is_some(),
        "foreign project leaked: {foreign_project}"
    );

    // global only when explicitly requested.
    let global = call_tool_value(
        &pool,
        &token_a,
        "session_recall",
        json!({"query": "zebra", "scope": "global", "budget_tokens": 2000}),
    )
    .await;
    assert_eq!(global["scope"], "global");
    assert_eq!(global["scope_extended"], true);
    assert_eq!(global["outside_session_scope"], true);
    assert!(global.to_string().contains("SECRET_BETA_ONLY"));
    assert!(global.to_string().contains("SECRET_ALPHA_ONLY"));

    // project_brief from session token is bound to its project; global token
    // needs explicit project_id; cross-project is rejected.
    let pbrief = call_tool_value(&pool, &token_a, "project_brief", json!({})).await;
    assert_eq!(pbrief["project_id"], "proj-shared");
    assert!(
        pbrief["brief_md"]
            .as_str()
            .unwrap()
            .contains("Shared Project")
    );
    assert_eq!(pbrief["outside_session_scope"], false);
    let forbidden_brief = call_tool_value(
        &pool,
        &token_a,
        "project_brief",
        json!({"project_id": "proj-other"}),
    )
    .await;
    assert!(forbidden_brief.get("__error").is_some());
    let global_brief = call_global_tool(
        &pool,
        "project_brief",
        json!({"project_id": "proj-shared", "budget_tokens": 1500}),
    )
    .await;
    assert_eq!(global_brief["project_id"], "proj-shared");
    assert_eq!(global_brief["outside_session_scope"], true);
    let global_missing = call_global_tool(&pool, "project_brief", json!({})).await;
    assert!(global_missing.get("__error").is_some());

    // session tools without session scope fail gracefully (tool error, no panic).
    let no_scope = call_global_tool(&pool, "session_brief", json!({})).await;
    assert!(
        no_scope.get("__error").is_some(),
        "expected tool error: {no_scope}"
    );
    let no_scope_recall = call_global_tool(
        &pool,
        "project_recall",
        json!({"project_id": "proj-shared", "query": "zebra"}),
    )
    .await;
    assert_eq!(no_scope_recall["scope"], "project");

    // Cross-session leakage for note/checkpoint/status/resume.
    let note_a = call_tool_value(
        &pool,
        &token_a,
        "session_note",
        json!({"text": "SCOPED_NOTE_ALPHA", "kind": "decision"}),
    )
    .await;
    let note_a_id = note_a["note_id"].as_str().unwrap().to_string();
    let cross_supersede = call_tool_value(
        &pool,
        &token_b,
        "session_note",
        json!({"text": "try to supersede foreign note", "kind": "decision", "supersedes": note_a_id}),
    )
    .await;
    assert!(cross_supersede.get("__error").is_some());
    let checkpoint_a = call_tool_value(
        &pool,
        &token_a,
        "session_checkpoint",
        json!({"state": {"task": "CHECKPOINT_TASK_ALPHA"}}),
    )
    .await;
    let checkpoint_a_id = checkpoint_a["checkpoint_id"].as_str().unwrap().to_string();
    let foreign_resume = call_tool_value(
        &pool,
        &token_b,
        "session_resume",
        json!({"checkpoint_id": checkpoint_a_id}),
    )
    .await;
    assert!(foreign_resume.get("__error").is_some());
    let resume_b = call_tool_value(&pool, &token_b, "session_resume", json!({})).await;
    assert!(resume_b.get("__error").is_some());
    let status_a = call_tool_value(&pool, &token_a, "session_status", json!({})).await;
    let status_b = call_tool_value(&pool, &token_b, "session_status", json!({})).await;
    assert_eq!(status_a["session_id"], session_a.session_id);
    assert_eq!(status_b["session_id"], session_b.session_id);
    assert_ne!(status_a, status_b);
    assert!(!status_b.to_string().contains("SCOPED_NOTE_ALPHA"));
    let brief_b = call_tool_value(&pool, &token_b, "session_brief", json!({})).await;
    assert!(!brief_b.to_string().contains("SCOPED_NOTE_ALPHA"));

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn notes_append_only_supersedes_pinned_evidence_and_brief_update() {
    let dir = temp_dir("notes");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-notes", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-note-1",
            &session.chat_id,
            1_700_000_000_000,
            "helper",
            "message",
            "decision evidence text",
        ),
    )
    .await;
    let (other_session, _other_token) =
        register_session(&pool, "sess-notes-other", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-other",
            &other_session.chat_id,
            1_700_000_000_500,
            "helper",
            "message",
            "foreign event",
        ),
    )
    .await;

    let first = call_tool_value(
        &pool,
        &token,
        "session_note",
        json!({
            "text": "Use FTS BM25 ranking for recall",
            "kind": "decision",
            "evidence_event_ids": ["ev-note-1"]
        }),
    )
    .await;
    assert!(first.get("__error").is_none(), "note error: {first}");
    assert_eq!(first["pinned"], true);
    assert_eq!(first["created_by"], "agent");
    let first_id = first["note_id"].as_str().unwrap().to_string();

    let second = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "Use RRF over FTS ranks for recall".into(),
            kind: "decision".into(),
            evidence_event_ids: Some(vec!["ev-note-1".into()]),
            supersedes: Some(first_id.clone()),
            pinned: None,
            created_by: Some("hook".into()),
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(
        second["brief_version"].as_i64().unwrap() > first["brief_version"].as_i64().unwrap_or(0)
    );
    let second_id = second["note_id"].as_str().unwrap().to_string();
    assert_eq!(second["supersedes"], first_id);
    assert_eq!(second["created_by"], "hook");

    // Append-only: old note still in the database, but excluded from brief.
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let note_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM session_notes WHERE session_id = ?")
            .bind(&session.session_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(note_count, 2);
    let brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
        .await
        .unwrap();
    let brief_md = brief["brief_md"].as_str().unwrap();
    assert!(brief_md.contains("Use RRF over FTS ranks for recall"));
    assert!(!brief_md.contains("Use FTS BM25 ranking for recall"));
    assert!(brief_md.contains(&format!("note:{second_id}")));

    // Warning/constraint/todo kinds are pinned appropriately and appear in brief.
    let warning = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "Do not leak other sessions".into(),
            kind: "warning".into(),
            evidence_event_ids: None,
            supersedes: None,
            pinned: None,
            created_by: Some("user".into()),
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(warning["pinned"], false);
    let constraint = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "Budget must stay under harness cap".into(),
            kind: "constraint".into(),
            evidence_event_ids: None,
            supersedes: None,
            pinned: None,
            created_by: None,
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(constraint["pinned"], true);
    let brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
        .await
        .unwrap();
    assert!(
        brief["brief_md"]
            .as_str()
            .unwrap()
            .contains("Do not leak other sessions")
    );
    assert!(
        brief["brief_md"]
            .as_str()
            .unwrap()
            .contains("Budget must stay under harness cap")
    );

    // Validation: foreign evidence, unknown supersedes, empty text/kind.
    let foreign_evidence = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "bad evidence".into(),
            kind: "decision".into(),
            evidence_event_ids: Some(vec!["ev-other".into()]),
            supersedes: None,
            pinned: None,
            created_by: None,
        },
        &cfg(),
    )
    .await;
    assert!(foreign_evidence.is_err());
    let bad_supersedes = session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "bad supersedes".into(),
            kind: "decision".into(),
            evidence_event_ids: None,
            supersedes: Some("missing-note".into()),
            pinned: None,
            created_by: None,
        },
        &cfg(),
    )
    .await;
    assert!(bad_supersedes.is_err());
    let bad_kind = call_tool_value(
        &pool,
        &token,
        "session_note",
        json!({"text": "x", "kind": "nonsense"}),
    )
    .await;
    assert!(bad_kind.get("__error").is_some());
    let empty_text = call_tool_value(&pool, &token, "session_note", json!({"text": "  "})).await;
    assert!(empty_text.get("__error").is_some());

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn checkpoint_resume_and_post_compact_hint() {
    let dir = temp_dir("checkpoint");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-checkpoint", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-cp-1",
            &session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "Work on session memory",
        ),
    )
    .await;

    let checkpoint = call_tool_value(
        &pool,
        &token,
        "session_checkpoint",
        json!({
            "label": "before refactor",
            "state": {
                "task": "Implement session MCP tools",
                "plan": ["brief", "recall", "status"],
                "decisions": ["session_id from binding only"],
                "rejected_hypotheses": ["never trust model session_id"],
                "pending_actions": ["write integration tests"],
                "artifacts": ["core/src/session_mcp.rs"]
            }
        }),
    )
    .await;
    assert!(
        checkpoint.get("__error").is_none(),
        "checkpoint error: {checkpoint}"
    );
    assert_eq!(checkpoint["label"], "before refactor");
    let state = &checkpoint["state_json"];
    assert_eq!(state["task"], "Implement session MCP tools");
    assert_eq!(state["plan"], json!(["brief", "recall", "status"]));
    assert_eq!(state["decisions"][0], "session_id from binding only");
    assert_eq!(
        state["rejected_hypotheses"][0],
        "never trust model session_id"
    );
    assert!(state["active_files"].is_array());
    assert_eq!(state["sources"]["task"], "agent");
    assert_eq!(state["sources"]["plan"], "agent");
    assert_eq!(state["sources"]["rejected_hypotheses"], "agent");
    assert_eq!(checkpoint["covered_to_event_id"], "ev-cp-1");
    let checkpoint_id = checkpoint["checkpoint_id"].as_str().unwrap().to_string();
    assert!(checkpoint["brief_version"].as_i64().unwrap() >= 1);

    // Second checkpoint without state still fills the deterministic part.
    let second = se_memory_core::session_protocol::create_agent_checkpoint(
        &pool,
        &se_memory_core::sessions::SessionRegistry::new(&pool)
            .get_session(&session.session_id)
            .await
            .unwrap()
            .unwrap(),
        "manual",
        Some("second"),
        None,
    )
    .await
    .unwrap();
    assert!(second.parent_checkpoint_id.as_deref() == Some(checkpoint_id.as_str()));
    assert!(second.state_json["sources"]["task"].is_string());

    let resume_latest = call_tool_value(&pool, &token, "session_resume", json!({})).await;
    let resumed = &resume_latest["checkpoint"];
    assert_eq!(resumed["label"], "second");
    assert_eq!(resume_latest["session_id"], session.session_id);
    assert!(
        resume_latest["brief"]["brief_md"]
            .as_str()
            .unwrap()
            .contains("Текущая задача")
    );
    assert!(resume_latest["brief"]["used_tokens"].as_u64().unwrap() <= 1500);

    let resume_specific = call_tool_value(
        &pool,
        &token,
        "session_resume",
        json!({"checkpoint_id": checkpoint_id}),
    )
    .await;
    assert_eq!(resume_specific["checkpoint"]["label"], "before refactor");
    assert_eq!(
        resume_specific["checkpoint"]["state_json"]["plan"],
        json!(["brief", "recall", "status"])
    );

    // Another session's checkpoint id is not visible.
    let (_other, other_token) = register_session(&pool, "sess-cp-other", None, None, None).await;
    let foreign = call_tool_value(
        &pool,
        &other_token,
        "session_resume",
        json!({"checkpoint_id": checkpoint_id}),
    )
    .await;
    assert!(foreign.get("__error").is_some());

    // Invalid state types are rejected gracefully.
    let bad_state = call_tool_value(
        &pool,
        &token,
        "session_checkpoint",
        json!({"state": {"plan": "not-an-array"}}),
    )
    .await;
    assert!(bad_state.get("__error").is_some());
    let bad_unknown = call_tool_value(
        &pool,
        &token,
        "session_checkpoint",
        json!({"state": {"unsupported": 1}}),
    )
    .await;
    assert!(bad_unknown.get("__error").is_some());

    // Existing post-compact hook hint mentions session_brief + session_recall.
    let session_row = se_memory_core::sessions::SessionRegistry::new(&pool)
        .get_session(&session.session_id)
        .await
        .unwrap()
        .unwrap();
    let hint = se_memory_core::session_protocol::post_compact_context_json(Some(&session_row), "");
    let context = hint["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(context.contains("session_brief()"));
    assert!(context.contains("session_recall"));
    let brief = session_mcp::session_brief(&pool, &scope, None, &cfg())
        .await
        .unwrap();
    assert!(!brief["brief_md"].as_str().unwrap().is_empty());
    let _ = &token;

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn status_exact_schema_estimated_tokens_and_fallback_gaps() {
    let dir = temp_dir("status");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-status", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    for index in 0..4 {
        let event_id = format!("ev-st-{index}");
        insert_msg(
            &pool,
            MsgSpec {
                event_id: &event_id,
                chat_id: &session.chat_id,
                ts: 1_700_000_000_000 + index * 1000,
                role: "user",
                kind: "message",
                text: &format!("status message {index} with some words"),
                normalized: None,
                salience: Some(0.8),
                token_count: Some(100),
                duplicate_of: None,
            },
        )
        .await;
    }
    let status = call_tool_value(&pool, &token, "session_status", json!({})).await;
    assert!(status.get("__error").is_none(), "status error: {status}");
    let keys: Vec<String> = status.as_object().unwrap().keys().cloned().collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(
        sorted,
        vec![
            "brief_version",
            "compact_threshold_tokens",
            "estimated_context_tokens",
            "gaps",
            "indexed_messages",
            "last_compaction",
            "last_indexed_event_id",
            "session_id",
        ]
    );
    assert_eq!(status["session_id"], session.session_id);
    assert_eq!(status["indexed_messages"], 4);
    assert_eq!(status["last_indexed_event_id"], "ev-st-3");
    assert!(status["last_compaction"].is_null());
    assert_eq!(status["estimated_context_tokens"], 400);
    assert_eq!(status["compact_threshold_tokens"], 128_000);
    assert_eq!(status["gaps"], json!([]));
    assert_eq!(status["brief_version"], 0);

    // Simulated fallback compaction without PreCompact hook: id prefix tc_ and
    // empty summary => gap visible in session_status.
    let fallback_id = se_memory_core::session_protocol::fallback_compaction_id(
        &session.session_id,
        "root:compact",
    );
    insert_compaction(
        &pool,
        &session.session_id,
        &fallback_id,
        Some("ev-st-1"),
        Some("ev-st-3"),
        "",
        "2026-12-18T00:00:01Z",
    )
    .await;
    let status = session_mcp::session_status(&pool, &scope, &cfg())
        .await
        .unwrap();
    assert_eq!(status["last_compaction"], fallback_id);
    let gaps = status["gaps"].as_array().unwrap();
    assert!(
        !gaps.is_empty(),
        "fallback compaction gap missing: {status}"
    );
    assert_eq!(gaps[0]["kind"], "compaction");
    assert_eq!(gaps[0]["compaction_id"], fallback_id);
    assert_eq!(gaps[0]["reason"], "compaction_without_precompact_summary");

    // Empty session status is well-formed (null last ids, zero counters).
    let (empty_session, empty_token) =
        register_session(&pool, "sess-status-empty", None, None, None).await;
    {
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        sqlx::query(
            "UPDATE agent_sessions SET compact_threshold_tokens = NULL WHERE session_id = ?",
        )
        .bind(&empty_session.session_id)
        .execute(sqlite)
        .await
        .unwrap();
    }
    let empty_scope = scope_for_token(&pool, &empty_token).await;
    let empty = session_mcp::session_status(&pool, &empty_scope, &cfg())
        .await
        .unwrap();
    assert_eq!(empty["session_id"], empty_session.session_id);
    assert_eq!(empty["indexed_messages"], 0);
    assert!(empty["last_indexed_event_id"].is_null());
    assert!(empty["last_compaction"].is_null());
    assert_eq!(empty["estimated_context_tokens"], 0);
    assert!(empty["compact_threshold_tokens"].is_null());
    assert_eq!(empty["gaps"], json!([]));
    assert_eq!(empty["brief_version"], 0);

    // Estimated context after compaction counts only post-compaction tokens + post_tokens.
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-st-4",
            chat_id: &session.chat_id,
            ts: 1_700_000_010_000,
            role: "user",
            kind: "message",
            text: "post compaction message",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(50),
            duplicate_of: None,
        },
    )
    .await;
    let status2 = session_mcp::session_status(&pool, &scope, &cfg())
        .await
        .unwrap();
    assert_eq!(status2["estimated_context_tokens"], 150); // post_tokens 100 + 50
    let _ = (session, scope);
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ranking_rrf_fts_recency_salience_pinned_and_diversity() {
    let dir = temp_dir("ranking");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-ranking", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    let base = 1_700_000_000_000i64;

    // Anchors: query matches all these; pinned/decision should outrank recent/user.
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-pinned",
            chat_id: &session.chat_id,
            ts: base,
            role: "assistant",
            kind: "message",
            text: "rankinganchor pinned evidence message",
            normalized: None,
            salience: Some(0.6),
            token_count: Some(10),
            duplicate_of: None,
        },
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-decision",
            chat_id: &session.chat_id,
            ts: base + 1_000,
            role: "assistant",
            kind: "decision",
            text: "rankinganchor decision message",
            normalized: None,
            salience: Some(0.95),
            token_count: Some(10),
            duplicate_of: None,
        },
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-recent",
            chat_id: &session.chat_id,
            ts: base + 3_600_000,
            role: "user",
            kind: "message",
            text: "rankinganchor recent ordinary message",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(10),
            duplicate_of: None,
        },
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-old",
            chat_id: &session.chat_id,
            ts: base - 30 * 24 * 3_600_000,
            role: "user",
            kind: "message",
            text: "rankinganchor old ordinary message",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(10),
            duplicate_of: None,
        },
    )
    .await;

    session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "rankinganchor pinned decision from note".into(),
            kind: "decision".into(),
            evidence_event_ids: Some(vec!["ev-pinned".into()]),
            supersedes: None,
            pinned: Some(true),
            created_by: None,
        },
        &cfg(),
    )
    .await
    .unwrap();

    let recall = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "rankinganchor".into(),
            budget_tokens: Some(2000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let ids: Vec<String> = recall["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(recall["fallback"], false);
    assert_eq!(ids.len(), 4, "ids={ids:?}");
    assert_eq!(
        ids[0], "ev-pinned",
        "pinned evidence must rank first: {ids:?}"
    );
    assert_eq!(
        ids[1], "ev-decision",
        "decision must outrank recent: {ids:?}"
    );
    let recent_pos = ids.iter().position(|id| id == "ev-recent").unwrap();
    let old_pos = ids.iter().position(|id| id == "ev-old").unwrap();
    assert!(recent_pos < old_pos, "recency decay order wrong: {ids:?}");

    // Salience boost: same text/time, decision salience > tool salience.
    let salience_cmp = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "rankinganchor".into(),
            kinds: Some(vec!["decision".into()]),
            budget_tokens: Some(2000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let kinds_items = salience_cmp["items"].as_array().unwrap();
    assert!(kinds_items.iter().all(|item| item["kind"] == "decision"));

    // LIKE fallback marker: substring not tokenized by FTS falls back to LIKE.
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-like",
            &session.chat_id,
            base + 4_000_000,
            "user",
            "message",
            "contains unbreakable_substring_xyz marker",
        ),
    )
    .await;
    let fallback = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "breakable_sub".into(),
            budget_tokens: Some(1000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(
        fallback["fallback"], true,
        "expected LIKE fallback: {fallback}"
    );
    assert!(fallback.to_string().contains("ev-like"));

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn expand_temporal_window_budget_and_anchor_priority() {
    let dir = temp_dir("expand");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-expand", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    for index in 0..12 {
        let event_id = format!("ev-ex-{index}");
        insert_msg(
            &pool,
            MsgSpec::new(
                &event_id,
                &session.chat_id,
                1_700_000_000_000 + index * 1000,
                if index % 2 == 0 { "user" } else { "assistant" },
                "message",
                &format!("message number {index} around anchor expand window"),
            ),
        )
        .await;
    }
    let expanded = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: "ev-ex-5".into(),
            before: Some(2),
            after: Some(2),
            budget_tokens: Some(2000),
        },
        &cfg(),
    )
    .await
    .unwrap();
    let ids: Vec<String> = expanded["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        ids,
        vec!["ev-ex-3", "ev-ex-4", "ev-ex-5", "ev-ex-6", "ev-ex-7"]
    );
    assert_eq!(expanded["truncated"], false);
    assert_eq!(expanded["anchor_event_id"], "ev-ex-5");
    assert!(expanded["used_tokens"].as_u64().unwrap() <= 2000);

    // Clamping before/after to 20 and budget trimming keeps the anchor.
    let clamped = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: "ev-ex-5".into(),
            before: Some(999),
            after: Some(999),
            budget_tokens: Some(140),
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(clamped["used_tokens"].as_u64().unwrap() <= 140);
    assert_eq!(clamped["truncated"], true);
    let clamped_ids: Vec<&str> = clamped["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap())
        .collect();
    assert!(
        clamped_ids.contains(&"ev-ex-5"),
        "anchor dropped: {clamped_ids:?}"
    );

    // Before/after default 3.
    let default_window = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: "ev-ex-5".into(),
            before: None,
            after: None,
            budget_tokens: Some(2000),
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(default_window["items"].as_array().unwrap().len(), 7);

    // Anchor-before budget still returns valid response; unknown id errors.
    let missing = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: "ev-does-not-exist".into(),
            before: Some(3),
            after: Some(3),
            budget_tokens: None,
        },
        &cfg(),
    )
    .await;
    assert!(missing.is_err());
    let invalid_budget = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: "ev-ex-5".into(),
            before: Some(1),
            after: None,
            budget_tokens: Some(0),
        },
        &cfg(),
    )
    .await;
    assert!(invalid_budget.is_err());
    let _ = token;
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn summary_nodes_deterministic_levels_overview_and_idempotency() {
    let dir = temp_dir("summary");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-sum", "Summary Project").await;
    let (session, token) = register_session(&pool, "sess-sum", Some("proj-sum"), None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    for index in 0..90 {
        let event_id = format!("ev-sum-{index}");
        let role = if index % 3 == 0 { "assistant" } else { "user" };
        let kind = if index % 10 == 0 {
            "decision"
        } else {
            "message"
        };
        let text = format!(
            "summary corpus message {index} {}",
            if kind == "decision" {
                "important decision about architecture"
            } else {
                "regular conversation content"
            }
        );
        insert_msg(
            &pool,
            MsgSpec::new(
                &event_id,
                &session.chat_id,
                1_700_000_000_000 + index * 1000,
                role,
                kind,
                &text,
            ),
        )
        .await;
    }
    session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "summary pinned decision".into(),
            kind: "decision".into(),
            evidence_event_ids: None,
            supersedes: None,
            pinned: None,
            created_by: None,
        },
        &cfg(),
    )
    .await
    .unwrap();

    let mut summary_cfg = cfg();
    summary_cfg.summary_window_messages = 30;
    let built = session_mcp::rebuild_summary_nodes(&pool, &session.session_id, &summary_cfg)
        .await
        .unwrap();
    assert_eq!(built, 5); // 3 window nodes (30+30+30) + session + project
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let windows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'session' AND scope_id = ? AND level = 1",
    )
    .bind(&session.session_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(windows, 3);
    let (session_model, session_hash, from_id, to_id): (Option<String>, Option<String>, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT model, prompt_hash, from_event_id, to_event_id FROM summary_nodes WHERE scope_type = 'session' AND scope_id = ? AND level = 2",
        )
        .bind(&session.session_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert!(
        session_model.is_none(),
        "deterministic summary must have model=null"
    );
    assert_eq!(session_hash.unwrap().len(), 64);
    assert_eq!(from_id.as_deref(), Some("ev-sum-0"));
    assert_eq!(to_id.as_deref(), Some("ev-sum-89"));
    let project_nodes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'project' AND scope_id = 'proj-sum' AND level = 3",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(project_nodes, 1);
    // Raw archive is untouched: events/messages still 90.
    let msg_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE chat_id = ?")
        .bind(&session.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(msg_count, 90);
    let event_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE chat_id = ?")
        .bind(&session.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(event_count, 90);

    // Rebuild is idempotent (no duplicate nodes).
    session_mcp::rebuild_summary_nodes(&pool, &session.session_id, &summary_cfg)
        .await
        .unwrap();
    let total_nodes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM summary_nodes WHERE (scope_type = 'session' AND scope_id = ?) OR (scope_type = 'project' AND scope_id = 'proj-sum')",
    )
    .bind(&session.session_id)
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(total_nodes, 5);

    // Large-budget recall returns overview first; retrieval remains derived.
    let recall = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "important decision".into(),
            budget_tokens: Some(12_000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(
        recall.get("overview").is_some(),
        "overview missing: {recall}"
    );
    assert!(recall["used_tokens"].as_u64().unwrap() <= 12_000);
    let overview = recall["overview"].as_array().unwrap();
    assert!(!overview.is_empty());
    assert!(overview.iter().any(|node| node["level"] == 2));
    assert!(overview.iter().all(|node| node["model"].is_null()));
    // Drill-down through session_expand still works from recall hits.
    let hit_id = recall["items"][0]["event_id"].as_str().unwrap().to_string();
    let expanded = session_mcp::session_expand(
        &pool,
        &scope,
        ExpandRequest {
            event_id: hit_id,
            before: Some(1),
            after: Some(1),
            budget_tokens: Some(1000),
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(!expanded["items"].as_array().unwrap().is_empty());

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "ai")]
mod summary_ai {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use se_memory_core::ai::AiClient;
    use se_memory_core::ai_queue::AiQueue;
    use se_memory_core::config::{AiBackoffConfig, AiQueueConfig};

    #[derive(Clone)]
    struct MockState {
        responses: Arc<Mutex<VecDeque<String>>>,
        requests: Arc<Mutex<Vec<Value>>>,
    }

    struct MockSummaryServer {
        base_url: String,
        requests: Arc<Mutex<Vec<Value>>>,
    }

    async fn mock_handler(
        State(state): State<MockState>,
        AxumJson(body): AxumJson<Value>,
    ) -> Response {
        state.requests.lock().unwrap().push(body);
        let content = state
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| {
                r#"{"summary":"fallback mock summary","message_count":1,"topics":["mock"]}"#
                    .to_string()
            });
        let raw = json!({
            "id": "mock-summary",
            "object": "chat.completion",
            "model": "mock-summary-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop"
            }]
        })
        .to_string();
        Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(raw))
            .unwrap()
    }

    async fn spawn_mock(responses: Vec<String>) -> MockSummaryServer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock summary AI server");
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            responses: Arc::new(Mutex::new(VecDeque::from(responses))),
            requests: requests.clone(),
        };
        let app = AxumRouter::new()
            .route("/v1/chat/completions", post(mock_handler))
            .with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        MockSummaryServer {
            base_url: format!("http://{addr}/v1"),
            requests,
        }
    }

    fn ai_config(base_url: &str, key_env: &str, max_attempts: u32, enabled: bool) -> AppConfig {
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.ai.enabled = enabled;
        config.ai.base_url = base_url.to_string();
        config.ai.api_key_env = Some(key_env.to_string());
        config.ai.model = "mock-summary-model".to_string();
        config.ai.request_timeout_s = 5;
        config.ai.queue = AiQueueConfig {
            workers: 1,
            sqlite_workers: 1,
            rate_limit_rpm: 600,
            max_attempts,
            backoff: AiBackoffConfig {
                base_s: 0,
                max_s: 0,
            },
            claim_timeout_s: 60,
            poll_interval_ms: 10,
            batch: Default::default(),
        };
        config.plugins_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("plugins")
            .to_string_lossy()
            .into_owned();
        config
    }

    fn make_queue(pool: &DbPool, config: &AppConfig, key_env: &str) -> Arc<AiQueue> {
        let client = AiClient::from_config(&config.ai, &|name| {
            (name == key_env).then(|| "sk-test-session-mcp".to_string())
        })
        .unwrap();
        Arc::new(AiQueue::from_config(
            pool.clone(),
            config,
            Some(client),
            None,
        ))
    }

    async fn drain(queue: &AiQueue) {
        for _ in 0..20 {
            if !queue.run_once().await.unwrap() {
                break;
            }
        }
    }

    #[tokio::test]
    async fn ai_summary_lifecycle_worker_persists_nodes_validates_dedup_and_overview() {
        let dir = temp_dir("summary-ai-lifecycle");
        let pool = fresh_pool(&dir).await;
        let (session, token) = register_session(&pool, "sess-sum-ai", None, None, None).await;
        let scope = scope_for_token(&pool, &token).await;
        insert_msg(
            &pool,
            MsgSpec::new(
                "ev-ai-1",
                &session.chat_id,
                1_700_000_000_000,
                "user",
                "message",
                "Implement AI summary lifecycle",
            ),
        )
        .await;
        insert_msg(
            &pool,
            MsgSpec::new(
                "ev-ai-2",
                &session.chat_id,
                1_700_000_001_000,
                "assistant",
                "decision",
                "Decision: persist model and prompt_hash into summary_nodes",
            ),
        )
        .await;

        let mock = spawn_mock(vec![
            r#"{"summary":"AI_SUMMARY_WINDOW valid summary body","message_count":2,"topics":["summary"]}"#.to_string(),
            r#"{"summary":"AI_SUMMARY_SESSION valid session summary","message_count":2,"topics":["summary"]}"#.to_string(),
        ])
        .await;
        let config = ai_config(&mock.base_url, "SE_MEMORY_TEST_SUM_AI_KEY", 2, true);
        let queue = make_queue(&pool, &config, "SE_MEMORY_TEST_SUM_AI_KEY");
        assert!(queue.is_ready());
        let ctx = session_mcp::SummaryAiContext::new(queue.clone(), &config.plugins_dir);

        session_protocol::rebuild_session_state_with_context(
            &pool,
            &session.session_id,
            Some("compaction summary"),
            &cfg(),
            Some(&ctx),
        )
        .await
        .unwrap();

        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        let (task_count, batch_modes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), SUM(CASE WHEN mode = 'batch' THEN 1 ELSE 0 END) FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(task_count, 2, "window + session tasks expected");
        assert_eq!(batch_modes, task_count, "summary tasks must use batch mode");
        let (plugin, preprocessor): (String, String) = sqlx::query_as(
            "SELECT plugin, preprocessor FROM core_ai_tasks WHERE hook LIKE 'session.summary%' ORDER BY created_at LIMIT 1",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(plugin, "ai_summarizer");
        assert_eq!(preprocessor, "summarize");
        let node_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'session'")
                .fetch_one(sqlite)
                .await
                .unwrap();
        assert_eq!(node_count, 0, "AI path must wait for the worker result");

        // Trigger again while tasks are active: active dedup must not create
        // duplicate tasks.
        session_protocol::rebuild_session_state_with_context(
            &pool,
            &session.session_id,
            Some("compaction summary"),
            &cfg(),
            Some(&ctx),
        )
        .await
        .unwrap();
        let task_count_again: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(task_count_again, task_count);

        drain(&queue).await;
        let failed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE hook LIKE 'session.summary%' AND status <> 'done'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        if failed > 0 {
            let errs: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
                "SELECT status, error, payload FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
            )
            .fetch_all(sqlite)
            .await
            .unwrap();
            panic!("queued summary tasks must complete: {errs:?}");
        }
        type SummaryRow = (
            String,
            i64,
            String,
            String,
            Option<String>,
            String,
            Option<String>,
            Option<String>,
            i64,
        );
        let rows: Vec<SummaryRow> = sqlx::query_as(
            "SELECT summary_id, level, scope_id, body, model, prompt_hash, from_event_id, to_event_id, token_count FROM summary_nodes WHERE scope_type = 'session' ORDER BY level",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert_eq!(rows.len(), 2, "window + session AI nodes");
        for (summary_id, level, scope_id, body, model, prompt_hash, from, to, tokens) in &rows {
            assert!(!summary_id.is_empty());
            assert_eq!(scope_id, &session.session_id);
            assert!(body.contains("AI_SUMMARY_"));
            assert_eq!(model.as_deref(), Some("mock-summary-model"));
            assert_eq!(prompt_hash.len(), 64);
            assert!(*level == 1 || *level == 2);
            assert!(*tokens > 0);
            if *level == 1 {
                assert_eq!(from.as_deref(), Some("ev-ai-1"));
                assert_eq!(to.as_deref(), Some("ev-ai-2"));
            } else {
                assert!(from.is_some() && to.is_some());
            }
        }
        assert!(
            rows.iter()
                .any(|row| row.1 == 1 && row.3.contains("AI_SUMMARY_WINDOW")),
            "window AI summary missing: {rows:?}"
        );
        assert!(
            rows.iter()
                .any(|row| row.1 == 2 && row.3.contains("AI_SUMMARY_SESSION")),
            "session AI summary missing: {rows:?}"
        );
        assert!(!mock.requests.lock().unwrap().is_empty());

        // Retrieval overview works with AI nodes and non-null model.
        let recall = session_mcp::session_recall(
            &pool,
            &scope,
            RecallRequest {
                query: "summary".into(),
                budget_tokens: Some(12_000),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        let overview = recall["overview"].as_array().expect("overview present");
        assert!(overview.iter().any(|node| {
            node["model"] == "mock-summary-model"
                && node["body"]
                    .as_str()
                    .unwrap_or("")
                    .contains("AI_SUMMARY_SESSION")
        }));
        assert!(recall["used_tokens"].as_u64().unwrap() <= 12_000);

        // Re-running after completion upserts the same deterministic node ids
        // (no duplicate summary_nodes) and drains cleanly.
        session_mcp::trigger_summary_rebuild(&pool, &session.session_id, &cfg(), Some(&ctx))
            .await
            .unwrap();
        let tasks_after_rerun: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(
            tasks_after_rerun, 4,
            "rerun enqueues tasks idempotently at node level"
        );
        drain(&queue).await;
        let rerun_nodes: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'session' AND scope_id = ?",
        )
        .bind(&session.session_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(rerun_nodes, 2, "rerun must upsert, not duplicate nodes");

        // Checkpoint lifecycle trigger also goes through the AI queue.
        let session_row = SessionRegistry::new(&pool)
            .get_session(&session.session_id)
            .await
            .unwrap()
            .unwrap();
        let checkpoint_tasks_before: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session_row,
            "manual",
            Some("ai-checkpoint"),
            Some(&json!({"task": "AI checkpoint task"})),
            &cfg(),
            Some(&ctx),
        )
        .await
        .unwrap();
        let checkpoint_tasks_after: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM core_ai_tasks WHERE hook LIKE 'session.summary%'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert!(
            checkpoint_tasks_after > checkpoint_tasks_before,
            "checkpoint must enqueue AI summary tasks"
        );
        drain(&queue).await;
        let checkpoint_nodes: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM summary_nodes WHERE scope_type = 'session' AND scope_id = ?",
        )
        .bind(&session.session_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(checkpoint_nodes, 2);

        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ai_summary_invalid_json_retries_then_fails_without_corrupting_nodes() {
        let dir = temp_dir("summary-ai-invalid");
        let pool = fresh_pool(&dir).await;
        let (session, _token) = register_session(&pool, "sess-sum-ai-bad", None, None, None).await;
        insert_msg(
            &pool,
            MsgSpec::new(
                "ev-ai-bad-1",
                &session.chat_id,
                1_700_000_000_000,
                "user",
                "message",
                "bad AI response case",
            ),
        )
        .await;
        // Sentinel existing node must not be touched by a failing AI task.
        {
            let DbPool::Sqlite(sqlite) = &pool else {
                panic!("expected sqlite")
            };
            sqlx::query(
                "INSERT INTO summary_nodes (summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at) VALUES ('sentinel', 'project', 'sentinel-proj', 3, NULL, NULL, 'sentinel body', 3, NULL, 'hash', ?)",
            )
            .bind(NOW)
            .execute(sqlite)
            .await
            .unwrap();
        }
        let mock = spawn_mock(vec![
            "not valid json".to_string(),
            r#"{"summary":""}"#.to_string(),
            "not valid json".to_string(),
            r#"{"summary":""}"#.to_string(),
        ])
        .await;
        let config = ai_config(&mock.base_url, "SE_MEMORY_TEST_SUM_AI_BAD_KEY", 2, true);
        let queue = make_queue(&pool, &config, "SE_MEMORY_TEST_SUM_AI_BAD_KEY");
        let ctx = session_mcp::SummaryAiContext::new(queue.clone(), &config.plugins_dir);
        let trigger =
            session_mcp::trigger_summary_rebuild(&pool, &session.session_id, &cfg(), Some(&ctx))
                .await
                .unwrap();
        assert!(matches!(trigger, session_mcp::SummaryTrigger::AiEnqueued(n) if n == 2));
        // Each of the two targets retries once (backoff=0, max_attempts=2)
        // and ends failed; invalid responses never write summary nodes.
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        for _ in 0..10 {
            if !queue.run_once().await.unwrap() {
                break;
            }
        }
        let tasks: Vec<(String, i64, Option<String>)> = sqlx::query_as(
            "SELECT status, attempts, error FROM core_ai_tasks WHERE hook LIKE 'session.summary%' ORDER BY created_at",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert_eq!(tasks.len(), 2);
        for (status, attempts, error) in &tasks {
            assert_eq!(status, "failed", "tasks={tasks:?}");
            assert_eq!(*attempts, 2);
            assert!(
                error.as_deref().is_some_and(|value| {
                    value.contains("invalid JSON")
                        || value.contains("INVALID_JSON")
                        || value.contains("summary")
                }),
                "unexpected error: {error:?}"
            );
        }
        let nodes: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT summary_id, body, model FROM summary_nodes WHERE scope_type = 'session' OR summary_id = 'sentinel' ORDER BY summary_id",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert_eq!(
            nodes.len(),
            1,
            "invalid AI response must not create nodes: {nodes:?}"
        );
        assert_eq!(nodes[0].0, "sentinel");
        assert_eq!(nodes[0].1, "sentinel body");
        assert!(nodes[0].2.is_none());

        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ai_disabled_falls_back_to_deterministic_summary_nodes() {
        let dir = temp_dir("summary-ai-disabled");
        let pool = fresh_pool(&dir).await;
        let (session, _token) = register_session(&pool, "sess-sum-ai-off", None, None, None).await;
        insert_msg(
            &pool,
            MsgSpec::new(
                "ev-ai-off-1",
                &session.chat_id,
                1_700_000_000_000,
                "user",
                "message",
                "deterministic fallback content",
            ),
        )
        .await;
        let config = ai_config(
            "http://127.0.0.1:1/v1",
            "SE_MEMORY_TEST_SUM_AI_OFF_KEY",
            1,
            false,
        );
        let queue = make_queue(&pool, &config, "SE_MEMORY_TEST_SUM_AI_OFF_KEY");
        assert!(!queue.is_ready());
        let ctx = session_mcp::SummaryAiContext::new(queue.clone(), &config.plugins_dir);
        let trigger =
            session_mcp::trigger_summary_rebuild(&pool, &session.session_id, &cfg(), Some(&ctx))
                .await
                .unwrap();
        assert!(matches!(trigger, session_mcp::SummaryTrigger::Deterministic(n) if n == 2));
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM core_ai_tasks")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(tasks, 0, "disabled AI must not enqueue tasks");
        let models: Vec<Option<String>> = sqlx::query_scalar(
            "SELECT model FROM summary_nodes WHERE scope_type = 'session' AND scope_id = ?",
        )
        .bind(&session.session_id)
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert_eq!(models.len(), 2);
        assert!(models.iter().all(Option::is_none));

        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn errors_validation_graceful_fallbacks_and_budget_cap() {
    let dir = temp_dir("errors");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-errors", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-err-1",
            &session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "error path message content",
        ),
    )
    .await;

    assert_eq!(MIN_BUDGET_TOKENS, 32);
    let zero = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "error".into(),
            budget_tokens: Some(0),
            ..Default::default()
        },
        &cfg(),
    )
    .await;
    assert!(zero.is_err());
    let negative = call_tool_value(
        &pool,
        &token,
        "session_recall",
        json!({"query": "error", "budget_tokens": -5}),
    )
    .await;
    assert!(negative.get("__error").is_some());
    let bad_scope = call_tool_value(
        &pool,
        &token,
        "session_recall",
        json!({"query": "error", "scope": "everything"}),
    )
    .await;
    assert!(bad_scope.get("__error").is_some());
    let missing_query = call_tool_value(&pool, &token, "session_recall", json!({})).await;
    assert!(missing_query.get("__error").is_some());

    // Oversized budget is clamped to the harness cap (25000), not rejected.
    let huge = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "error path".into(),
            budget_tokens: Some(999_999),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert_eq!(huge["budget_tokens"], 25_000);
    assert!(huge["used_tokens"].as_u64().unwrap() <= 25_000);

    // Invalid cursor/timeline args.
    let bad_cursor = call_tool_value(
        &pool,
        &token,
        "session_timeline",
        json!({"cursor": "not-a-cursor"}),
    )
    .await;
    assert!(bad_cursor.get("__error").is_some());
    let empty_timeline = session_mcp::session_timeline(
        &pool,
        &scope,
        TimelineRequest {
            cursor: Some("9999999999999:zzz".into()),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(empty_timeline["items"].as_array().unwrap().is_empty());
    assert_eq!(empty_timeline["truncated"], false);

    // Empty query recall still works (recent/decision candidates) and respects budget.
    let empty_query = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: String::new(),
            budget_tokens: Some(200),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    assert!(empty_query["used_tokens"].as_u64().unwrap() <= 200);

    // Unknown project returns not found gracefully.
    let unknown_project = call_global_tool(
        &pool,
        "project_brief",
        json!({"project_id": "missing-project"}),
    )
    .await;
    assert!(unknown_project.get("__error").is_some());

    // Repeated ingest of the same event_id does not duplicate messages/recall items.
    let repo = Repository::new(&pool);
    let event = Event {
        event_id: "ev-err-1".into(),
        chat_id: session.chat_id.clone(),
        sender_id: None,
        event_type: "m.room.message".into(),
        origin_server_ts: 1_700_000_000_000,
        received_at: NOW.into(),
        provenance: "live".into(),
        json: "{}".into(),
    };
    let message = Message {
        event_id: "ev-err-1".into(),
        chat_id: session.chat_id.clone(),
        sender_id: None,
        origin_server_ts: 1_700_000_000_000,
        msg_type: "text".into(),
        text_body: Some("duplicate replay".into()),
        reply_to_event_id: None,
        thread_root_id: None,
        is_edited: false,
        is_deleted: false,
        edit_ts: None,
        provenance: "live".into(),
        project_id: None,
        metadata: Some("{}".into()),
    };
    assert!(
        !repo
            .insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );
    let recall = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "error path message".into(),
            budget_tokens: Some(1000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let ids: Vec<&str> = recall["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap())
        .collect();
    let count = ids.iter().filter(|id| **id == "ev-err-1").count();
    assert_eq!(count, 1);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn compaction_recovery_rate_is_at_least_ninety_percent() {
    let dir = temp_dir("recovery");
    let pool = fresh_pool(&dir).await;
    const CASES: usize = 10;
    let mut recovered = 0usize;
    for case in 0..CASES {
        let (session, token) =
            register_session(&pool, &format!("sess-recover-{case}"), None, None, None).await;
        let scope = scope_for_token(&pool, &token).await;
        let task = format!(
            "Task{case}: recover invariant RECOVERY_KEY_{case} after compaction despite noise"
        );
        let old_wrong = format!("OLD_WRONG_{case}: superseded approach");
        let expected =
            format!("ExpectedAnswer{case}: keep deterministic brief plus budgeted recall");
        // Noisy history before compaction.
        for noise in 0..6 {
            let noise_id = format!("ev-r-{case}-noise-{noise}");
            insert_msg(
                &pool,
                MsgSpec::new(
                    &noise_id,
                    &session.chat_id,
                    1_699_000_000_000 + noise * 100,
                    "tool",
                    "tool_result",
                    &format!("historical tool noise {case}-{noise} repeated dump"),
                ),
            )
            .await;
        }
        insert_msg(
            &pool,
            MsgSpec::new(
                &format!("ev-r-{case}-decision"),
                &session.chat_id,
                1_699_100_000_000,
                "assistant",
                "decision",
                &expected,
            ),
        )
        .await;
        // Unpinned pinned=false note supersedes an older wrong note; both are
        // unpinned so recovery cannot rely on a single pinned magic note.
        let old_note = session_mcp::session_note(
            &pool,
            &scope,
            NoteInput {
                text: old_wrong.clone(),
                kind: "decision".into(),
                evidence_event_ids: None,
                supersedes: None,
                pinned: Some(false),
                created_by: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
        session_mcp::session_note(
            &pool,
            &scope,
            NoteInput {
                text: expected.clone(),
                kind: "decision".into(),
                evidence_event_ids: Some(vec![format!("ev-r-{case}-decision")]),
                supersedes: old_note["note_id"].as_str().map(ToString::to_string),
                pinned: Some(false),
                created_by: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
        let task_id = format!("ev-r-{case}-task");
        insert_msg(
            &pool,
            MsgSpec::new(
                &task_id,
                &session.chat_id,
                1_699_200_000_000,
                "user",
                "message",
                &task,
            ),
        )
        .await;
        insert_compaction(
            &pool,
            &session.session_id,
            &new_ulid(),
            Some(&task_id),
            Some(&task_id),
            &format!("compacted noisy summary {case} RECOVERY_KEY_{case}"),
            "2026-12-18T01:00:00Z",
        )
        .await;
        session_protocol::rebuild_session_state_with_context(
            &pool,
            &session.session_id,
            None,
            &cfg(),
            None,
        )
        .await
        .unwrap();
        let brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
            .await
            .unwrap();
        let brief_text = brief["brief_md"].as_str().unwrap();
        let recall = session_mcp::session_recall(
            &pool,
            &scope,
            RecallRequest {
                query: format!("RECOVERY_KEY_{case} ExpectedAnswer{case}"),
                budget_tokens: Some(1500),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        let recall_text = recall.to_string();
        let task_recovered = brief_text.contains(&format!("RECOVERY_KEY_{case}"))
            || recall_text.contains(&format!("RECOVERY_KEY_{case}"));
        let decision_recovered = brief_text.contains(&expected) && !brief_text.contains(&old_wrong)
            || recall_text.contains(&expected);
        if task_recovered && decision_recovered {
            recovered += 1;
        } else {
            eprintln!(
                "case {case} not recovered: task={task_recovered} decision={decision_recovered}"
            );
        }
    }
    assert!(
        recovered * 100 / CASES >= 90,
        "recovery {recovered}/{CASES} below 90%"
    );
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn status_estimated_tokens_compaction_boundaries_and_gaps() {
    let dir = temp_dir("status-edges");
    let pool = fresh_pool(&dir).await;

    // Case A: compaction with no messages after boundary -> only post_tokens.
    let (sess_a, _) = register_session(&pool, "sess-edge-a", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-a-1",
            chat_id: &sess_a.chat_id,
            ts: 1_700_000_000_000,
            role: "user",
            kind: "message",
            text: "pre compaction message a",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(1000),
            duplicate_of: None,
        },
    )
    .await;
    insert_compaction(
        &pool,
        &sess_a.session_id,
        &new_ulid(),
        None,
        Some("ev-a-1"),
        "summary a",
        "2026-12-18T01:00:00Z",
    )
    .await;
    let token_a = token_for_session(&pool, &sess_a).await;
    let scope_a = scope_for_token(&pool, &token_a).await;
    let status_a = session_mcp::session_status(&pool, &scope_a, &cfg())
        .await
        .unwrap();
    assert_eq!(
        status_a["estimated_context_tokens"], 100,
        "post_tokens only"
    );

    // Case B: token_count=0 after boundary falls back to heuristic on post-boundary messages only.
    let (sess_b, token_b) = register_session(&pool, "sess-edge-b", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-b-1",
            chat_id: &sess_b.chat_id,
            ts: 1_700_000_000_000,
            role: "user",
            kind: "message",
            text: "pre compact huge body ".repeat(50).as_str(),
            normalized: None,
            salience: Some(0.8),
            token_count: Some(900),
            duplicate_of: None,
        },
    )
    .await;
    insert_compaction(
        &pool,
        &sess_b.session_id,
        &new_ulid(),
        None,
        Some("ev-b-1"),
        "summary b",
        "2026-12-18T01:00:00Z",
    )
    .await;
    let post_text = "post boundary heuristic body only";
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-b-2",
            chat_id: &sess_b.chat_id,
            ts: 1_700_000_001_000,
            role: "user",
            kind: "message",
            text: post_text,
            normalized: None,
            salience: Some(0.8),
            token_count: Some(0),
            duplicate_of: None,
        },
    )
    .await;
    let post_est = HeuristicTokenEstimator::new().estimate(post_text) as i64;
    let scope_b = scope_for_token(&pool, &token_b).await;
    let status_b = session_mcp::session_status(&pool, &scope_b, &cfg())
        .await
        .unwrap();
    assert_eq!(
        status_b["estimated_context_tokens"],
        100 + post_est,
        "must include post_tokens + post-boundary heuristic only"
    );
    assert_ne!(status_b["estimated_context_tokens"], 100 + 900 + post_est);

    // Case C: boundary event not found -> only post_tokens, never all messages.
    let (sess_c, token_c) = register_session(&pool, "sess-edge-c", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-c-1",
            chat_id: &sess_c.chat_id,
            ts: 1_700_000_000_000,
            role: "user",
            kind: "message",
            text: "pre compact boundary missing",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(700),
            duplicate_of: None,
        },
    )
    .await;
    insert_compaction(
        &pool,
        &sess_c.session_id,
        &new_ulid(),
        None,
        Some("ev-missing-boundary"),
        "summary c",
        "2026-12-18T01:00:00Z",
    )
    .await;
    let scope_c = scope_for_token(&pool, &token_c).await;
    let status_c = session_mcp::session_status(&pool, &scope_c, &cfg())
        .await
        .unwrap();
    assert_eq!(status_c["estimated_context_tokens"], 100);

    // Case D: no compaction -> all messages (token_count sum, or heuristic fallback).
    let (sess_d, token_d) = register_session(&pool, "sess-edge-d", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-d-1",
            chat_id: &sess_d.chat_id,
            ts: 1_700_000_000_000,
            role: "user",
            kind: "message",
            text: "all messages counted without compaction",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(123),
            duplicate_of: None,
        },
    )
    .await;
    insert_msg(
        &pool,
        MsgSpec {
            event_id: "ev-d-2",
            chat_id: &sess_d.chat_id,
            ts: 1_700_000_001_000,
            role: "user",
            kind: "message",
            text: "zero token count fallback",
            normalized: None,
            salience: Some(0.8),
            token_count: Some(0),
            duplicate_of: None,
        },
    )
    .await;
    let scope_d = scope_for_token(&pool, &token_d).await;
    let status_d = session_mcp::session_status(&pool, &scope_d, &cfg())
        .await
        .unwrap();
    // token_sum > 0 => uses sum (123 + 0).
    assert_eq!(status_d["estimated_context_tokens"], 123);

    // Gaps: old compaction covered by pre_compact checkpoint must not mask a
    // newer compaction without its own PreCompact checkpoint.
    let (sess_g, token_g) = register_session(&pool, "sess-gaps", None, None, None).await;
    for index in 0..3 {
        insert_msg(
            &pool,
            MsgSpec::new(
                &format!("ev-g-{index}"),
                &sess_g.chat_id,
                1_700_000_000_000 + index * 1000,
                "user",
                "message",
                &format!("gap message {index}"),
            ),
        )
        .await;
    }
    let scope_g = scope_for_token(&pool, &token_g).await;
    {
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        sqlx::query(
            "INSERT INTO session_checkpoints (checkpoint_id, session_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at) VALUES ('cp-old', ?, NULL, 'pre_compact', 'ev-g-0', '{}', 1, '2026-12-18T00:00:00Z')",
        )
        .bind(&sess_g.session_id)
        .execute(sqlite)
        .await
        .unwrap();
    }
    insert_compaction(
        &pool,
        &sess_g.session_id,
        &new_ulid(),
        None,
        Some("ev-g-0"),
        "old compaction summary",
        "2026-12-18T00:00:00Z",
    )
    .await;
    let status_old = session_mcp::session_status(&pool, &scope_g, &cfg())
        .await
        .unwrap();
    let gaps_old: Vec<&str> = status_old["gaps"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|gap| gap["reason"].as_str())
        .collect();
    assert!(
        !gaps_old.contains(&"no_precompact_checkpoint"),
        "old compaction covered by pre_compact checkpoint should not gap: {gaps_old:?}"
    );
    insert_compaction(
        &pool,
        &sess_g.session_id,
        &new_ulid(),
        Some("ev-g-0"),
        Some("ev-g-2"),
        "new compaction without precompact",
        "2026-12-18T00:05:00Z",
    )
    .await;
    let status_new = session_mcp::session_status(&pool, &scope_g, &cfg())
        .await
        .unwrap();
    let new_comp_id = status_new["last_compaction"].as_str().unwrap();
    assert!(
        status_new["gaps"].as_array().unwrap().iter().any(|gap| {
            gap["reason"] == "no_precompact_checkpoint" && gap["compaction_id"] == new_comp_id
        }),
        "new compaction without own pre_compact checkpoint must gap: {}",
        status_new["gaps"]
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn token_for_session(
    pool: &DbPool,
    session: &se_memory_core::sessions::AgentSession,
) -> String {
    let binding = SessionRegistry::new(pool)
        .create_binding(CreateBinding::new(&session.session_id, "http"))
        .await
        .unwrap();
    binding.token
}

#[tokio::test]
async fn tailer_cursor_gap_is_session_specific() {
    let dir = temp_dir("cursor-gap");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-cursor-a", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-cur-1",
            &session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "tailer ingested content",
        ),
    )
    .await;
    {
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite")
        };
        sqlx::query("UPDATE events SET provenance = 'tailer' WHERE chat_id = ?")
            .bind(&session.chat_id)
            .execute(sqlite)
            .await
            .unwrap();
    }
    let has_cursor_gap = |status: &Value| {
        status["gaps"]
            .as_array()
            .unwrap()
            .iter()
            .any(|gap| gap["kind"] == "tailer_cursor")
    };
    let status = session_mcp::session_status(&pool, &scope, &cfg())
        .await
        .unwrap();
    assert!(
        has_cursor_gap(&status),
        "missing cursor gap expected: {status}"
    );

    let insert_cursor = |path: &str| {
        let pool = pool.clone();
        let path = path.to_string();
        async move {
            let DbPool::Sqlite(sqlite) = &pool else {
                panic!("expected sqlite")
            };
            sqlx::query(
                "INSERT INTO core_file_cursors (source_id, path, device, inode, byte_offset, last_uuid, updated_at) VALUES ('sessions:claude_code', ?, 1, 1, 10, 'u1', ?)",
            )
            .bind(&path)
            .bind(NOW)
            .execute(sqlite)
            .await
            .unwrap();
        }
    };
    // Another session's cursor for the same harness must NOT mask this session.
    insert_cursor("/tmp/projects/other/sess-cursor-other.jsonl").await;
    let status = session_mcp::session_status(&pool, &scope, &cfg())
        .await
        .unwrap();
    assert!(
        has_cursor_gap(&status),
        "foreign session cursor must not mask gap: {status}"
    );
    // Cursor path matching this session external id clears the gap.
    insert_cursor("/tmp/projects/p/sess-cursor-a.jsonl").await;
    let status = session_mcp::session_status(&pool, &scope, &cfg())
        .await
        .unwrap();
    assert!(
        !has_cursor_gap(&status),
        "own cursor should clear gap: {status}"
    );
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn brief_artifact_section_and_strict_small_budget() {
    let dir = temp_dir("brief-edges");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-brief-edge", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-be-1",
            &session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "brief edge task",
        ),
    )
    .await;
    session_mcp::session_note(
        &pool,
        &scope,
        NoteInput {
            text: "ARTIFACT_PATH_FOR_BRIEF /tmp/out.bin".into(),
            kind: "artifact".into(),
            evidence_event_ids: None,
            supersedes: None,
            pinned: Some(false),
            created_by: None,
        },
        &cfg(),
    )
    .await
    .unwrap();
    for index in 0..8 {
        session_mcp::session_note(
            &pool,
            &scope,
            NoteInput {
                text: format!("decision number {index} with enough words to fill the brief budget"),
                kind: "decision".into(),
                evidence_event_ids: None,
                supersedes: None,
                pinned: Some(true),
                created_by: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
    }
    let brief = session_mcp::session_brief(&pool, &scope, Some(1500), &cfg())
        .await
        .unwrap();
    let md = brief["brief_md"].as_str().unwrap();
    let open_start = md.find("## Открытые вопросы").expect("open section");
    let files_start = md.find("## Файлы/модули в работе").expect("files section");
    assert!(open_start < files_start);
    let open_section = &md[open_start..files_start];
    assert!(
        !open_section.contains("ARTIFACT_PATH_FOR_BRIEF"),
        "artifact leaked into open questions: {md}"
    );
    let files_section =
        &md[files_start..md.find("## Последние важные события").unwrap_or(md.len())];
    assert!(
        files_section.contains("ARTIFACT_PATH_FOR_BRIEF"),
        "artifact missing from files section: {md}"
    );

    // Small max_brief_tokens must be strictly respected with a marker.
    for limit in [60u32, 90, 120, 200] {
        let mut small_cfg = cfg();
        small_cfg.max_brief_tokens = limit;
        let rebuilt = session_mcp::rebuild_brief(&pool, &session.session_id, &small_cfg)
            .await
            .unwrap();
        let est = HeuristicTokenEstimator::new().estimate(&rebuilt.brief_md);
        assert!(
            est <= limit as usize,
            "brief est {est} > limit {limit}: {}",
            rebuilt.brief_md
        );
    }
    // session_brief with tiny tool budget returns either explicit error or response <= budget.
    let tiny = session_mcp::session_brief(&pool, &scope, Some(32), &cfg()).await;
    match tiny {
        Ok(value) => {
            assert!(value["used_tokens"].as_u64().unwrap() <= 32);
            assert!(
                HeuristicTokenEstimator::new().estimate(&serde_json::to_string(&value).unwrap())
                    <= 32
            );
        }
        Err(error) => assert!(
            error.to_string().contains("too small") || error.to_string().contains("at least"),
            "unexpected tiny-budget error: {error}"
        ),
    }
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn checkpoint_state_validation_limits_and_rejected_notes_field() {
    let dir = temp_dir("checkpoint-limits");
    let pool = fresh_pool(&dir).await;
    let (message_session, _token) =
        register_session(&pool, "sess-cp-limits", None, None, None).await;
    insert_msg(
        &pool,
        MsgSpec::new(
            "ev-cpl-1",
            &message_session.chat_id,
            1_700_000_000_000,
            "user",
            "message",
            "checkpoint limits message",
        ),
    )
    .await;
    let session = SessionRegistry::new(&pool)
        .get_session(&message_session.session_id)
        .await
        .unwrap()
        .unwrap();
    // `notes` is server-managed and must be rejected as agent input.
    assert!(
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session,
            "manual",
            None,
            Some(&json!({"notes": []})),
            &cfg(),
            None
        )
        .await
        .is_err()
    );
    // Overlong string, too many entries, oversized JSON.
    let long_task = "x".repeat(4_001);
    assert!(
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session,
            "manual",
            None,
            Some(&json!({"task": long_task})),
            &cfg(),
            None
        )
        .await
        .is_err()
    );
    let many: Vec<String> = (0..201).map(|i| format!("item{i}")).collect();
    assert!(
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session,
            "manual",
            None,
            Some(&json!({"plan": many})),
            &cfg(),
            None
        )
        .await
        .is_err()
    );
    let big_entries: Vec<String> = (0..20).map(|_| "y".repeat(3_500)).collect();
    assert!(
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session,
            "manual",
            None,
            Some(&json!({"decisions": big_entries})),
            &cfg(),
            None
        )
        .await
        .is_err()
    );
    let huge_state = json!({
        "decisions": (0..100).map(|i| format!("{i}-{}", "z".repeat(900))).collect::<Vec<_>>()
    });
    assert!(
        session_protocol::create_agent_checkpoint_with_context(
            &pool,
            &session,
            "manual",
            None,
            Some(&huge_state),
            &cfg(),
            None
        )
        .await
        .is_err()
    );
    // Valid state still works and plan is merged/present with source=agent.
    let outcome = session_protocol::create_agent_checkpoint_with_context(
        &pool,
        &session,
        "manual",
        Some("limits-ok"),
        Some(&json!({"task": "valid task", "plan": ["step one"]})),
        &cfg(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(outcome.state_json["plan"], json!(["step one"]));
    assert_eq!(outcome.state_json["sources"]["plan"], "agent");
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn budget_lower_boundary_and_project_brief_accounts_references() {
    let dir = temp_dir("budget-edges");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-budget", "Budget Project").await;
    let (session, token) =
        register_session(&pool, "sess-budget-edge", Some("proj-budget"), None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    for index in 0..6 {
        insert_msg(
            &pool,
            MsgSpec::new(
                &format!("ev-be-budget-{index}"),
                &session.chat_id,
                1_700_000_000_000 + index * 1000,
                "user",
                "message",
                &format!("boundary budget message {index} with words"),
            ),
        )
        .await;
    }
    for index in 0..15 {
        session_mcp::session_note(
            &pool,
            &scope,
            NoteInput {
                text: format!("budget note {index} for project references"),
                kind: "decision".into(),
                evidence_event_ids: None,
                supersedes: None,
                pinned: Some(true),
                created_by: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
    }
    let estimator = HeuristicTokenEstimator::new();
    let check_ok_or_error =
        |result: Result<Value, session_mcp::SessionMcpError>, budget: u32| match result {
            Ok(value) => {
                let est =
                    estimator.estimate(&serde_json::to_string(&value).unwrap_or_default()) as u64;
                assert!(est <= budget as u64, "est {est} > budget {budget}: {value}");
                let used = value["used_tokens"].as_u64().unwrap();
                assert_eq!(
                    used, est,
                    "used_tokens must be the actual response estimate"
                );
                assert!(used <= budget as u64);
            }
            Err(error) => {
                let message = error.to_string();
                assert!(
                    message.contains("too small") || message.contains("at least"),
                    "unexpected budget error for {budget}: {message}"
                );
            }
        };
    for budget in [32u32, 48, 64, 96, 128] {
        check_ok_or_error(
            session_mcp::session_recall(
                &pool,
                &scope,
                RecallRequest {
                    query: "boundary budget".into(),
                    budget_tokens: Some(budget),
                    ..Default::default()
                },
                &cfg(),
            )
            .await,
            budget,
        );
        check_ok_or_error(
            session_mcp::session_timeline(
                &pool,
                &scope,
                TimelineRequest {
                    budget_tokens: Some(budget),
                    ..Default::default()
                },
                &cfg(),
            )
            .await,
            budget,
        );
        check_ok_or_error(
            session_mcp::session_expand(
                &pool,
                &scope,
                ExpandRequest {
                    event_id: "ev-be-budget-0".into(),
                    before: Some(1),
                    after: Some(1),
                    budget_tokens: Some(budget),
                },
                &cfg(),
            )
            .await,
            budget,
        );
        check_ok_or_error(
            session_mcp::project_brief(&pool, Some(&scope), None, Some(budget), &cfg()).await,
            budget,
        );
        check_ok_or_error(
            session_mcp::session_brief(&pool, &scope, Some(budget), &cfg()).await,
            budget,
        );
    }
    let pb = session_mcp::project_brief(&pool, Some(&scope), None, Some(160), &cfg())
        .await
        .unwrap();
    let est = estimator.estimate(&serde_json::to_string(&pb).unwrap()) as u64;
    assert_eq!(pb["used_tokens"], est);
    assert!(est <= 160);
    assert!(est <= 160, "references must be counted in budget");
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ranking_salience_negative_positive_and_finite_handling() {
    let dir = temp_dir("ranking-salience");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-salience", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    let base = 1_700_000_000_000i64;
    for (event_id, role, kind, text, salience) in [
        ("ev-low", "tool", "tool_result", "salience_target low", -5.0),
        (
            "ev-high",
            "tool",
            "tool_result",
            "salience_target high",
            5.0,
        ),
        (
            "ev-null",
            "tool",
            "tool_result",
            "salience_target null",
            0.0,
        ),
        (
            "ev-decision",
            "assistant",
            "decision",
            "salience_target decision",
            0.95,
        ),
    ] {
        insert_msg(
            &pool,
            MsgSpec {
                event_id,
                chat_id: &session.chat_id,
                ts: base + 1000,
                role,
                kind,
                text,
                normalized: None,
                salience: Some(salience),
                token_count: Some(10),
                duplicate_of: None,
            },
        )
        .await;
    }
    let recall = session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "salience_target".into(),
            budget_tokens: Some(2000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let ids: Vec<String> = recall["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        ids.first().map(String::as_str),
        Some("ev-decision"),
        "ids={ids:?}"
    );
    let high_pos = ids.iter().position(|id| id == "ev-high").unwrap();
    let low_pos = ids.iter().position(|id| id == "ev-low").unwrap();
    assert!(high_pos < low_pos, "salience ordering wrong: {ids:?}");
    assert!(ids.iter().all(|id| !id.is_empty()));
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn latency_p95_smoke_and_budget_100_percent() {
    let dir = temp_dir("latency-smoke");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-latency-smoke", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let mut tx = sqlite.begin().await.unwrap();
    for index in 0..400u64 {
        let event_id = format!("ev-lat-{index}");
        let text = format!(
            "latency corpus message {index} about {}",
            if index % 20 == 0 {
                "budget recall decision target_unique_token"
            } else {
                "regular session content"
            }
        );
        let meta = json!({"role": if index % 2 == 0 {"user"} else {"assistant"}, "kind": if index % 20 == 0 {"decision"} else {"message"}});
        sqlx::query("INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES (?, ?, NULL, 'm.room.message', ?, ?, 'live', '{}')")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(NOW)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, is_edited, is_deleted, provenance, project_id, metadata, normalized_body, salience, token_count) VALUES (?, ?, NULL, ?, 'text', ?, FALSE, FALSE, 'tailer', NULL, ?, NULL, ?, ?)")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(&text)
            .bind(meta.to_string())
            .bind(if index % 20 == 0 { 0.95 } else { 0.6 })
            .bind(20i64)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();

    let mut latencies = Vec::new();
    for iteration in 0..20 {
        let budget = [300u32, 600, 1000, 1500][iteration % 4];
        let start = Instant::now();
        let recall = session_mcp::session_recall(
            &pool,
            &scope,
            RecallRequest {
                query: "target_unique_token decision".into(),
                budget_tokens: Some(budget),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        latencies.push(start.elapsed());
        assert!(
            recall["used_tokens"].as_u64().unwrap() <= budget as u64,
            "budget violated: {recall}"
        );
        let estimator = HeuristicTokenEstimator::new();
        assert!(estimator.estimate(&serde_json::to_string(&recall).unwrap()) <= budget as usize);
    }
    latencies.sort();
    let p95 = latencies[(latencies.len() * 95 / 100).min(latencies.len() - 1)];
    // Smoke test threshold (CI noise tolerant); strict <150ms bench is the
    // ignored `latency_p95_under_150ms_bench` below.
    assert!(p95 < Duration::from_millis(1000), "p95 smoke={p95:?}");

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "bench: 3000-message session corpus, p95 < 150ms (run explicitly)"]
async fn latency_p95_under_150ms_bench() {
    let dir = temp_dir("latency-bench");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-latency-bench", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let mut tx = sqlite.begin().await.unwrap();
    for index in 0..3000u64 {
        let event_id = format!("ev-bench-{index}");
        let text = format!(
            "bench corpus message {index} about {}",
            if index % 25 == 0 {
                "budget recall decision bench_unique_target"
            } else {
                "regular session content"
            }
        );
        let meta = json!({"role": if index % 2 == 0 {"user"} else {"assistant"}, "kind": if index % 25 == 0 {"decision"} else {"message"}});
        sqlx::query("INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES (?, ?, NULL, 'm.room.message', ?, ?, 'live', '{}')")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(NOW)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, is_edited, is_deleted, provenance, project_id, metadata, normalized_body, salience, token_count) VALUES (?, ?, NULL, ?, 'text', ?, FALSE, FALSE, 'tailer', NULL, ?, NULL, ?, ?)")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(&text)
            .bind(meta.to_string())
            .bind(if index % 25 == 0 { 0.95 } else { 0.6 })
            .bind(20i64)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    // Warm-up.
    session_mcp::session_recall(
        &pool,
        &scope,
        RecallRequest {
            query: "bench_unique_target".into(),
            budget_tokens: Some(1000),
            ..Default::default()
        },
        &cfg(),
    )
    .await
    .unwrap();
    let mut latencies = Vec::new();
    for _ in 0..40 {
        let start = Instant::now();
        let recall = session_mcp::session_recall(
            &pool,
            &scope,
            RecallRequest {
                query: "bench_unique_target decision".into(),
                budget_tokens: Some(1000),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        latencies.push(start.elapsed());
        assert!(recall["used_tokens"].as_u64().unwrap() <= 1000);
    }
    latencies.sort();
    let p95 = latencies[(latencies.len() * 95 / 100).min(latencies.len() - 1)];
    let p50 = latencies[latencies.len() / 2];
    eprintln!("session_recall latency bench (3000 msgs, 40 runs): p50={p50:?} p95={p95:?}");
    assert!(p95 < Duration::from_millis(150), "p95={p95:?} >= 150ms");

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "bench: 10k messages recall RAM delta (run explicitly)"]
async fn ten_k_messages_does_not_inflate_ram() {
    let dir = temp_dir("ram-bench");
    let pool = fresh_pool(&dir).await;
    let (session, token) = register_session(&pool, "sess-ram-bench", None, None, None).await;
    let scope = scope_for_token(&pool, &token).await;
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let mut tx = sqlite.begin().await.unwrap();
    for index in 0..10_000u64 {
        let event_id = format!("ev-ram-{index}");
        let text = format!(
            "ram corpus message {index} {}",
            if index % 100 == 0 {
                "ram_unique_target decision"
            } else {
                "regular content"
            }
        );
        let meta =
            json!({"role": "user", "kind": if index % 100 == 0 {"decision"} else {"message"}});
        sqlx::query("INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES (?, ?, NULL, 'm.room.message', ?, ?, 'live', '{}')")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(NOW)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, is_edited, is_deleted, provenance, project_id, metadata, normalized_body, salience, token_count) VALUES (?, ?, NULL, ?, 'text', ?, FALSE, FALSE, 'tailer', NULL, ?, ?, ?, ?)")
            .bind(&event_id)
            .bind(&session.chat_id)
            .bind(1_700_000_000_000i64 + (index as i64) * 1000)
            .bind(&text)
            .bind(meta.to_string())
            .bind(&text)
            .bind(if index % 100 == 0 { 0.95 } else { 0.6 })
            .bind(20i64)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let rss_kb = || -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|text| {
                text.lines()
                    .find(|line| line.starts_with("VmRSS:"))
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .unwrap_or(0)
    };
    let before = rss_kb();
    for _ in 0..10 {
        let recall = session_mcp::session_recall(
            &pool,
            &scope,
            RecallRequest {
                query: "ram_unique_target".into(),
                budget_tokens: Some(1000),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        assert!(recall["used_tokens"].as_u64().unwrap() <= 1000);
    }
    let after = rss_kb();
    eprintln!(
        "10k recall RSS before={before}KB after={after}KB delta={}KB",
        after.saturating_sub(before)
    );
    assert!(
        after.saturating_sub(before) < 128 * 1024,
        "RSS growth too large: {before} -> {after}"
    );
    let _ = token;
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}
