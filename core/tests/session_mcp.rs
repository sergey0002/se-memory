#![cfg(feature = "mcp")]
//! Task 20 acceptance tests: session MCP tools, deterministic brief, notes,
//! checkpoints, status/gaps, budgeted recall/timeline/expand, scope isolation,
//! ranking/diversity, summary_nodes and measurable §9 criteria.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::config::{AppConfig, NormalizationConfig, SessionToolsConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::mcp::http::router;
use se_memory_core::new_ulid;
use se_memory_core::repo::{Event, Message, Repository};
use se_memory_core::session_mcp::{
    self, ExpandRequest, MIN_BUDGET_TOKENS, NoteInput, RecallRequest, TimelineRequest,
};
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
    tokio::time::sleep(Duration::from_millis(5)).await;
    let compaction_at = chrono::Utc::now().to_rfc3339();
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
    // Default scope for a subagent is subtree (parent allowed).
    let default_child =
        call_tool_value(&pool, &token_c, "session_recall", json!({"query": "zebra"})).await;
    assert_eq!(default_child["scope"], "subtree");
    assert!(default_child.to_string().contains("SECRET_ALPHA_ONLY"));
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
#[tokio::test]
async fn summary_ai_path_enqueues_via_ai_queue_and_disabled_ai_errors() {
    use se_memory_core::ai::AiClient;
    use se_memory_core::ai_queue::AiQueue;
    use se_memory_core::plugins::load_manifest;

    let dir = temp_dir("summary-ai");
    let pool = fresh_pool(&dir).await;
    let (session, _token) = register_session(&pool, "sess-sum-ai", None, None, None).await;
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    let key_env = "SE_MEMORY_TEST_SESSION_MCP_AI_KEY";
    config.ai.api_key_env = Some(key_env.to_string());
    let client = AiClient::from_config(&config.ai, &|name| {
        (name == key_env).then(|| "sk-test-session-mcp".to_string())
    })
    .unwrap();
    assert!(client.is_enabled());
    let queue = AiQueue::from_config(pool.clone(), &config, Some(client), None);
    let plugin_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("plugins")
        .join("ai_summarizer");
    let descriptor = load_manifest(&plugin_root).unwrap();
    let outcome = session_mcp::enqueue_ai_summary(
        &queue,
        &descriptor,
        "summarize",
        &se_memory_core::sessions::SessionRegistry::new(&pool)
            .get_session(&session.session_id)
            .await
            .unwrap()
            .unwrap(),
        json!({
            "batch": [{"event_id": "ev-1", "text": "summarize this"}],
            "message": {"event_id": "ev-1", "text": "summarize this"},
            "chat": {"chat_id": session.chat_id},
            "project": null
        }),
    )
    .await
    .unwrap();
    assert!(!outcome.task_id.is_empty());
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite")
    };
    let (plugin, preprocessor, status): (String, String, String) =
        sqlx::query_as("SELECT plugin, preprocessor, status FROM core_ai_tasks WHERE task_id = ?")
            .bind(&outcome.task_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(plugin, "ai_summarizer");
    assert_eq!(preprocessor, "summarize");
    assert_eq!(status, "pending");

    // Disabled AI queue refuses enqueue gracefully (deterministic path remains).
    let mut disabled_config = config.clone();
    disabled_config.ai.enabled = false;
    let disabled_client = AiClient::from_config(&disabled_config.ai, &|_| None).unwrap();
    let disabled_queue =
        AiQueue::from_config(pool.clone(), &disabled_config, Some(disabled_client), None);
    let disabled = session_mcp::enqueue_ai_summary(
        &disabled_queue,
        &descriptor,
        "summarize",
        &se_memory_core::sessions::SessionRegistry::new(&pool)
            .get_session(&session.session_id)
            .await
            .unwrap()
            .unwrap(),
        json!({"batch": [{"event_id": "ev-1"}]}),
    )
    .await;
    assert!(disabled.is_err());

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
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
        let task = format!("Task{case}: recover the session recall budget invariant");
        let decision = format!("Decision{case}: keep snippets short and expand explicitly");
        let task_id = format!("ev-r-{case}-task");
        let decision_id = format!("ev-r-{case}-decision");
        insert_msg(
            &pool,
            MsgSpec::new(
                &task_id,
                &session.chat_id,
                1_700_000_000_000,
                "user",
                "message",
                &task,
            ),
        )
        .await;
        insert_msg(
            &pool,
            MsgSpec::new(
                &decision_id,
                &session.chat_id,
                1_700_000_001_000,
                "assistant",
                "decision",
                &decision,
            ),
        )
        .await;
        // Pre-compact state stored as a pinned note (deterministic source).
        session_mcp::session_note(
            &pool,
            &scope,
            NoteInput {
                text: decision.clone(),
                kind: "decision".into(),
                evidence_event_ids: Some(vec![decision_id.clone()]),
                supersedes: None,
                pinned: Some(true),
                created_by: None,
            },
            &cfg(),
        )
        .await
        .unwrap();
        // Simulate compaction and deterministic rebuild.
        insert_compaction(
            &pool,
            &session.session_id,
            &new_ulid(),
            Some(&decision_id),
            Some(&decision_id),
            &format!("compacted summary {case}"),
            "2026-12-18T01:00:00Z",
        )
        .await;
        se_memory_core::session_protocol::rebuild_session_state(&pool, &session.session_id, None)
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
                query: task.clone(),
                budget_tokens: Some(1500),
                ..Default::default()
            },
            &cfg(),
        )
        .await
        .unwrap();
        let recall_text = recall.to_string();
        let task_recovered = brief_text.contains(&format!("Task{case}"))
            || recall_text.contains(&format!("Task{case}"));
        let decision_recovered = brief_text.contains(&decision)
            || recall_text.contains(&decision)
            || recall_text.contains(&decision_id);
        if task_recovered && decision_recovered {
            recovered += 1;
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
