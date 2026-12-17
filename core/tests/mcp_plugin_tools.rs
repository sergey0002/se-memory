#![cfg(feature = "mcp")]

//! Acceptance tests for task 16 declarative plugin MCP tools:
//! `mcp_tools` manifest registration, `tools/list` visibility, execution via
//! the task-10 template engine, unload on disable/uninstall and schema-load
//! rejection of value interpolation / unsafe templates.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::builtin_plugins::register_builtin_plugins;
use se_memory_core::config::{AppConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::HookEngine;
use se_memory_core::mcp::http::router_with_registry;
use se_memory_core::new_ulid;
use se_memory_core::plugin_tools::PluginToolRegistry;
use se_memory_core::plugins::{PluginError, PluginLoader, load_manifest};
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "plugin-tools-test-token";

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-plugin-tools-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create plugin tools temp dir");
    dir
}

fn repo_demo_plugin_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("plugins")
        .join("demo_echo")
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

async fn read_jsonrpc_response(response: axum::response::Response) -> (StatusCode, Value) {
    let status = response.status();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    if content_type.starts_with("application/json") {
        let value = serde_json::from_slice(&bytes).expect("valid JSON body");
        (status, value)
    } else {
        let text = String::from_utf8(bytes.to_vec()).expect("UTF-8 SSE body");
        let data = text
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(str::trim)
            .find(|line| !line.is_empty() && line.starts_with('{'))
            .unwrap_or_else(|| {
                panic!("SSE contains JSON data line: content_type={content_type} body={text}")
            });
        let value = serde_json::from_str(data).expect("valid JSON in SSE data");
        (status, value)
    }
}

fn mcp_request(body: &Value, session_id: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("http://127.0.0.1/mcp")
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("authorization", format!("Bearer {TOKEN}"));
    if let Some(session_id) = session_id {
        builder = builder.header("mcp-session-id", session_id);
    }
    builder
        .body(Body::from(body.to_string()))
        .expect("build request")
}

async fn post_rpc(app: &Router, body: &Value, session_id: Option<&str>) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(mcp_request(body, session_id))
        .await
        .unwrap();
    read_jsonrpc_response(response).await
}

async fn initialize(app: &Router) -> Option<String> {
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "plugin-tools-test", "version": "0.1.0"}
        }
    });
    let response = app
        .clone()
        .oneshot(mcp_request(&initialize, None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let session_id = response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let (_, body) = read_jsonrpc_response(response).await;
    assert_eq!(body["result"]["serverInfo"]["name"], "se-memory");
    let ack = app
        .clone()
        .oneshot(mcp_request(
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    assert!(ack.status().is_success());
    session_id
}

async fn list_tool_names(app: &Router, session_id: Option<&str>) -> Vec<String> {
    let (status, body) = post_rpc(
        app,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        session_id,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut names: Vec<_> = body["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

async fn call_tool(
    app: &Router,
    session_id: Option<&str>,
    id: i64,
    name: &str,
    arguments: Value,
) -> Value {
    let (status, body) = post_rpc(
        app,
        &json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        }),
        session_id,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    body
}

#[tokio::test]
async fn demo_plugin_tool_is_listed_works_and_unloads_on_disable_and_uninstall() {
    let dir = temp_dir("demo");
    let pool = fresh_pool(&dir).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let mut loader =
        PluginLoader::new(pool.clone(), Some(hooks)).with_tool_registry(registry.clone());
    register_builtin_plugins(&mut loader);
    let mut config = AppConfig::default();
    config.builtin_plugins.push("demo_echo".into());
    let descriptor = load_manifest(&repo_demo_plugin_dir()).expect("load demo_echo manifest");
    loader
        .install(&descriptor, &config)
        .await
        .expect("install demo_echo with declarative MCP tool");

    assert_eq!(
        loader.mcp_tools()["demo_echo"][0].name,
        "demo_echo_get_seen"
    );
    assert!(registry.contains("demo_echo_get_seen"));
    let compiled = registry.find("demo_echo_get_seen").unwrap();
    assert_eq!(compiled.plugin(), "demo_echo");
    assert!(compiled.input_schema()["properties"]["limit"]["maximum"] == 100);

    // Populate the plugin's own table directly; the declarative tool only
    // reads its manifest-whitelisted table.
    pool.execute(
        "INSERT INTO demo_echo_seen_messages (event_id, chat_id, text_prefix, created_at) VALUES \
         ('ev-1', '!room:example.org', 'hello one', '2026-12-17T00:00:00Z'), \
         ('ev-2', '!room:example.org', 'hello two', '2026-12-17T00:01:00Z'), \
         ('ev-3', '!other:example.org', 'other chat', '2026-12-17T00:02:00Z')",
    )
    .await
    .unwrap();

    let app = router_with_registry(Arc::new(pool.clone()), TOKEN, registry.clone());
    let session = initialize(&app).await;

    let names = list_tool_names(&app, session.as_deref()).await;
    assert!(names.contains(&"demo_echo_get_seen".to_string()));
    assert!(names.contains(&"get_project_stats".to_string()));
    assert_eq!(names.len(), 12); // 11 core tools + demo plugin tool

    // Plugin tool metadata: read-only hints, description, bounded input schema.
    let (_, list_body) = post_rpc(
        &app,
        &json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}),
        session.as_deref(),
    )
    .await;
    let demo_tool = list_body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "demo_echo_get_seen")
        .expect("demo tool listed");
    assert_eq!(demo_tool["annotations"]["readOnlyHint"], true);
    assert_eq!(demo_tool["annotations"]["destructiveHint"], false);
    assert!(!demo_tool["description"].as_str().unwrap().is_empty());
    assert_eq!(
        demo_tool["inputSchema"]["properties"]["limit"]["maximum"],
        100
    );

    let result = call_tool(
        &app,
        session.as_deref(),
        4,
        "demo_echo_get_seen",
        json!({"chat_id": "!room:example.org", "limit": 10}),
    )
    .await;
    assert_eq!(result["result"]["isError"], false);
    let text = result["result"]["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains('\n'));
    let rows: Value = serde_json::from_str(text).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["event_id"], "ev-2");
    assert_eq!(rows[0]["text_prefix"], "hello two");
    assert_eq!(rows[1]["event_id"], "ev-1");

    // Limit is honored and clamped (not an error) for oversized values.
    let limited = call_tool(
        &app,
        session.as_deref(),
        5,
        "demo_echo_get_seen",
        json!({"limit": 1}),
    )
    .await;
    let limited_rows: Value =
        serde_json::from_str(limited["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(limited_rows.as_array().unwrap().len(), 1);
    let clamped = call_tool(
        &app,
        session.as_deref(),
        6,
        "demo_echo_get_seen",
        json!({"limit": 999}),
    )
    .await;
    assert_eq!(clamped["result"]["isError"], false);
    let clamped_rows: Value =
        serde_json::from_str(clamped["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(clamped_rows.as_array().unwrap().len(), 3);

    // Unknown/invalid params surface as tool errors, not panics.
    let bad = call_tool(
        &app,
        session.as_deref(),
        7,
        "demo_echo_get_seen",
        json!({"chat_id": 42, "limit": 5}),
    )
    .await;
    assert!(
        bad["result"]["isError"] == true || bad.get("error").is_some(),
        "bad params response: {bad}"
    );

    // Disable removes the tool from tools/list and calls immediately.
    loader.disable("demo_echo").await.unwrap();
    assert!(!registry.contains("demo_echo_get_seen"));
    let names_after_disable = list_tool_names(&app, session.as_deref()).await;
    assert!(!names_after_disable.contains(&"demo_echo_get_seen".to_string()));
    let disabled_call = call_tool(
        &app,
        session.as_deref(),
        8,
        "demo_echo_get_seen",
        json!({"limit": 5}),
    )
    .await;
    assert!(
        disabled_call["result"]["isError"] == true || disabled_call.get("error").is_some(),
        "disabled tool call must fail: {disabled_call}"
    );

    // Enable restores it; uninstall removes it again.
    loader.enable(&descriptor, &config).await.unwrap();
    assert!(
        list_tool_names(&app, session.as_deref())
            .await
            .contains(&"demo_echo_get_seen".to_string())
    );
    loader.uninstall(&descriptor, true).await.unwrap();
    assert!(!registry.contains("demo_echo_get_seen"));
    assert!(
        !list_tool_names(&app, session.as_deref())
            .await
            .contains(&"demo_echo_get_seen".to_string())
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

fn write_bad_plugin(dir: &Path, tool_yaml: &str) -> PathBuf {
    let plugin = dir.join("bad_tool");
    std::fs::create_dir_all(plugin.join("migrations")).unwrap();
    std::fs::create_dir_all(plugin.join("mcp")).unwrap();
    std::fs::write(
        plugin.join("manifest.yaml"),
        "name: bad_tool\nversion: 1.0.0\ndescription: bad tool fixture\ncore_version: \">=0.1.0, <2.0.0\"\nkind: declarative\ntables: [bad_tool_items]\nmcp_tools:\n  - name: list_items\n    handler: mcp/list.yaml\n",
    )
    .unwrap();
    std::fs::write(
        plugin.join("migrations/install.sql"),
        "CREATE TABLE bad_tool_items(id TEXT PRIMARY KEY);",
    )
    .unwrap();
    std::fs::write(plugin.join("mcp/list.yaml"), tool_yaml).unwrap();
    plugin
}

#[test]
fn invalid_mcp_tool_templates_are_rejected_at_schema_load() {
    let root = temp_dir("invalid");
    let tool_template = |sql: &str, params: &str| {
        format!(
            "name: list_items\ndescription: Bad template\nsql: |\n  {sql}\nparams:\n{params}response:\n  type: array\n"
        )
    };
    let limit_param = "  limit:\n    type: integer\n    max: 10\n";

    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items WHERE id = '${id}' LIMIT :limit",
            &format!("  id:\n    type: string\n{limit_param}"),
        ),
    );
    let error = load_manifest(&plugin).expect_err("interpolation must be rejected");
    assert!(
        matches!(&error, PluginError::InvalidSchema { plugin, .. } if plugin == "bad_tool"),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains("interpolation") || error.to_string().contains("SQL"),
        "error must explain interpolation rejection: {error}"
    );

    // Missing mandatory bounded limit parameter.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items LIMIT 10",
            "  id:\n    type: string\n",
        ),
    );
    let error = load_manifest(&plugin).expect_err("missing limit must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );
    assert!(error.to_string().contains("limit"), "error: {error}");

    // Hard-coded LIMIT without binding :limit.
    let plugin = write_bad_plugin(
        &root,
        &tool_template("SELECT id FROM bad_tool_items LIMIT 10", limit_param),
    );
    let error = load_manifest(&plugin).expect_err("literal LIMIT must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );

    // Table outside the manifest whitelist / core read-only scope.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM foreign_secret_table LIMIT :limit",
            limit_param,
        ),
    );
    let error = load_manifest(&plugin).expect_err("foreign table must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains("not allowed") || error.to_string().contains("invalid"),
        "error: {error}"
    );

    // Positional placeholder is not part of the named-placeholder contract.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items WHERE id = ? LIMIT :limit",
            &format!("  id:\n    type: string\n{limit_param}"),
        ),
    );
    let error = load_manifest(&plugin).expect_err("positional placeholder must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );

    let _ = std::fs::remove_dir_all(&root);
}
