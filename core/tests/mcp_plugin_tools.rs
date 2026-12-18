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
    assert_eq!(names.len(), 24); // 23 core tools (incl. semantic_search + session_*/project_*) + demo plugin tool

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

fn write_plugin(
    root: &Path,
    name: &str,
    version: &str,
    tool_name: &str,
    sql: &str,
    params_yaml: &str,
) -> PathBuf {
    let plugin = root.join(name);
    std::fs::create_dir_all(plugin.join("migrations")).unwrap();
    std::fs::create_dir_all(plugin.join("mcp")).unwrap();
    std::fs::create_dir_all(plugin.join("preprocessors/hook")).unwrap();
    std::fs::write(
        plugin.join("manifest.yaml"),
        format!(
            "name: {name}\nversion: {version}\ndescription: test plugin\ncore_version: \">=0.1.0, <2.0.0\"\ntables: [{name}_items]\nhooks:\n  - event: message.created\n    phase: post_commit\n    on_error: continue\n    handler: preprocessors/hook/message.yaml\nmcp_tools:\n  - name: {tool_name}\n    handler: mcp/list.yaml\n"
        ),
    )
    .unwrap();
    std::fs::write(
        plugin.join("preprocessors/hook/message.yaml"),
        "preprocessor: summarize\n",
    )
    .unwrap();
    std::fs::write(
        plugin.join("migrations/install.sql"),
        format!("CREATE TABLE {name}_items(id TEXT PRIMARY KEY);"),
    )
    .unwrap();
    std::fs::write(
        plugin.join("mcp/list.yaml"),
        format!(
            "name: {tool_name}\ndescription: List items\nsql: |\n  {sql}\nparams:\n{params_yaml}response:\n  type: array\n"
        ),
    )
    .unwrap();
    plugin
}

fn tool_sql(table: &str) -> String {
    format!("SELECT id FROM {table} ORDER BY id LIMIT :limit")
}

fn preprocessor_plugins(hooks: &HookEngine) -> Vec<String> {
    let mut plugins: Vec<_> = hooks
        .preprocessor_bindings()
        .into_iter()
        .map(|binding| binding.registration.plugin)
        .collect();
    plugins.sort();
    plugins
}

async fn sqlite_scalar(pool: &DbPool, sql: &str) -> i64 {
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar::<_, i64>(sql)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        _ => unreachable!("test uses SQLite"),
    }
}

async fn plugin_version(pool: &DbPool, name: &str) -> (String, i64, bool) {
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_as::<_, (String, i64, bool)>(
            "SELECT version, schema_version, enabled FROM core_plugins WHERE name = ?",
        )
        .bind(name)
        .fetch_one(sqlite)
        .await
        .unwrap(),
        _ => unreachable!("test uses SQLite"),
    }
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

    // LIMIT must bind the named :limit placeholder itself, not another
    // placeholder that is only clamped/validated elsewhere in the template.
    let other_param = "  other:\n    type: integer\n";
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id, :limit AS unused FROM bad_tool_items LIMIT :other",
            &format!("{limit_param}{other_param}"),
        ),
    );
    let error = load_manifest(&plugin).expect_err("LIMIT :other bypass must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains("LIMIT :limit") && error.to_string().contains(":limit"),
        "error must explain exact LIMIT placeholder requirement: {error}"
    );

    // Expressions in LIMIT are rejected even if they mention :limit.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items LIMIT :limit + :other",
            &format!("{limit_param}{other_param}"),
        ),
    );
    let error = load_manifest(&plugin).expect_err("LIMIT expression must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );

    // LIMIT without declared max is rejected.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items LIMIT :limit",
            "  limit:\n    type: integer\n",
        ),
    );
    let error = load_manifest(&plugin).expect_err("limit without max must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );
    assert!(error.to_string().contains("max"), "error: {error}");

    // LIMIT max above the engine ceiling is rejected.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items LIMIT :limit",
            "  limit:\n    type: integer\n    max: 100000\n",
        ),
    );
    let error = load_manifest(&plugin).expect_err("oversized limit max must be rejected");
    assert!(
        matches!(error, PluginError::InvalidSchema { .. }),
        "unexpected error: {error}"
    );
    assert!(error.to_string().contains("max"), "error: {error}");

    // limit must be integer, not string/boolean.
    let plugin = write_bad_plugin(
        &root,
        &tool_template(
            "SELECT id FROM bad_tool_items LIMIT :limit",
            "  limit:\n    type: string\n    max: 10\n",
        ),
    );
    let error = load_manifest(&plugin).expect_err("non-integer limit must be rejected");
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

#[tokio::test]
async fn limit_min_max_default_required_and_clamping_semantics() {
    let root = temp_dir("limit-semantics");
    let pool = fresh_pool(&root).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let loader = PluginLoader::new(pool.clone(), Some(hooks)).with_tool_registry(registry.clone());
    let config = AppConfig::default();
    let limit_params = "  limit:\n    type: integer\n    min: 2\n    max: 4\n    default: 3\n";

    let bounded_dir = write_plugin(
        &root,
        "limit_demo",
        "1.0.0",
        "list_items",
        &tool_sql("limit_demo_items"),
        limit_params,
    );
    let bounded = load_manifest(&bounded_dir).unwrap();
    loader.install(&bounded, &config).await.unwrap();
    pool.execute("INSERT INTO limit_demo_items(id) VALUES ('1'),('2'),('3'),('4'),('5'),('6')")
        .await
        .unwrap();

    let tool = registry.find("list_items").unwrap();
    let schema = tool.input_schema();
    assert_eq!(schema["properties"]["limit"]["minimum"], 2);
    assert_eq!(schema["properties"]["limit"]["maximum"], 4);
    assert_eq!(schema["properties"]["limit"]["default"], 3);
    assert!(
        !schema["required"]
            .as_array()
            .unwrap()
            .contains(&json!("limit"))
    );

    let default_rows = registry
        .execute("list_items", &pool, &json!({}))
        .await
        .unwrap();
    assert_eq!(default_rows.as_array().unwrap().len(), 3);
    let min_rows = registry
        .execute("list_items", &pool, &json!({"limit": 2}))
        .await
        .unwrap();
    assert_eq!(min_rows.as_array().unwrap().len(), 2);
    // Explicit > max is a safe ceiling: clamped, not an error.
    let clamped_rows = registry
        .execute("list_items", &pool, &json!({"limit": 999}))
        .await
        .unwrap();
    assert_eq!(clamped_rows.as_array().unwrap().len(), 4);
    // Explicit < declared min violates the input schema and must error.
    let below_min = registry
        .execute("list_items", &pool, &json!({"limit": 1}))
        .await
        .unwrap_err();
    assert!(
        matches!(
            below_min,
            se_memory_core::plugin_api::ApiError::InvalidParams(_)
        ) && below_min.to_string().contains(">= 2"),
        "unexpected error: {below_min}"
    );
    assert!(
        registry
            .execute("list_items", &pool, &json!({"limit": "x"}))
            .await
            .is_err()
    );

    // `required: true` without default rejects missing limit and advertises it
    // in inputSchema.required.
    let required_dir = write_plugin(
        &root,
        "required_demo",
        "1.0.0",
        "req_items",
        &tool_sql("required_demo_items"),
        "  limit:\n    type: integer\n    required: true\n    max: 3\n",
    );
    let required = load_manifest(&required_dir).unwrap();
    loader.install(&required, &config).await.unwrap();
    pool.execute("INSERT INTO required_demo_items(id) VALUES ('1'),('2'),('3'),('4')")
        .await
        .unwrap();
    let required_tool = registry.find("req_items").unwrap();
    let required_schema = required_tool.input_schema();
    assert!(
        required_schema["required"]
            .as_array()
            .unwrap()
            .contains(&json!("limit"))
    );
    assert!(
        registry
            .execute("req_items", &pool, &json!({}))
            .await
            .unwrap_err()
            .to_string()
            .contains("missing required parameter 'limit'")
    );
    let rows = registry
        .execute("req_items", &pool, &json!({"limit": 2}))
        .await
        .unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 2);
    let clamped = registry
        .execute("req_items", &pool, &json!({"limit": 99}))
        .await
        .unwrap();
    assert_eq!(clamped.as_array().unwrap().len(), 3);
    assert!(
        registry
            .execute("req_items", &pool, &json!({"limit": 0}))
            .await
            .is_err()
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn core_tool_name_is_rejected_at_load_and_validate() {
    let root = temp_dir("core-clash");
    let plugin = write_plugin(
        &root,
        "coreclash",
        "1.0.0",
        "get_messages",
        &tool_sql("coreclash_items"),
        "  limit:\n    type: integer\n    max: 5\n",
    );
    let error = load_manifest(&plugin).expect_err("core tool name must be rejected");
    assert!(
        matches!(
            &error,
            PluginError::DuplicateMcpTool { plugin, tool }
                if plugin == "coreclash" && tool == "get_messages"
        ),
        "unexpected error: {error}"
    );
    let manifest_tools = vec![se_memory_core::plugins::ManifestMcpTool {
        name: "get_messages".into(),
        handler: "mcp/list.yaml".into(),
    }];
    let validate_error = se_memory_core::plugin_tools::validate_plugin_tools(
        "coreclash",
        &["coreclash_items".to_string()],
        &manifest_tools,
        &plugin,
    )
    .expect_err("validate_plugin_tools must reject core tool name");
    assert!(
        matches!(validate_error, PluginError::DuplicateMcpTool { .. }),
        "unexpected error: {validate_error}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn duplicate_tool_install_is_rejected_before_ddl_and_hooks() {
    let root = temp_dir("dup-install");
    let pool = fresh_pool(&root).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let loader =
        PluginLoader::new(pool.clone(), Some(hooks.clone())).with_tool_registry(registry.clone());
    let config = AppConfig::default();
    let limit_params = "  limit:\n    type: integer\n    max: 5\n";

    let dir_a = write_plugin(
        &root,
        "dup_a",
        "1.0.0",
        "shared_tool",
        &tool_sql("dup_a_items"),
        limit_params,
    );
    let dir_b = write_plugin(
        &root,
        "dup_b",
        "1.0.0",
        "shared_tool",
        &tool_sql("dup_b_items"),
        limit_params,
    );
    let desc_a = load_manifest(&dir_a).unwrap();
    let desc_b = load_manifest(&dir_b).unwrap();
    loader.install(&desc_a, &config).await.unwrap();
    assert_eq!(registry.find("shared_tool").unwrap().plugin(), "dup_a");
    assert_eq!(preprocessor_plugins(&hooks), vec!["dup_a"]);

    let error = loader
        .install(&desc_b, &config)
        .await
        .expect_err("second plugin with same tool must fail");
    assert!(
        matches!(
            &error,
            PluginError::DuplicateMcpTool { plugin, tool }
                if plugin == "dup_b" && tool == "shared_tool"
        ),
        "unexpected error: {error}"
    );
    let plugins: Vec<_> = loader
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.name)
        .collect();
    assert_eq!(plugins, vec!["dup_a".to_string()]);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_plugins WHERE name = 'dup_b'"
        )
        .await,
        0
    );
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='dup_b_items'"
        )
        .await,
        0
    );
    assert_eq!(registry.tools().len(), 1);
    assert_eq!(registry.find("shared_tool").unwrap().plugin(), "dup_a");
    assert_eq!(preprocessor_plugins(&hooks), vec!["dup_a"]);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn duplicate_tool_enable_is_rejected_without_enabling_or_hooks() {
    let root = temp_dir("dup-enable");
    let pool = fresh_pool(&root).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let loader =
        PluginLoader::new(pool.clone(), Some(hooks.clone())).with_tool_registry(registry.clone());
    let config = AppConfig::default();
    let limit_params = "  limit:\n    type: integer\n    max: 5\n";

    let dir_a = write_plugin(
        &root,
        "enable_a",
        "1.0.0",
        "shared_tool",
        &tool_sql("enable_a_items"),
        limit_params,
    );
    let dir_b = write_plugin(
        &root,
        "enable_b",
        "1.0.0",
        "shared_tool",
        &tool_sql("enable_b_items"),
        limit_params,
    );
    let desc_a = load_manifest(&dir_a).unwrap();
    let desc_b = load_manifest(&dir_b).unwrap();
    loader.install(&desc_a, &config).await.unwrap();
    loader.disable("enable_a").await.unwrap();
    assert!(!registry.contains("shared_tool"));
    assert!(!loader.mcp_tools().contains_key("enable_a"));
    loader.install(&desc_b, &config).await.unwrap();
    assert_eq!(registry.find("shared_tool").unwrap().plugin(), "enable_b");
    assert_eq!(preprocessor_plugins(&hooks), vec!["enable_b"]);

    let error = loader
        .enable(&desc_a, &config)
        .await
        .expect_err("enable with duplicate tool must fail");
    assert!(
        matches!(
            &error,
            PluginError::DuplicateMcpTool { plugin, tool }
                if plugin == "enable_a" && tool == "shared_tool"
        ),
        "unexpected error: {error}"
    );
    assert!(!plugin_version(&pool, "enable_a").await.2);
    assert!(plugin_version(&pool, "enable_b").await.2);
    assert_eq!(registry.find("shared_tool").unwrap().plugin(), "enable_b");
    assert_eq!(registry.tools().len(), 1);
    assert_eq!(preprocessor_plugins(&hooks), vec!["enable_b"]);
    assert!(!loader.mcp_tools().contains_key("enable_a"));

    pool.close().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn upgrade_tool_conflict_preserves_old_plugin_and_success_replaces_tool() {
    let root = temp_dir("upgrade-tools");
    let pool = fresh_pool(&root).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let loader =
        PluginLoader::new(pool.clone(), Some(hooks.clone())).with_tool_registry(registry.clone());
    let config = AppConfig::default();
    let limit_params = "  limit:\n    type: integer\n    max: 5\n";

    let dir_a = write_plugin(
        &root,
        "plug_a",
        "1.0.0",
        "tool_a",
        &tool_sql("plug_a_items"),
        limit_params,
    );
    let dir_b = write_plugin(
        &root,
        "plug_b",
        "1.0.0",
        "tool_b",
        &tool_sql("plug_b_items"),
        limit_params,
    );
    let desc_a = load_manifest(&dir_a).unwrap();
    let desc_b = load_manifest(&dir_b).unwrap();
    loader.install(&desc_a, &config).await.unwrap();
    loader.install(&desc_b, &config).await.unwrap();
    assert_eq!(registry.find("tool_a").unwrap().plugin(), "plug_a");
    assert_eq!(registry.find("tool_b").unwrap().plugin(), "plug_b");
    assert_eq!(preprocessor_plugins(&hooks), vec!["plug_a", "plug_b"]);

    // Conflict: upgrade plug_a to a tool name already owned by plug_b. Must
    // fail before applying 002.sql or touching version/hooks/registry.
    let dir_a_conflict = write_plugin(
        &root,
        "plug_a",
        "1.1.0",
        "tool_b",
        &tool_sql("plug_a_items"),
        limit_params,
    );
    std::fs::create_dir_all(dir_a_conflict.join("migrations/upgrades")).unwrap();
    std::fs::write(
        dir_a_conflict.join("migrations/upgrades/002.sql"),
        "ALTER TABLE plug_a_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let conflict_desc = load_manifest(&dir_a_conflict).unwrap();
    let error = loader
        .upgrade(&conflict_desc, &config)
        .await
        .expect_err("upgrade tool conflict must fail");
    assert!(
        matches!(
            &error,
            PluginError::DuplicateMcpTool { plugin, tool }
                if plugin == "plug_a" && tool == "tool_b"
        ),
        "unexpected error: {error}"
    );
    let (version, schema_version, enabled) = plugin_version(&pool, "plug_a").await;
    assert_eq!(version, "1.0.0");
    assert_eq!(schema_version, 1);
    assert!(enabled);
    assert_eq!(
        sqlite_scalar(
            &pool,
            "SELECT COUNT(*) FROM core_plugin_migrations WHERE plugin = 'plug_a'"
        )
        .await,
        1
    );
    assert_eq!(registry.find("tool_a").unwrap().plugin(), "plug_a");
    assert_eq!(registry.find("tool_b").unwrap().plugin(), "plug_b");
    assert_eq!(registry.tools().len(), 2);
    assert_eq!(preprocessor_plugins(&hooks), vec!["plug_a", "plug_b"]);

    // Successful upgrade replaces plug_a's old tool, applies 002.sql and keeps
    // plug_b and hook registrations intact.
    let dir_a_success = write_plugin(
        &root,
        "plug_a",
        "1.2.0",
        "tool_a2",
        &tool_sql("plug_a_items"),
        limit_params,
    );
    std::fs::create_dir_all(dir_a_success.join("migrations/upgrades")).unwrap();
    std::fs::write(
        dir_a_success.join("migrations/upgrades/002.sql"),
        "ALTER TABLE plug_a_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let success_desc = load_manifest(&dir_a_success).unwrap();
    let info = loader.upgrade(&success_desc, &config).await.unwrap();
    assert_eq!(info.version, "1.2.0");
    assert_eq!(info.schema_version, 2);
    let (version, schema_version, enabled) = plugin_version(&pool, "plug_a").await;
    assert_eq!(version, "1.2.0");
    assert_eq!(schema_version, 2);
    assert!(enabled);
    assert!(registry.contains("tool_a2"));
    assert!(!registry.contains("tool_a"));
    assert_eq!(registry.find("tool_a2").unwrap().plugin(), "plug_a");
    assert_eq!(registry.find("tool_b").unwrap().plugin(), "plug_b");
    assert_eq!(preprocessor_plugins(&hooks), vec!["plug_a", "plug_b"]);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&root);
}
