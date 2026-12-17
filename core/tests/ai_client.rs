#![cfg(feature = "ai")]

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::any;
use axum::{Json, Router};
use se_memory_core::ai::{
    AiClient, AiError, AiRequest, AiScope, PromptContext, load_preprocessor_prompt,
    parse_model_content, prepare_request, render_prompt, resolve_ai_settings, strip_json_fences,
};
use se_memory_core::config::{AiConfig, AppConfig, JsonMode};
use se_memory_core::plugins::{PluginDescriptor, load_manifest};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tracing_subscriber::fmt::MakeWriter;

const SECRET_KEY: &str = "sk-test-secret-key-9f3k7-do-not-log";
const KEY_ENV: &str = "SE_MEMORY_TEST_AI_KEY";

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogBufferGuard(Arc<Mutex<Vec<u8>>>);

impl Write for LogBufferGuard {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogBufferGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogBufferGuard(Arc::clone(&self.0))
    }
}

static LOG_BUFFER: OnceLock<LogBuffer> = OnceLock::new();

fn logs() -> String {
    let buffer = LOG_BUFFER.get_or_init(|| {
        let buffer = LogBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(buffer.clone())
            .finish();
        use tracing_subscriber::util::SubscriberInitExt as _;
        let _ = subscriber.try_init();
        buffer
    });
    String::from_utf8(
        buffer
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone(),
    )
    .unwrap_or_default()
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
    authorization: Option<String>,
    body: Value,
}

#[derive(Debug, Clone)]
struct MockReply {
    status: u16,
    content: Option<String>,
    raw_body: Option<String>,
    delay: Option<Duration>,
}

impl MockReply {
    fn ok(content: impl Into<String>) -> Self {
        Self {
            status: 200,
            content: Some(content.into()),
            raw_body: None,
            delay: None,
        }
    }

    fn status(status: u16, raw: impl Into<String>) -> Self {
        Self {
            status,
            content: None,
            raw_body: Some(raw.into()),
            delay: None,
        }
    }

    fn delayed(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }
}

type Responder = Arc<dyn Fn(&RecordedRequest, usize) -> MockReply + Send + Sync>;

#[derive(Clone)]
struct MockArgs {
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    responder: Responder,
}

struct MockServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl MockServer {
    fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

async fn mock_handler(
    State(state): State<MockArgs>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let recorded = RecordedRequest {
        path: uri.path().to_string(),
        authorization: headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        body,
    };
    let index = {
        let mut requests = state
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let index = requests.len();
        requests.push(recorded.clone());
        index
    };
    let reply = (state.responder)(&recorded, index);
    if let Some(delay) = reply.delay {
        tokio::time::sleep(delay).await;
    }
    let status =
        axum::http::StatusCode::from_u16(reply.status).unwrap_or(axum::http::StatusCode::OK);
    let raw = reply.raw_body.unwrap_or_else(|| {
        let content = reply.content.unwrap_or_default();
        json!({
            "id": "mock-completion",
            "object": "chat.completion",
            "model": "mock-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop"
            }]
        })
        .to_string()
    });
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(raw))
        .unwrap()
}

async fn spawn_mock(
    responder: impl Fn(&RecordedRequest, usize) -> MockReply + Send + Sync + 'static,
) -> MockServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock AI server");
    let addr = listener.local_addr().expect("mock AI server addr");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .fallback(any(mock_handler))
        .with_state(MockArgs {
            requests: requests.clone(),
            responder: Arc::new(responder),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockServer {
        base_url: format!("http://{addr}/v1"),
        requests,
    }
}

fn ai_config(base_url: &str) -> AiConfig {
    AiConfig {
        enabled: true,
        base_url: base_url.to_string(),
        api_key_env: Some(KEY_ENV.to_string()),
        model: "core-model".to_string(),
        request_timeout_s: 5,
        json_mode: JsonMode::Auto,
        ..AiConfig::default()
    }
}

fn key_lookup(name: &str) -> Option<String> {
    (name == KEY_ENV).then(|| SECRET_KEY.to_string())
}

fn client_for(config: &AiConfig) -> AiClient {
    let lookup = |name: &str| key_lookup(name);
    AiClient::from_config(config, &lookup).expect("client builds")
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-ai-client-{label}-{}",
        se_memory_core::new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn plugin_fixture(
    label: &str,
    plugin_config: &str,
    preprocessor: Option<(&str, Option<&str>, &str)>,
) -> (PathBuf, PluginDescriptor) {
    let root = temp_dir(label);
    let plugin_dir = root.join("ai_plugin");
    std::fs::create_dir_all(&plugin_dir).expect("create plugin dir");
    std::fs::write(
        plugin_dir.join("manifest.yaml"),
        r#"name: ai_plugin
version: 1.0.0
description: ai client test plugin
core_version: ">=0.1.0, <2.0.0"
requires_modules: []
depends_on: []
tables: []
hooks: []
"#,
    )
    .expect("write manifest");
    std::fs::write(plugin_dir.join("config.yaml"), plugin_config).expect("write plugin config");
    if let Some((name, pre_config, prompt)) = preprocessor {
        let dir = plugin_dir.join("preprocessors").join(name);
        std::fs::create_dir_all(&dir).expect("create preprocessor dir");
        std::fs::write(dir.join("prompt.md"), prompt).expect("write prompt");
        if let Some(config) = pre_config {
            std::fs::write(dir.join("config.yaml"), config).expect("write preprocessor config");
        }
    }
    let descriptor = load_manifest(&plugin_dir).expect("load plugin fixture");
    (root, descriptor)
}

#[tokio::test]
async fn valid_json_succeeds_and_matches_prompt_hash_triple() {
    let _ = logs();
    let mock = spawn_mock(|_, _| {
        MockReply::ok(r#"{"summary":"ok","marker":"RESPONSE_BODY_MARKER_SUCCESS"}"#)
    })
    .await;
    let config = ai_config(&mock.base_url);
    let client = client_for(&config);
    assert!(client.is_enabled());
    assert!(
        !format!("{client:?}").contains(SECRET_KEY),
        "Debug must not expose the API key"
    );

    let context = PromptContext::new()
        .with_message_json(json!({"event_id": "e1", "text_body": "hello"}))
        .with_chat(json!("!room:local"))
        .with_project(json!("project_1"))
        .with_batch(json!([{"event_id": "e1"}]))
        .with_config(json!({"min_text_length": 3}));
    let prompt = render_prompt(
        "chat={{chat}} project={{project}} msg={{message_json}} batch={{batch}} config={{config}}",
        &context,
    );
    let payload = json!({"event_id": "e1", "text_body": "hello"});
    let request = AiRequest::new(prompt.clone(), payload.clone(), "resolved-model")
        .with_json_mode(JsonMode::Auto);

    let response = client
        .complete(&request)
        .await
        .expect("completion succeeds");
    assert_eq!(
        response.json,
        json!({"summary": "ok", "marker": "RESPONSE_BODY_MARKER_SUCCESS"})
    );
    assert_eq!(response.model, "resolved-model");
    assert_eq!(response.attempts, 1);
    assert!(!response.used_prompt_only_fallback);
    let expected_hash = hex::encode(Sha256::digest(
        format!("{}{}{}", prompt, payload, "resolved-model").as_bytes(),
    ));
    assert_eq!(request.prompt_hash(), expected_hash);
    assert_eq!(response.prompt_hash, expected_hash);

    let recorded = mock.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].path, "/v1/chat/completions");
    assert_eq!(
        recorded[0].authorization.as_deref(),
        Some(format!("Bearer {SECRET_KEY}").as_str())
    );
    assert_eq!(recorded[0].body["model"], "resolved-model");
    assert_eq!(recorded[0].body["messages"][0]["role"], "user");
    assert_eq!(recorded[0].body["messages"][0]["content"], prompt);
    assert_eq!(
        recorded[0].body["response_format"],
        json!({"type": "json_object"})
    );

    let output_logs = logs();
    assert!(!output_logs.contains(SECRET_KEY), "API key leaked to logs");
    assert!(
        !output_logs.contains("RESPONSE_BODY_MARKER_SUCCESS"),
        "response body must not be logged on success"
    );
}

#[tokio::test]
async fn fenced_json_succeeds_and_garbage_is_invalid_json() {
    let _ = logs();
    let mock = spawn_mock(|_, index| {
        if index == 0 {
            MockReply::ok("```json\n{\"fenced\": true, \"items\": [{\"x\": 1}]}\n```")
        } else {
            MockReply::ok("definitely not json GARBAGE_BODY_MARKER")
        }
    })
    .await;
    let client = client_for(&ai_config(&mock.base_url));
    let request = AiRequest::new("prompt", json!({"n": 1}), "model-a");

    let response = client
        .complete(&request)
        .await
        .expect("fenced JSON accepted");
    assert_eq!(response.json, json!({"fenced": true, "items": [{"x": 1}]}));

    let error = client
        .complete(&request)
        .await
        .expect_err("garbage must fail");
    assert!(matches!(error, AiError::InvalidJson(_)), "got {error:?}");
    let error_text = error.to_string();
    assert!(
        error_text.contains("invalid JSON from model"),
        "{error_text}"
    );
    assert!(!error_text.contains(SECRET_KEY), "API key leaked to error");
    assert!(
        !error_text.contains("GARBAGE_BODY_MARKER"),
        "raw model body leaked to error: {error_text}"
    );
    assert!(
        error.is_retryable(),
        "queue treats InvalidJson as retryable"
    );
    let output_logs = logs();
    assert!(!output_logs.contains(SECRET_KEY), "API key leaked to logs");
    assert!(
        !output_logs.contains("GARBAGE_BODY_MARKER"),
        "raw model body leaked to logs"
    );
}

#[test]
fn fence_and_json_postprocessing_handles_plain_fenced_and_invalid() {
    assert_eq!(strip_json_fences("  {\"a\":1}  "), "{\"a\":1}");
    assert_eq!(strip_json_fences("```json\n{\"a\":1}\n```"), "{\"a\":1}");
    assert_eq!(strip_json_fences("```JSON\n{\"a\":1}\n```"), "{\"a\":1}");
    assert_eq!(strip_json_fences("```\n{\"a\":1}\n```"), "{\"a\":1}");
    assert_eq!(strip_json_fences("```json {\"a\":1} ```"), "{\"a\":1}");
    assert_eq!(
        parse_model_content("```json\n{\"ok\":true}\n```").unwrap(),
        json!({"ok": true})
    );
    let error = parse_model_content("not json").unwrap_err();
    assert!(matches!(error, AiError::InvalidJson(_)), "got {error:?}");
}

#[tokio::test]
async fn preprocessor_model_and_json_mode_override_reach_request() {
    let _ = logs();
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"summary":"ok"}"#)).await;
    let (_root, descriptor) = plugin_fixture(
        "preprocessor-override",
        "defaults:\n  model: plugin-model\n  json_mode: prompt_only\n",
        Some((
            "summarize",
            Some("model: preprocessor-model\njson_mode: json_object\n"),
            "Summarize {{chat}}: {{message_json}}",
        )),
    );
    let core = ai_config(&mock.base_url);
    let context = PromptContext::new()
        .with_chat(json!("!room:local"))
        .with_message_json(json!({"text_body": "hi"}));
    let payload = json!({"event_id": "e1"});
    let request = prepare_request(
        &core,
        &descriptor,
        "summarize",
        &context,
        payload.clone(),
        AiScope::default(),
    )
    .expect("prepare request");

    assert_eq!(request.model, "preprocessor-model");
    assert_eq!(request.json_mode, JsonMode::JsonObject);
    assert_eq!(
        request.prompt,
        "Summarize !room:local: {\"text_body\":\"hi\"}"
    );
    let expected_hash = hex::encode(Sha256::digest(
        format!("{}{}{}", request.prompt, payload, "preprocessor-model").as_bytes(),
    ));
    assert_eq!(request.prompt_hash(), expected_hash);

    let client = client_for(&core);
    let response = client
        .complete(&request)
        .await
        .expect("completion succeeds");
    assert_eq!(response.model, "preprocessor-model");
    let recorded = mock.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].body["model"], "preprocessor-model");
    assert_eq!(recorded[0].body["messages"][0]["content"], request.prompt);
    assert_eq!(
        recorded[0].body["response_format"],
        json!({"type": "json_object"})
    );
}

#[tokio::test]
async fn plugin_override_beats_core_and_core_default_applies_without_overrides() {
    let _ = logs();
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"ok":true}"#)).await;
    let (_root, descriptor) = plugin_fixture(
        "plugin-override",
        "defaults:\n  model: plugin-model\n  json_mode: json_schema\n",
        Some(("plain", None, "Prompt {{chat}}")),
    );
    let core = ai_config(&mock.base_url);

    let resolved = resolve_ai_settings(&core, Some(&descriptor), None, AiScope::default()).unwrap();
    assert_eq!(resolved.model, "plugin-model");
    assert_eq!(resolved.json_mode, JsonMode::JsonSchema);

    let core_only = resolve_ai_settings(&core, None, None, AiScope::default()).unwrap();
    assert_eq!(core_only.model, "core-model");
    assert_eq!(core_only.json_mode, JsonMode::Auto);

    let context = PromptContext::new().with_chat(json!("!room:local"));
    let request = prepare_request(
        &core,
        &descriptor,
        "plain",
        &context,
        json!({"event_id": "e2"}),
        AiScope::default(),
    )
    .expect("prepare request");
    assert_eq!(request.model, "plugin-model");
    assert_eq!(request.json_mode, JsonMode::JsonSchema);
    assert_eq!(request.prompt, "Prompt !room:local");

    let client = client_for(&core);
    client
        .complete(&request)
        .await
        .expect("completion succeeds");
    let recorded = mock.recorded();
    assert_eq!(recorded[0].body["model"], "plugin-model");
    assert_eq!(
        recorded[0].body["response_format"],
        json!({
            "type": "json_schema",
            "json_schema": {"name": "response", "schema": {"type": "object"}}
        })
    );
}

#[test]
fn missing_key_disables_ai_and_startup_does_not_fail() {
    let _ = logs();
    let mut app_config = AppConfig::default();
    app_config.ai.enabled = true;
    app_config.ai.api_key_env = Some("SE_MEMORY_TEST_MISSING_AI_KEY_4B8X".to_string());
    app_config
        .validate()
        .expect("config validates without key env");
    assert!(
        se_memory_core::bootstrap(&app_config).is_ok(),
        "startup bootstrap must not depend on AI key env"
    );

    let lookup = |_name: &str| None;
    let client = AiClient::from_config(&app_config.ai, &lookup)
        .expect("missing key disables AI instead of failing startup");
    assert!(!client.is_enabled());
    let error = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(client.complete(&AiRequest::new("p", json!({}), "m")))
        .expect_err("disabled client must return typed error");
    assert!(matches!(error, AiError::Disabled(_)), "got {error:?}");
    assert!(!error.is_retryable());

    let output_logs = logs();
    assert!(
        output_logs.contains("AI disabled"),
        "missing key must be logged explicitly:\n{output_logs}"
    );
    assert!(
        output_logs.contains("SE_MEMORY_TEST_MISSING_AI_KEY_4B8X"),
        "log must name the missing env variable"
    );
    assert!(!output_logs.contains(SECRET_KEY), "API key leaked to logs");

    let disabled = AiConfig {
        enabled: false,
        ..app_config.ai.clone()
    };
    let configured_key = |name: &str| key_lookup(name);
    let client = AiClient::from_config(&disabled, &configured_key).unwrap();
    assert!(!client.is_enabled());
}

#[tokio::test]
async fn auto_mode_retries_once_without_response_format_on_http_400() {
    let _ = logs();
    let mock = spawn_mock(|request, index| {
        if index == 0 {
            assert!(request.body.get("response_format").is_some());
            MockReply::status(400, r#"{"error":"response_format is not supported"}"#)
        } else {
            MockReply::ok(r#"{"ok":true}"#)
        }
    })
    .await;
    let client = client_for(&ai_config(&mock.base_url));
    let request =
        AiRequest::new("prompt", json!({"n": 1}), "auto-model").with_json_mode(JsonMode::Auto);
    let response = client.complete(&request).await.expect("fallback succeeds");
    assert_eq!(response.json, json!({"ok": true}));
    assert_eq!(response.attempts, 2);
    assert!(response.used_prompt_only_fallback);

    let recorded = mock.recorded();
    assert_eq!(
        recorded.len(),
        2,
        "exactly one retry without response_format"
    );
    assert_eq!(
        recorded[0].body["response_format"],
        json!({"type": "json_object"})
    );
    assert!(
        recorded[1].body.get("response_format").is_none(),
        "retry must omit response_format: {:?}",
        recorded[1].body
    );
    assert_eq!(recorded[1].body["model"], "auto-model");
}

#[tokio::test]
async fn explicit_json_mode_does_not_retry_on_http_400() {
    let _ = logs();
    let mock = spawn_mock(|_, _| MockReply::status(400, r#"{"error":"bad json mode"}"#)).await;
    let client = client_for(&ai_config(&mock.base_url));
    let request = AiRequest::new("prompt", json!({}), "m").with_json_mode(JsonMode::JsonObject);
    let error = client.complete(&request).await.expect_err("400 must fail");
    assert!(
        matches!(error, AiError::HttpStatus { status: 400, .. }),
        "got {error:?}"
    );
    assert_eq!(mock.recorded().len(), 1, "no retry outside auto mode");
}

#[tokio::test]
async fn http_error_is_typed_and_redacts_key_and_truncates_body() {
    let _ = logs();
    let body = format!(
        "upstream failed with key {SECRET_KEY} echo {}",
        "BODY_REPEAT_".repeat(100)
    );
    let mock = spawn_mock(move |_, _| MockReply::status(503, body.clone())).await;
    let client = client_for(&ai_config(&mock.base_url));
    let error = client
        .complete(&AiRequest::new("prompt", json!({}), "m"))
        .await
        .expect_err("503 must fail");
    assert!(
        matches!(error, AiError::HttpStatus { status: 503, .. }),
        "got {error:?}"
    );
    assert!(error.is_retryable());
    let error_text = error.to_string();
    assert!(error_text.contains("503"), "{error_text}");
    assert!(!error_text.contains(SECRET_KEY), "API key leaked to error");
    assert!(error_text.contains("[REDACTED]"), "{error_text}");
    assert!(
        error_text.len() < 500,
        "HTTP error body must be truncated, got {} chars",
        error_text.len()
    );
    let output_logs = logs();
    assert!(!output_logs.contains(SECRET_KEY), "API key leaked to logs");
}

#[tokio::test]
async fn timeout_returns_typed_timeout_error() {
    let _ = logs();
    let mock =
        spawn_mock(|_, _| MockReply::ok(r#"{"too":"late"}"#).delayed(Duration::from_millis(2_000)))
            .await;
    let client = client_for(&ai_config(&mock.base_url));
    let request = AiRequest::new("prompt", json!({}), "m").with_timeout(Duration::from_millis(100));
    let started = Instant::now();
    let error = client.complete(&request).await.expect_err("must time out");
    assert!(
        matches!(error, AiError::Timeout { timeout_ms: 100 }),
        "got {error:?}"
    );
    assert!(error.is_retryable());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "timeout must cancel the request promptly"
    );
    assert!(!error.to_string().contains(SECRET_KEY));
}

#[tokio::test]
async fn transport_error_is_typed() {
    let _ = logs();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let mut config = ai_config(&format!("http://{addr}/v1"));
    config.request_timeout_s = 1;
    let client = client_for(&config);
    let error = client
        .complete(&AiRequest::new("prompt", json!({}), "m"))
        .await
        .expect_err("connection refused must fail");
    assert!(matches!(error, AiError::Request(_)), "got {error:?}");
    assert!(!error.to_string().contains(SECRET_KEY));
}

#[tokio::test]
async fn json_modes_send_expected_response_format() {
    let _ = logs();
    let mock = spawn_mock(|_, _| MockReply::ok(r#"{"ok":true}"#)).await;
    let client = client_for(&ai_config(&mock.base_url));
    let schema = json!({
        "type": "object",
        "required": ["summary"],
        "properties": {"summary": {"type": "string"}}
    });

    client
        .complete(&AiRequest::new("p1", json!({}), "m").with_json_mode(JsonMode::JsonObject))
        .await
        .unwrap();
    client
        .complete(
            &AiRequest::new("p2", json!({}), "m")
                .with_json_mode(JsonMode::JsonSchema)
                .with_json_schema(schema.clone()),
        )
        .await
        .unwrap();
    client
        .complete(&AiRequest::new("p3", json!({}), "m").with_json_mode(JsonMode::PromptOnly))
        .await
        .unwrap();

    let recorded = mock.recorded();
    assert_eq!(recorded.len(), 3);
    assert_eq!(
        recorded[0].body["response_format"],
        json!({"type": "json_object"})
    );
    assert_eq!(
        recorded[1].body["response_format"],
        json!({
            "type": "json_schema",
            "json_schema": {"name": "response", "schema": schema}
        })
    );
    assert!(recorded[2].body.get("response_format").is_none());
}

#[test]
fn render_prompt_replaces_all_placeholders_and_loads_plugin_prompt() {
    let context = PromptContext::new()
        .with_message_json(json!({"event_id": "e1", "text_body": "hi"}))
        .with_chat(json!("!room:local"))
        .with_project(json!("project_1"))
        .with_batch(json!([{"event_id": "e1"}]))
        .with_config(json!({"mode": "batch"}));
    let template = "msg={{message_json}} chat={{chat}} project={{ project }} batch={{batch}} config={{config}} again={{chat}} unknown={{unknown}}";
    let rendered = render_prompt(template, &context);
    assert_eq!(
        rendered,
        "msg={\"event_id\":\"e1\",\"text_body\":\"hi\"} chat=!room:local project=project_1 batch=[{\"event_id\":\"e1\"}] config={\"mode\":\"batch\"} again=!room:local unknown={{unknown}}"
    );

    let empty = render_prompt("x={{chat}}|{{batch}}", &PromptContext::new());
    assert_eq!(empty, "x=|");

    let (_root, descriptor) = plugin_fixture(
        "prompt-load",
        "defaults: {}\n",
        Some(("summarize", None, "Prompt body {{chat}}")),
    );
    let prompt = load_preprocessor_prompt(&descriptor.root, "summarize").unwrap();
    assert_eq!(prompt, "Prompt body {{chat}}");
    assert!(matches!(
        load_preprocessor_prompt(&descriptor.root, "../escape"),
        Err(AiError::Config(_))
    ));
    assert!(matches!(
        load_preprocessor_prompt(&descriptor.root, "absent"),
        Err(AiError::Prompt(_))
    ));
}

#[test]
fn invalid_json_mode_override_is_config_error() {
    let (_root, descriptor) =
        plugin_fixture("bad-mode", "defaults:\n  json_mode: bogus_mode\n", None);
    let core = ai_config("http://127.0.0.1:1/v1");
    let error =
        resolve_ai_settings(&core, Some(&descriptor), None, AiScope::default()).unwrap_err();
    assert!(matches!(error, AiError::Config(_)), "got {error:?}");
    assert!(error.to_string().contains("bogus_mode"));
}

#[test]
fn env_lookup_style_map_resolves_key_by_configured_name() {
    let mut map = HashMap::new();
    map.insert(KEY_ENV.to_string(), SECRET_KEY.to_string());
    let lookup = |name: &str| map.get(name).cloned();
    let mut config = ai_config("http://127.0.0.1:1/v1");
    config.api_key_env = Some("CUSTOM_AI_KEY".to_string());
    let client = AiClient::from_config(&config, &lookup).expect("builds");
    assert!(!client.is_enabled(), "only the configured env name is used");
    map.insert("CUSTOM_AI_KEY".to_string(), "custom-secret".to_string());
    let lookup = |name: &str| map.get(name).cloned();
    let client = AiClient::from_config(&config, &lookup).expect("builds");
    assert!(client.is_enabled());
    assert!(!format!("{client:?}").contains("custom-secret"));
    assert!(!format!("{client:?}").contains(SECRET_KEY));
}
