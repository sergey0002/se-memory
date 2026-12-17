//! OpenAI-compatible AI client and prompt pipeline (task 12, spec §11.1/§11.2,
//! FR-5.1/FR-5.4).
//!
//! One [`AiClient::complete`] call performs exactly one logical completion
//! request and returns either a structured JSON result or a typed
//! [`AiError`] for the task-13 queue (no retries, dedup, cache or rate
//! limiting here). The only retry is the contract-mandated fallback for
//! `json_mode=auto`: an HTTP 400 asking for `response_format` is retried once
//! without `response_format` (`prompt_only`).
//!
//! The API key is resolved exclusively from the environment variable named by
//! `ai.api_key_env`. Missing/empty key disables AI with an explicit log line;
//! constructing the client or starting the core never fails because of a
//! missing key. The key and response body are never logged: error excerpts are
//! truncated and redacted before they reach logs or [`AiError`].

use std::fmt;
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use regex::Regex;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

pub use crate::config::JsonMode;
use crate::config::{AiConfig, AppConfig, EnvLookup, resolve_secret};
use crate::plugins::{self, PluginDescriptor};

const RESPONSE_EXCERPT_LIMIT: usize = 512;
const RESPONSE_EXCERPT_CHARS: usize = 200;
const REDACTED: &str = "[REDACTED]";

/// Typed AI client / prompt errors. Callers (task 13 queue) can distinguish a
/// disabled client, configuration errors, transport/timeout failures, HTTP
/// statuses and invalid model JSON (`InvalidJson` is retried by the queue).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AiError {
    /// AI is disabled by config, or the API key env variable is missing/empty.
    #[error("AI is disabled: {0}")]
    Disabled(String),
    /// Invalid core/plugin/preprocessor AI configuration or prompt request.
    #[error("invalid AI configuration: {0}")]
    Config(String),
    /// Prompt file missing/unreadable or unsafe preprocessor name.
    #[error("prompt error: {0}")]
    Prompt(String),
    /// The request (including reading the response) exceeded its timeout.
    #[error("AI request timed out after {timeout_ms} ms")]
    Timeout { timeout_ms: u64 },
    /// Network/transport error while sending the HTTP request.
    #[error("AI request failed: {0}")]
    Request(String),
    /// Endpoint returned a non-2xx status. `excerpt` is truncated and redacted.
    #[error("AI endpoint returned HTTP {status}: {excerpt}")]
    HttpStatus { status: u16, excerpt: String },
    /// Endpoint response envelope is not OpenAI-compatible (not valid JSON,
    /// missing `choices[0].message.content`, etc.).
    #[error("invalid AI response: {0}")]
    InvalidResponse(String),
    /// Model content is not valid JSON (even after stripping ```json fences).
    #[error("invalid JSON from model: {0}")]
    InvalidJson(String),
}

impl AiError {
    /// Advisory retry classification for the task-13 queue. The client itself
    /// never retries (except the single `json_mode=auto` HTTP 400 fallback).
    pub fn is_retryable(&self) -> bool {
        match self {
            AiError::InvalidJson(_)
            | AiError::InvalidResponse(_)
            | AiError::Request(_)
            | AiError::Timeout { .. } => true,
            AiError::HttpStatus { status, .. } => *status == 429 || *status >= 500,
            AiError::Disabled(_) | AiError::Config(_) | AiError::Prompt(_) => false,
        }
    }
}

/// One prepared AI completion request. `prompt`, `payload` and `model` form
/// the exact triple hashed for the queue dedup/cache key (spec §11.2):
/// `sha256(rendered_prompt + payload_json + model)`.
#[derive(Debug, Clone, PartialEq)]
pub struct AiRequest {
    /// Fully rendered `preprocessors/<name>/prompt.md` text.
    pub prompt: String,
    /// Input payload included in the prompt hash (raw event/context value).
    pub payload: Value,
    /// Resolved model name that will be sent to the endpoint.
    pub model: String,
    /// Resolved response_format mode for this request.
    pub json_mode: JsonMode,
    /// Optional JSON Schema for `json_mode=json_schema`.
    pub json_schema: Option<Value>,
    /// Optional per-request timeout override (defaults to
    /// `ai.request_timeout_s`).
    pub timeout: Option<Duration>,
}

impl AiRequest {
    pub fn new(prompt: impl Into<String>, payload: Value, model: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            payload,
            model: model.into(),
            json_mode: JsonMode::Auto,
            json_schema: None,
            timeout: None,
        }
    }

    pub fn with_json_mode(mut self, json_mode: JsonMode) -> Self {
        self.json_mode = json_mode;
        self
    }

    pub fn with_json_schema(mut self, json_schema: Value) -> Self {
        self.json_schema = Some(json_schema);
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// `prompt_hash = sha256(rendered_prompt + payload + model)` (§11.2).
    /// `payload` is serialized with `serde_json::to_string` (compact JSON).
    pub fn prompt_hash(&self) -> String {
        let payload = serde_json::to_string(&self.payload).unwrap_or_else(|_| "null".to_string());
        let mut hasher = Sha256::new();
        hasher.update(self.prompt.as_bytes());
        hasher.update(payload.as_bytes());
        hasher.update(self.model.as_bytes());
        hex::encode(hasher.finalize())
    }
}

/// Structured result of one successful completion call.
#[derive(Debug, Clone, PartialEq)]
pub struct AiResponse {
    /// Parsed JSON from `choices[0].message.content` (fences stripped).
    pub json: Value,
    /// Model that was requested (the resolved core/plugin/preprocessor model).
    pub model: String,
    /// Hash of the (prompt, payload, model) triple used by the queue.
    pub prompt_hash: String,
    /// Number of HTTP requests made: `1`, or `2` after the `auto` fallback.
    pub attempts: u8,
    /// True when `json_mode=auto` retried once without `response_format`.
    pub used_prompt_only_fallback: bool,
}

/// OpenAI-compatible HTTP client. Holds the API key privately; `Debug` never
/// prints it.
pub struct AiClient {
    config: AiConfig,
    api_key: Option<String>,
    http: Option<reqwest::Client>,
    disabled_reason: Option<String>,
}

impl fmt::Debug for AiClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiClient")
            .field("config", &self.config)
            .field("enabled", &self.is_enabled())
            .field("api_key", &self.api_key.as_ref().map(|_| REDACTED))
            .finish()
    }
}

impl AiClient {
    /// Build a client from the `ai` config section and an environment lookup.
    ///
    /// - `ai.enabled=false` → disabled client (`Ok`, no error, no warning).
    /// - `ai.enabled=true` but `api_key_env` is unset/empty in `lookup` →
    ///   disabled client with an explicit `warn` log; startup never fails.
    /// - Otherwise builds the HTTP client and logs an info line (never the key).
    pub fn from_config(config: &AiConfig, lookup: EnvLookup<'_>) -> Result<Self, AiError> {
        if !config.enabled {
            tracing::debug!(
                plugin = "core",
                module = "ai",
                "AI disabled by config (ai.enabled=false)"
            );
            return Ok(Self {
                config: config.clone(),
                api_key: None,
                http: None,
                disabled_reason: Some("ai.enabled=false".to_string()),
            });
        }

        let env_name = config
            .api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty());
        let api_key = env_name
            .and_then(|name| resolve_secret(name, lookup))
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        let Some(api_key) = api_key else {
            let reason = match env_name {
                Some(name) => format!("environment variable '{name}' is not set"),
                None => "ai.api_key_env is not configured".to_string(),
            };
            tracing::warn!(
                plugin = "core",
                module = "ai",
                reason = %reason,
                "AI disabled: {reason}"
            );
            return Ok(Self {
                config: config.clone(),
                api_key: None,
                http: None,
                disabled_reason: Some(reason),
            });
        };

        // With the `jira` feature reqwest is compiled with `rustls-no-provider`
        // (shared dependency feature unification), so the ring provider must be
        // installed before constructing any reqwest client, including AI's.
        #[cfg(feature = "jira")]
        crate::jira::install_rustls_provider();
        let http = reqwest::Client::builder()
            .build()
            .map_err(|error| AiError::Config(format!("failed to build HTTP client: {error}")))?;
        tracing::info!(
            plugin = "core",
            module = "ai",
            model = %config.model,
            "AI client enabled"
        );
        Ok(Self {
            config: config.clone(),
            api_key: Some(api_key),
            http: Some(http),
            disabled_reason: None,
        })
    }

    /// Convenience wrapper resolving the API key from `ai.api_key_env`.
    pub fn from_app_config(config: &AppConfig, lookup: EnvLookup<'_>) -> Result<Self, AiError> {
        Self::from_config(&config.ai, lookup)
    }

    /// True only when `ai.enabled` and a non-empty API key is configured.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled && self.api_key.is_some() && self.http.is_some()
    }

    pub fn config(&self) -> &AiConfig {
        &self.config
    }

    /// Perform one logical completion call (at most two HTTP requests for the
    /// `json_mode=auto` HTTP 400 `response_format` fallback).
    pub async fn complete(&self, request: &AiRequest) -> Result<AiResponse, AiError> {
        let Some(http) = &self.http else {
            return Err(AiError::Disabled(
                self.disabled_reason
                    .clone()
                    .unwrap_or_else(|| "AI client is disabled".to_string()),
            ));
        };
        if request.model.trim().is_empty() {
            return Err(AiError::Config(
                "resolved model must not be empty".to_string(),
            ));
        }
        let timeout = request
            .timeout
            .unwrap_or_else(|| Duration::from_secs(self.config.request_timeout_s));
        if timeout.is_zero() {
            return Err(AiError::Config(
                "request timeout must be greater than zero".to_string(),
            ));
        }
        let response_format = response_format_for(request)?;
        let prompt_hash = request.prompt_hash();

        let result = match self
            .complete_attempt(http, request, response_format.as_ref(), timeout)
            .await
        {
            Ok(json) => Ok(AiResponse {
                json,
                model: request.model.clone(),
                prompt_hash: prompt_hash.clone(),
                attempts: 1,
                used_prompt_only_fallback: false,
            }),
            Err(AiError::HttpStatus { status: 400, .. })
                if request.json_mode == JsonMode::Auto && response_format.is_some() =>
            {
                tracing::debug!(
                    plugin = "core",
                    module = "ai",
                    model = %request.model,
                    prompt_hash = %prompt_hash,
                    "AI endpoint rejected response_format with HTTP 400; retrying once without it"
                );
                let json = self.complete_attempt(http, request, None, timeout).await?;
                Ok(AiResponse {
                    json,
                    model: request.model.clone(),
                    prompt_hash: prompt_hash.clone(),
                    attempts: 2,
                    used_prompt_only_fallback: true,
                })
            }
            Err(error) => Err(error),
        };

        match &result {
            Ok(response) => tracing::debug!(
                plugin = "core",
                module = "ai",
                model = %response.model,
                prompt_hash = %response.prompt_hash,
                attempts = response.attempts,
                prompt_only_fallback = response.used_prompt_only_fallback,
                "AI completion succeeded"
            ),
            Err(error) => tracing::warn!(
                plugin = "core",
                module = "ai",
                model = %request.model,
                prompt_hash = %prompt_hash,
                error = %error,
                "AI completion failed"
            ),
        }
        result
    }

    async fn complete_attempt(
        &self,
        http: &reqwest::Client,
        request: &AiRequest,
        response_format: Option<&Value>,
        timeout: Duration,
    ) -> Result<Value, AiError> {
        match tokio::time::timeout(timeout, self.send_once(http, request, response_format)).await {
            Ok(result) => result,
            Err(_) => Err(AiError::Timeout {
                timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }

    async fn send_once(
        &self,
        http: &reqwest::Client,
        request: &AiRequest,
        response_format: Option<&Value>,
    ) -> Result<Value, AiError> {
        let api_key = self
            .api_key
            .as_deref()
            .ok_or_else(|| AiError::Disabled("API key is not configured".to_string()))?;
        let url = format!(
            "{}/chat/completions",
            self.config.base_url.trim_end_matches('/')
        );
        let mut body = Map::new();
        body.insert("model".to_string(), Value::String(request.model.clone()));
        body.insert(
            "messages".to_string(),
            json!([{"role": "user", "content": request.prompt}]),
        );
        if let Some(response_format) = response_format {
            body.insert("response_format".to_string(), response_format.clone());
        }

        let response = http
            .post(&url)
            .bearer_auth(api_key)
            .json(&Value::Object(body))
            .send()
            .await
            .map_err(map_transport_error)?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            let excerpt = read_sanitized_excerpt(response, api_key).await;
            return Err(AiError::HttpStatus { status, excerpt });
        }
        let bytes = response.bytes().await.map_err(map_transport_error)?;
        let envelope: Value = serde_json::from_slice(&bytes).map_err(|error| {
            AiError::InvalidResponse(format!("response is not valid JSON: {error}"))
        })?;
        let content = envelope
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AiError::InvalidResponse("missing string choices[0].message.content".to_string())
            })?;
        parse_model_content(content)
    }
}

fn map_transport_error(error: reqwest::Error) -> AiError {
    if error.is_timeout() {
        AiError::Timeout { timeout_ms: 0 }
    } else {
        AiError::Request(error.to_string())
    }
}

async fn read_sanitized_excerpt(mut response: reqwest::Response, api_key: &str) -> String {
    let mut bytes = Vec::new();
    while bytes.len() < RESPONSE_EXCERPT_LIMIT {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = RESPONSE_EXCERPT_LIMIT - bytes.len();
                let take = remaining.min(chunk.len());
                bytes.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }
    sanitize_excerpt(&String::from_utf8_lossy(&bytes), api_key)
}

fn sanitize_excerpt(text: &str, api_key: &str) -> String {
    let redacted = if api_key.is_empty() {
        text.to_string()
    } else {
        text.replace(api_key, REDACTED)
    };
    let cleaned = redacted.replace(['\r', '\n'], " ");
    let mut excerpt: String = cleaned.chars().take(RESPONSE_EXCERPT_CHARS).collect();
    if cleaned.chars().count() > RESPONSE_EXCERPT_CHARS {
        excerpt.push('…');
    }
    excerpt.trim().to_string()
}

fn response_format_for(request: &AiRequest) -> Result<Option<Value>, AiError> {
    match request.json_mode {
        JsonMode::Auto | JsonMode::JsonObject => Ok(Some(json!({"type": "json_object"}))),
        JsonMode::JsonSchema => {
            let schema = request
                .json_schema
                .clone()
                .unwrap_or_else(|| json!({"type": "object"}));
            Ok(Some(json!({
                "type": "json_schema",
                "json_schema": {
                    "name": "response",
                    "schema": schema,
                }
            })))
        }
        JsonMode::PromptOnly => Ok(None),
    }
}

/// Strip a surrounding Markdown code fence (```json ... ``` or ``` ... ```).
/// Whitespace around the fence is ignored; content without a leading fence is
/// returned trimmed.
pub fn strip_json_fences(input: &str) -> &str {
    let trimmed = input.trim();
    let Some(rest) = trimmed.strip_prefix("```") else {
        return trimmed;
    };
    let body = if let Some(newline) = rest.find('\n') {
        &rest[newline + 1..]
    } else {
        let tag_len = rest
            .char_indices()
            .take_while(|(_, ch)| ch.is_ascii_alphanumeric() || *ch == '_' || *ch == '-')
            .last()
            .map(|(index, ch)| index + ch.len_utf8())
            .unwrap_or(0);
        rest[tag_len..].trim_start()
    };
    let body = body.trim_end();
    body.strip_suffix("```").unwrap_or(body).trim()
}

/// Parse model content after stripping optional ```json fences. Invalid JSON
/// is always the separate [`AiError::InvalidJson`] variant (no response body
/// is included in the error).
pub fn parse_model_content(content: &str) -> Result<Value, AiError> {
    let json_text = strip_json_fences(content);
    serde_json::from_str(json_text).map_err(|error| AiError::InvalidJson(error.to_string()))
}

/// Context values substituted into `prompt.md` placeholders. String values
/// render as-is; `null` renders empty; objects/arrays/numbers/bools render as
/// compact JSON.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PromptContext {
    pub message_json: Value,
    pub chat: Value,
    pub project: Value,
    pub batch: Value,
    pub config: Value,
}

impl PromptContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_message_json(mut self, value: Value) -> Self {
        self.message_json = value;
        self
    }

    pub fn with_chat(mut self, value: Value) -> Self {
        self.chat = value;
        self
    }

    pub fn with_project(mut self, value: Value) -> Self {
        self.project = value;
        self
    }

    pub fn with_batch(mut self, value: Value) -> Self {
        self.batch = value;
        self
    }

    pub fn with_config(mut self, value: Value) -> Self {
        self.config = value;
        self
    }
}

fn render_context_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// Render `{{message_json}}`, `{{chat}}`, `{{project}}`, `{{batch}}` and
/// `{{config}}` placeholders (optional spaces inside braces are accepted).
/// Unknown placeholders are left untouched.
pub fn render_prompt(template: &str, context: &PromptContext) -> String {
    static PLACEHOLDER_RE: OnceLock<Regex> = OnceLock::new();
    let regex = PLACEHOLDER_RE.get_or_init(|| {
        Regex::new(r"\{\{\s*(message_json|chat|project|batch|config)\s*\}\}")
            .expect("static placeholder regex must compile")
    });
    regex
        .replace_all(template, |captures: &regex::Captures<'_>| {
            let name = &captures[1];
            let value = match name {
                "message_json" => &context.message_json,
                "chat" => &context.chat,
                "project" => &context.project,
                "batch" => &context.batch,
                "config" => &context.config,
                _ => return captures[0].to_string(),
            };
            render_context_value(value)
        })
        .into_owned()
}

/// Read `preprocessors/<name>/prompt.md` from a plugin directory. The prompt
/// itself always belongs to the plugin; the core only renders placeholders.
pub fn load_preprocessor_prompt(plugin_root: &Path, preprocessor: &str) -> Result<String, AiError> {
    validate_preprocessor_name(preprocessor)?;
    let path = plugin_root
        .join("preprocessors")
        .join(preprocessor)
        .join("prompt.md");
    std::fs::read_to_string(&path)
        .map_err(|error| AiError::Prompt(format!("failed to read '{}': {error}", path.display())))
}

/// Model / JSON-mode overrides found in plugin or preprocessor config.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AiOverrides {
    pub model: Option<String>,
    pub json_mode: Option<JsonMode>,
}

/// Final resolved AI settings for one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAiSettings {
    pub model: String,
    pub json_mode: JsonMode,
}

/// Optional plugin config_get scope (source/chat/project) used when resolving
/// model/json_mode overrides from `config.yaml`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AiScope<'a> {
    pub source: Option<&'a str>,
    pub chat: Option<&'a str>,
    pub project: Option<&'a str>,
}

/// Resolve model and json_mode with the contract precedence:
/// preprocessor (`preprocessors/<name>/config.yaml`) → plugin `config.yaml`
/// (effective `config_get` value for source/chat/project, with raw top-level
/// `model`/`json_mode`/`ai.*` fallback) → core `ai.model`/`ai.json_mode`.
pub fn resolve_ai_settings(
    core: &AiConfig,
    descriptor: Option<&PluginDescriptor>,
    preprocessor: Option<&str>,
    scope: AiScope<'_>,
) -> Result<ResolvedAiSettings, AiError> {
    let mut model = core.model.trim().to_string();
    let mut json_mode = core.json_mode;
    if let Some(descriptor) = descriptor {
        let plugin_overrides =
            plugin_overrides(descriptor, scope.source, scope.chat, scope.project)?;
        if let Some(value) = plugin_overrides.model {
            model = value;
        }
        if let Some(value) = plugin_overrides.json_mode {
            json_mode = value;
        }
        if let Some(preprocessor) = preprocessor {
            let overrides = load_preprocessor_overrides(&descriptor.root, preprocessor)?;
            if let Some(value) = overrides.model {
                model = value;
            }
            if let Some(value) = overrides.json_mode {
                json_mode = value;
            }
        }
    }
    if model.trim().is_empty() {
        return Err(AiError::Config(
            "resolved model must not be empty".to_string(),
        ));
    }
    Ok(ResolvedAiSettings { model, json_mode })
}

/// Build a complete [`AiRequest`] for a plugin preprocessor: resolves
/// model/json_mode overrides, loads `preprocessors/<name>/prompt.md`, renders
/// placeholders with `context`, and records `payload` for `prompt_hash`.
pub fn prepare_request(
    core: &AiConfig,
    descriptor: &PluginDescriptor,
    preprocessor: &str,
    context: &PromptContext,
    payload: Value,
    scope: AiScope<'_>,
) -> Result<AiRequest, AiError> {
    let settings = resolve_ai_settings(core, Some(descriptor), Some(preprocessor), scope)?;
    let template = load_preprocessor_prompt(&descriptor.root, preprocessor)?;
    let prompt = render_prompt(&template, context);
    Ok(AiRequest::new(prompt, payload, settings.model).with_json_mode(settings.json_mode))
}

fn validate_preprocessor_name(name: &str) -> Result<(), AiError> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(AiError::Config(format!(
            "invalid preprocessor name '{name}'"
        )));
    }
    Ok(())
}

fn plugin_overrides(
    descriptor: &PluginDescriptor,
    source: Option<&str>,
    chat: Option<&str>,
    project: Option<&str>,
) -> Result<AiOverrides, AiError> {
    let effective = plugins::config_get(descriptor, source, chat, project)
        .map_err(|error| AiError::Config(format!("plugin config: {error}")))?;
    let mut overrides = extract_overrides(&effective)?;
    if (overrides.model.is_none() || overrides.json_mode.is_none())
        && let Some(raw) = read_optional_yaml(&descriptor.root.join("config.yaml"))?
    {
        let raw_overrides = extract_top_level_overrides(&raw)?;
        if overrides.model.is_none() {
            overrides.model = raw_overrides.model;
        }
        if overrides.json_mode.is_none() {
            overrides.json_mode = raw_overrides.json_mode;
        }
    }
    Ok(overrides)
}

fn load_preprocessor_overrides(
    plugin_root: &Path,
    preprocessor: &str,
) -> Result<AiOverrides, AiError> {
    validate_preprocessor_name(preprocessor)?;
    let dir = plugin_root.join("preprocessors").join(preprocessor);
    let mut candidates = [
        dir.join("config.yaml"),
        dir.join("preprocessor.yaml"),
        dir.join("settings.yaml"),
        dir.join("overrides.yaml"),
        dir.join(format!("{preprocessor}.yaml")),
        plugin_root
            .join("preprocessors")
            .join(format!("{preprocessor}.yaml")),
    ];
    let path = candidates
        .iter_mut()
        .find(|path| path.is_file())
        .map(std::mem::take);
    let Some(path) = path else {
        return Ok(AiOverrides::default());
    };
    let Some(value) = read_optional_yaml(&path)? else {
        return Ok(AiOverrides::default());
    };
    let mut overrides = extract_overrides(&value)?;
    if overrides.model.is_none() || overrides.json_mode.is_none() {
        let top = extract_top_level_overrides(&value)?;
        if overrides.model.is_none() {
            overrides.model = top.model;
        }
        if overrides.json_mode.is_none() {
            overrides.json_mode = top.json_mode;
        }
    }
    Ok(overrides)
}

fn read_optional_yaml(path: &Path) -> Result<Option<Value>, AiError> {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let yaml: serde_yaml::Value = serde_yaml::from_str(&text).map_err(|error| {
                AiError::Config(format!("invalid YAML in '{}': {error}", path.display()))
            })?;
            let value = serde_json::to_value(yaml).map_err(|error| {
                AiError::Config(format!("invalid config in '{}': {error}", path.display()))
            })?;
            Ok(Some(value))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(AiError::Config(format!(
            "failed to read '{}': {error}",
            path.display()
        ))),
    }
}

fn extract_overrides(value: &Value) -> Result<AiOverrides, AiError> {
    let mut overrides = extract_top_level_overrides(value)?;
    if let Some(defaults) = value.get("defaults").and_then(Value::as_object) {
        let nested = extract_object_overrides(defaults)?;
        if let Some(model) = nested.model {
            overrides.model = Some(model);
        }
        if let Some(mode) = nested.json_mode {
            overrides.json_mode = Some(mode);
        }
    }
    Ok(overrides)
}

fn extract_top_level_overrides(value: &Value) -> Result<AiOverrides, AiError> {
    let Some(object) = value.as_object() else {
        return Ok(AiOverrides::default());
    };
    extract_object_overrides(object)
}

fn extract_object_overrides(object: &Map<String, Value>) -> Result<AiOverrides, AiError> {
    let mut overrides = AiOverrides::default();
    if let Some(model) = object.get("model") {
        overrides.model = parse_model_override(model)?;
    }
    if let Some(mode) = object.get("json_mode") {
        overrides.json_mode = parse_json_mode_override(mode)?;
    }
    if let Some(ai) = object.get("ai").and_then(Value::as_object) {
        if let Some(model) = ai.get("model") {
            overrides.model = parse_model_override(model)?;
        }
        if let Some(mode) = ai.get("json_mode") {
            overrides.json_mode = parse_json_mode_override(mode)?;
        }
    }
    Ok(overrides)
}

fn parse_model_override(value: &Value) -> Result<Option<String>, AiError> {
    match value {
        Value::Null => Ok(None),
        Value::String(model) => {
            let trimmed = model.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        other => Err(AiError::Config(format!(
            "model override must be a string or null, got {other}"
        ))),
    }
}

fn parse_json_mode_override(value: &Value) -> Result<Option<JsonMode>, AiError> {
    match value {
        Value::Null => Ok(None),
        Value::String(mode) => JsonMode::parse(mode.trim())
            .map(Some)
            .ok_or_else(|| {
                AiError::Config(format!(
                    "unknown json_mode override '{mode}' (expected auto|json_object|json_schema|prompt_only)"
                ))
            }),
        other => Err(AiError::Config(format!(
            "json_mode override must be a string or null, got {other}"
        ))),
    }
}
