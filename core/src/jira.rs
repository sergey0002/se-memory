//! Built-in Jira polling connector driver (task 26, spec §12.3, FR-3.6,
//! audit X-S5/B7).
//!
//! The data-only plugin in `plugins/jira_connector/` owns tables, property
//! mapping schemas and the declarative `get_issue` MCP tool. HTTP access,
//! pagination, scheduling and event production live here in the core and are
//! enabled by the core `connectors.jira` config section. The MVP is
//! polling-only (no webhook); credentials come exclusively from environment
//! variable names configured in the plugin config and are never logged or
//! embedded in errors.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::backfill::driver::{ConnectorDriver, DriverError, DriverMode, DriverStatus};
use crate::backfill::store::set_chat_watermark;
use crate::config::{EnvLookup, resolve_secret};
use crate::db::DbPool;
use crate::hooks::HookEngine;
use crate::ingest::{Ingestor, NormalizedEvent};
use crate::plugin_api::{PluginApi, Row, TaskContext};
use crate::plugins::{self, PluginDescriptor};
use crate::projects::ProjectRepository;
use crate::repo::{Chat, FileRecord, Repository, Source};

const EVENT_SOURCE_TYPE: &str = "jira";
const EVENT_PROVENANCE: &str = "live";
const RESPONSE_EXCERPT_LIMIT: usize = 400;
const BASE_JIRA_FIELDS: &str = "summary,description,status,assignee,priority,issuetype,reporter,created,updated,attachment,project";

fn default_sprint_field() -> Option<String> {
    Some("customfield_10020".to_string())
}

fn search_fields(settings: &JiraSettings) -> String {
    match settings
        .sprint_field
        .as_deref()
        .map(str::trim)
        .filter(|field| !field.is_empty())
    {
        Some(field) => format!("{BASE_JIRA_FIELDS},{field}"),
        None => BASE_JIRA_FIELDS.to_string(),
    }
}

/// Which Jira deployment API/auth style is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JiraInstanceType {
    /// Jira Cloud REST API v3, HTTP Basic (email + API token).
    Cloud,
    /// Jira Server/Data Center REST API v2, Bearer personal access token.
    ServerDc,
}

impl JiraInstanceType {
    pub fn api_version(self) -> &'static str {
        match self {
            JiraInstanceType::Cloud => "3",
            JiraInstanceType::ServerDc => "2",
        }
    }
}

/// Parsed `plugins/jira_connector/config.yaml` defaults. Secret *values* are
/// never stored here, only environment variable names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JiraSettings {
    pub instance_type: JiraInstanceType,
    pub base_url: String,
    pub email_env: String,
    pub api_token_env: String,
    pub personal_access_token_env: String,
    pub jql: String,
    /// Jira custom field id holding sprint(s); `None` disables sprint mapping.
    #[serde(default = "default_sprint_field")]
    pub sprint_field: Option<String>,
    pub poll_interval_s: u64,
    pub request_timeout_s: u64,
    pub page_size: u32,
    pub max_attachment_bytes: u64,
    #[serde(default)]
    pub project_bindings: BTreeMap<String, String>,
}

impl JiraSettings {
    /// Load and validate the instance settings from the plugin directory.
    pub fn from_descriptor(descriptor: &PluginDescriptor) -> Result<Self, JiraError> {
        plugins::validate_plugin_config(descriptor)
            .map_err(|error| JiraError::Config(error.to_string()))?;
        let value = plugins::config_get(descriptor, None, None, None)
            .map_err(|error| JiraError::Config(error.to_string()))?;
        let settings: JiraSettings = serde_json::from_value(value)
            .map_err(|error| JiraError::Config(format!("invalid Jira plugin config: {error}")))?;
        settings.validate()?;
        Ok(settings)
    }

    pub fn validate(&self) -> Result<(), JiraError> {
        validate_base_url(&self.base_url)?;
        if self.jql.trim().is_empty() {
            return Err(JiraError::Config("jql must not be empty".into()));
        }
        if let Some(field) = &self.sprint_field
            && field.trim().is_empty()
        {
            return Err(JiraError::Config(
                "sprint_field must not be empty when set".into(),
            ));
        }
        if self.poll_interval_s == 0 {
            return Err(JiraError::Config(
                "poll_interval_s must be greater than zero".into(),
            ));
        }
        if self.request_timeout_s == 0 {
            return Err(JiraError::Config(
                "request_timeout_s must be greater than zero".into(),
            ));
        }
        if !(1..=100).contains(&self.page_size) {
            return Err(JiraError::Config(
                "page_size must be between 1 and 100".into(),
            ));
        }
        if self.max_attachment_bytes == 0 {
            return Err(JiraError::Config(
                "max_attachment_bytes must be greater than zero".into(),
            ));
        }
        match self.instance_type {
            JiraInstanceType::Cloud => {
                if self.email_env.trim().is_empty() || self.api_token_env.trim().is_empty() {
                    return Err(JiraError::Config(
                        "cloud instance requires email_env and api_token_env".into(),
                    ));
                }
            }
            JiraInstanceType::ServerDc => {
                if self.personal_access_token_env.trim().is_empty() {
                    return Err(JiraError::Config(
                        "server_dc instance requires personal_access_token_env".into(),
                    ));
                }
            }
        }
        for (project_key, project_id) in &self.project_bindings {
            if project_key.trim().is_empty() || project_id.trim().is_empty() {
                return Err(JiraError::Config(
                    "project_bindings keys and values must not be empty".into(),
                ));
            }
        }
        Ok(())
    }
}

fn validate_base_url(base_url: &str) -> Result<(), JiraError> {
    let trimmed = base_url.trim();
    if trimmed.chars().any(char::is_whitespace) {
        return Err(JiraError::Config(
            "base_url must not contain whitespace".into(),
        ));
    }
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|_| JiraError::Config("base_url must be a valid http(s) URL".into()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(JiraError::Config(
            "base_url must start with http:// or https://".into(),
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(JiraError::Config("base_url is missing a host".into()));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(JiraError::Config(
            "base_url must be a plain http(s) URL without credentials, query or fragment".into(),
        ));
    }
    Ok(())
}

/// Resolved Jira credentials. `Debug` is redacted and the values are never
/// placed into errors, logs, state or API responses.
#[derive(Clone)]
pub enum JiraAuth {
    Cloud { email: String, api_token: String },
    ServerDc { personal_access_token: String },
}

impl fmt::Debug for JiraAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JiraAuth::Cloud { .. } => f.write_str("JiraAuth::Cloud { [REDACTED] }"),
            JiraAuth::ServerDc { .. } => f.write_str("JiraAuth::ServerDc { [REDACTED] }"),
        }
    }
}

impl JiraAuth {
    /// Resolve credentials from the environment names in `settings`.
    pub fn resolve(settings: &JiraSettings, lookup: EnvLookup<'_>) -> Result<Self, JiraError> {
        fn require_env(name: &str, lookup: EnvLookup<'_>) -> Result<String, JiraError> {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err(JiraError::MissingCredentials(
                    "environment variable name is empty".into(),
                ));
            }
            resolve_secret(trimmed, lookup)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    JiraError::MissingCredentials(format!(
                        "environment variable '{trimmed}' is not set"
                    ))
                })
        }
        match settings.instance_type {
            JiraInstanceType::Cloud => Ok(JiraAuth::Cloud {
                email: require_env(&settings.email_env, lookup)?,
                api_token: require_env(&settings.api_token_env, lookup)?,
            }),
            JiraInstanceType::ServerDc => Ok(JiraAuth::ServerDc {
                personal_access_token: require_env(&settings.personal_access_token_env, lookup)?,
            }),
        }
    }

    fn apply(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match self {
            JiraAuth::Cloud { email, api_token } => builder.basic_auth(email, Some(api_token)),
            JiraAuth::ServerDc {
                personal_access_token,
            } => builder.bearer_auth(personal_access_token),
        }
    }

    fn secrets(&self) -> Vec<&str> {
        match self {
            JiraAuth::Cloud { email, api_token } => vec![email.as_str(), api_token.as_str()],
            JiraAuth::ServerDc {
                personal_access_token,
            } => vec![personal_access_token.as_str()],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JiraError {
    #[error("Jira credentials are not configured: {0}")]
    MissingCredentials(String),
    #[error("invalid Jira connector config: {0}")]
    Config(String),
    #[error("Jira request timed out after {timeout_s}s")]
    Timeout { timeout_s: u64 },
    #[error("Jira transport error: {0}")]
    Transport(String),
    #[error("Jira API returned HTTP {status}")]
    HttpStatus { status: u16 },
    #[error("invalid Jira response: {0}")]
    InvalidResponse(String),
    #[error("Jira ingest failed: {0}")]
    Ingest(String),
    #[error("Jira plugin mapping failed: {0}")]
    Plugin(String),
    #[error("Jira storage failed: {0}")]
    Storage(String),
    #[error("Jira connector is not installed or enabled: {0}")]
    PluginUnavailable(String),
    #[error("Jira connector stopped")]
    Shutdown,
}

impl JiraError {
    pub fn is_retryable(&self) -> bool {
        match self {
            JiraError::Timeout { .. } | JiraError::Transport(_) => true,
            JiraError::HttpStatus { status } => *status == 429 || *status >= 500,
            _ => false,
        }
    }
}

fn map_io(context: &str, error: std::io::Error) -> JiraError {
    JiraError::Storage(format!("{context}: {error}"))
}

fn sanitize_diagnostic(input: &str, secrets: &[&str]) -> String {
    // Redact URLs first (using a real URL parser) so secret placeholders such
    // as `[REDACTED]` cannot truncate URL parsing and leave query/userinfo.
    let url_re = Regex::new(r#"https?://[^\s<>"']+"#).expect("static URL regex");
    let mut sanitized = url_re
        .replace_all(input, |captures: &regex::Captures<'_>| {
            sanitize_url(&captures[0])
        })
        .into_owned();
    for secret in secrets {
        if !secret.is_empty() {
            sanitized = sanitized.replace(secret, "[REDACTED]");
        }
    }
    let redact_re =
        Regex::new(r"(?i)(bearer|basic)\s+[A-Za-z0-9_\-\.=+/]+").expect("static auth regex");
    sanitized = redact_re
        .replace_all(&sanitized, "$1 [REDACTED]")
        .into_owned();
    if sanitized.chars().count() > RESPONSE_EXCERPT_LIMIT {
        sanitized = sanitized.chars().take(RESPONSE_EXCERPT_LIMIT).collect();
        sanitized.push_str("...(truncated)");
    }
    sanitized
}

fn sanitize_url(raw: &str) -> String {
    let trimmed = raw.trim_end_matches(['.', ',', ';']);
    match reqwest::Url::parse(trimmed) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => {
            if let Some((scheme, rest)) = trimmed.split_once("://") {
                let authority_end = rest.find('/').unwrap_or(rest.len());
                let (authority, path) = rest.split_at(authority_end);
                let host = authority
                    .rsplit_once('@')
                    .map(|(_, host)| host)
                    .unwrap_or(authority);
                let path = path.split(['?', '#']).next().unwrap_or(path);
                format!("{scheme}://{host}{path}")
            } else {
                trimmed
                    .split(['?', '#'])
                    .next()
                    .unwrap_or(trimmed)
                    .to_string()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Origin {
    scheme: String,
    host: String,
    port: Option<u16>,
}

fn origin_of(url: &reqwest::Url) -> Option<Origin> {
    let host = url.host_str()?.to_ascii_lowercase();
    Some(Origin {
        scheme: url.scheme().to_ascii_lowercase(),
        host,
        port: url.port_or_known_default(),
    })
}

fn same_origin(base: &Origin, target: &reqwest::Url) -> bool {
    origin_of(target).as_ref() == Some(base)
}

#[allow(deprecated)] // ring is used to avoid the aws-lc/cmake build dependency
pub(crate) fn install_rustls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// One search page (supports `startAt`/`maxResults` and Cloud
/// `nextPageToken`/`isLast`).
#[derive(Debug, Clone)]
struct JiraSearchPage {
    issues: Vec<Value>,
    start_at: usize,
    total: Option<i64>,
    next_page_token: Option<String>,
    is_last: Option<bool>,
}

/// Minimal Jira REST HTTP client. One `JiraClient` is cheaply cloneable.
#[derive(Clone)]
pub struct JiraClient {
    base_url: String,
    base_origin: Origin,
    instance_type: JiraInstanceType,
    auth: JiraAuth,
    http: reqwest::Client,
    timeout_s: u64,
    page_size: usize,
    max_attachment_bytes: u64,
    fields: String,
}

impl fmt::Debug for JiraClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JiraClient")
            .field("base_url", &sanitize_url(&self.base_url))
            .field("instance_type", &self.instance_type)
            .field("auth", &"[REDACTED]")
            .finish()
    }
}

impl JiraClient {
    pub fn new(settings: &JiraSettings, auth: JiraAuth) -> Result<Self, JiraError> {
        settings.validate()?;
        let base_url = settings.base_url.trim().trim_end_matches('/').to_string();
        let base = reqwest::Url::parse(&base_url)
            .map_err(|error| JiraError::Config(format!("invalid base_url: {error}")))?;
        let base_origin = origin_of(&base)
            .ok_or_else(|| JiraError::Config("base_url is missing a host".into()))?;
        // rustls-no-provider requires an installed CryptoProvider; the `jira`
        // feature enables rustls with the ring provider.
        install_rustls_provider();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(settings.request_timeout_s))
            // Do not follow redirects: this guarantees Authorization is never
            // forwarded to a redirect target (and Jira API normally answers
            // directly or redirects same-origin for browsers only).
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| {
                JiraError::Config(format!(
                    "failed to build HTTP client: {}",
                    sanitize_diagnostic(&error.to_string(), &auth.secrets())
                ))
            })?;
        Ok(Self {
            base_url,
            base_origin,
            instance_type: settings.instance_type,
            auth,
            http,
            timeout_s: settings.request_timeout_s,
            page_size: settings.page_size as usize,
            max_attachment_bytes: settings.max_attachment_bytes,
            fields: search_fields(settings),
        })
    }

    fn api_url(&self, path: &str) -> String {
        format!(
            "{}/rest/api/{}/{}",
            self.base_url,
            self.instance_type.api_version(),
            path
        )
    }

    fn map_transport(&self, error: reqwest::Error) -> JiraError {
        if error.is_timeout() {
            JiraError::Timeout {
                timeout_s: self.timeout_s,
            }
        } else {
            let secrets = self.auth.secrets();
            JiraError::Transport(sanitize_diagnostic(&error.to_string(), &secrets))
        }
    }

    async fn get_json(&self, url: &str, query: &[(&str, String)]) -> Result<Value, JiraError> {
        let builder = self.http.get(url).query(query);
        let response = self
            .auth
            .apply(builder)
            .send()
            .await
            .map_err(|error| self.map_transport(error))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(JiraError::HttpStatus { status });
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| self.map_transport(error))?;
        serde_json::from_slice(&bytes)
            .map_err(|error| JiraError::InvalidResponse(format!("invalid JSON: {error}")))
    }

    async fn search_page_cloud_jql(
        &self,
        jql: &str,
        max_results: usize,
        next_page_token: Option<&str>,
    ) -> Result<JiraSearchPage, JiraError> {
        let mut query = vec![
            ("jql", jql.to_string()),
            ("maxResults", max_results.to_string()),
            ("fields", self.fields.clone()),
        ];
        if let Some(token) = next_page_token {
            query.push(("nextPageToken", token.to_string()));
        }
        let value = self.get_json(&self.api_url("search/jql"), &query).await?;
        let issues = value
            .get("issues")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                JiraError::InvalidResponse("search response is missing 'issues' array".into())
            })?;
        Ok(JiraSearchPage {
            issues,
            start_at: 0,
            total: None,
            next_page_token: value
                .get("nextPageToken")
                .and_then(Value::as_str)
                .filter(|token| !token.is_empty())
                .map(str::to_owned),
            is_last: value.get("isLast").and_then(Value::as_bool),
        })
    }

    async fn search_page_legacy(
        &self,
        jql: &str,
        start_at: usize,
        max_results: usize,
    ) -> Result<JiraSearchPage, JiraError> {
        let query = vec![
            ("jql", jql.to_string()),
            ("startAt", start_at.to_string()),
            ("maxResults", max_results.to_string()),
            ("fields", self.fields.clone()),
        ];
        let value = self.get_json(&self.api_url("search"), &query).await?;
        let issues = value
            .get("issues")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                JiraError::InvalidResponse("search response is missing 'issues' array".into())
            })?;
        let response_start = value
            .get("startAt")
            .and_then(Value::as_u64)
            .map(|n| n as usize)
            .unwrap_or(start_at);
        Ok(JiraSearchPage {
            issues,
            start_at: response_start,
            total: value.get("total").and_then(Value::as_i64),
            next_page_token: value
                .get("nextPageToken")
                .and_then(Value::as_str)
                .filter(|token| !token.is_empty())
                .map(str::to_owned),
            is_last: value.get("isLast").and_then(Value::as_bool),
        })
    }

    async fn search_all_cloud_jql(&self, jql: &str) -> Result<Vec<Value>, JiraError> {
        let mut issues = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..1000 {
            let page = self
                .search_page_cloud_jql(jql, self.page_size, token.as_deref())
                .await?;
            let count = page.issues.len();
            issues.extend(page.issues);
            if count == 0 || page.is_last == Some(true) {
                break;
            }
            match page.next_page_token {
                Some(next) if token.as_deref() != Some(next.as_str()) => token = Some(next),
                _ => break,
            }
        }
        Ok(issues)
    }

    async fn search_all_legacy(&self, jql: &str) -> Result<Vec<Value>, JiraError> {
        let mut issues = Vec::new();
        let mut start_at = 0usize;
        for _ in 0..1000 {
            let page = self
                .search_page_legacy(jql, start_at, self.page_size)
                .await?;
            let count = page.issues.len();
            issues.extend(page.issues);
            if count == 0 {
                break;
            }
            let Some(next_start) = page.start_at.checked_add(count) else {
                break;
            };
            if let Some(total) = page.total
                && next_start as i64 >= total
            {
                break;
            }
            // Without a total (and possibly without maxResults in the
            // response) a truncated page is not proof of the end; keep
            // requesting startAt until an empty page is returned.
            if next_start <= start_at {
                break;
            }
            start_at = next_start;
        }
        Ok(issues)
    }

    /// Fetch all issues matching the configured JQL. Cloud uses the new
    /// `/rest/api/3/search/jql` endpoint (`nextPageToken`/`isLast`) with a
    /// fallback to legacy `/rest/api/3/search` on 404/410; Server/DC uses
    /// `/rest/api/2/search` with `startAt`/`maxResults`.
    pub async fn search_all_issues(&self, jql: &str) -> Result<Vec<Value>, JiraError> {
        if self.instance_type == JiraInstanceType::Cloud {
            match self.search_all_cloud_jql(jql).await {
                Ok(issues) => return Ok(issues),
                Err(JiraError::HttpStatus { status }) if status == 404 || status == 410 => {
                    tracing::warn!(
                        plugin = "jira_connector",
                        status,
                        "Jira Cloud /search/jql unavailable; falling back to legacy /search"
                    );
                }
                Err(error) => return Err(error),
            }
        }
        self.search_all_legacy(jql).await
    }

    /// Fetch all comments of one issue (`/rest/api/{v}/issue/{key}/comment`).
    pub async fn fetch_comments(&self, issue_key: &str) -> Result<Vec<Value>, JiraError> {
        let encoded_key = encode_issue_key(issue_key)?;
        let url = self.api_url(&format!("issue/{encoded_key}/comment"));
        let mut comments = Vec::new();
        let mut start_at = 0usize;
        for _ in 0..1000 {
            let query = vec![
                ("startAt", start_at.to_string()),
                ("maxResults", self.page_size.to_string()),
            ];
            let value = self.get_json(&url, &query).await?;
            let page = value
                .get("comments")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let count = page.len();
            comments.extend(page);
            if count == 0 {
                break;
            }
            let response_start = value
                .get("startAt")
                .and_then(Value::as_i64)
                .map(|n| n.max(0) as usize)
                .unwrap_or(start_at);
            let response_max = value
                .get("maxResults")
                .and_then(Value::as_i64)
                .map(|n| n.max(1) as usize)
                .unwrap_or(self.page_size);
            let next = response_start + count;
            if let Some(total) = value.get("total").and_then(Value::as_i64) {
                if next as i64 >= total {
                    break;
                }
            } else if count < response_max {
                break;
            }
            if next <= start_at {
                break;
            }
            start_at = next;
        }
        Ok(comments)
    }

    /// Download an attachment. Authorization is sent only to the exact
    /// configured origin (scheme/host/effective port); cross-origin URLs and
    /// redirects never receive credentials. The body is streamed with a hard
    /// `max_attachment_bytes` ceiling.
    pub async fn download_attachment(
        &self,
        url: &str,
    ) -> Result<(Vec<u8>, Option<String>), JiraError> {
        let parsed = reqwest::Url::parse(url).map_err(|error| {
            JiraError::InvalidResponse(format!("invalid attachment content URL: {error}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(JiraError::InvalidResponse(
                "attachment content URL must be http(s)".into(),
            ));
        }
        let mut target = parsed;
        let _ = target.set_username("");
        let _ = target.set_password(None);
        target.set_fragment(None);
        let send_auth = same_origin(&self.base_origin, &target);
        let mut builder = self.http.get(target);
        if send_auth {
            builder = self.auth.apply(builder);
        }
        let mut response = builder
            .send()
            .await
            .map_err(|error| self.map_transport(error))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(JiraError::HttpStatus { status });
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| value.split(';').next().unwrap_or(value).trim().to_string())
            .filter(|value| !value.is_empty());
        if let Some(length) = response.content_length()
            && length > self.max_attachment_bytes
        {
            return Err(JiraError::InvalidResponse(format!(
                "attachment exceeds max_attachment_bytes ({})",
                self.max_attachment_bytes
            )));
        }
        let mut bytes: Vec<u8> = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| self.map_transport(error))?
        {
            if bytes.len() as u64 + chunk.len() as u64 > self.max_attachment_bytes {
                return Err(JiraError::InvalidResponse(format!(
                    "attachment exceeds max_attachment_bytes ({})",
                    self.max_attachment_bytes
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok((bytes, content_type))
    }
}

fn encode_issue_key(issue_key: &str) -> Result<String, JiraError> {
    let trimmed = issue_key.trim();
    if trimmed.is_empty()
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(JiraError::InvalidResponse(format!(
            "invalid Jira issue key '{issue_key}'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Event-batch counters for one poll pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct JiraPollStats {
    pub issues_seen: usize,
    pub issues_processed: usize,
    pub issues_skipped: usize,
    pub events_generated: usize,
    pub events_inserted: usize,
    pub messages_projected: usize,
    pub comments_upserted: usize,
    pub attachments_skipped: usize,
}

/// Construction parameters for [`JiraConnectorDriver`].
pub struct JiraDriverContext {
    pub source_id: String,
    pub descriptor: PluginDescriptor,
    pub settings: JiraSettings,
    pub auth: JiraAuth,
    pub pool: DbPool,
    pub files_dir: PathBuf,
    pub server_name: String,
    pub hooks: Option<HookEngine>,
}

struct ParsedIssue {
    key: String,
    project_key: Option<String>,
    summary: Option<String>,
    description: Option<String>,
    status: Option<String>,
    status_category: Option<String>,
    assignee: Option<String>,
    priority: Option<String>,
    sprint: Option<String>,
    issue_type: Option<String>,
    reporter: Option<String>,
    reporter_sender: String,
    url: Option<String>,
    created_ms: Option<i64>,
    updated_ms: i64,
    attachments: Vec<Value>,
}

struct ExistingIssue {
    status: Option<String>,
    description: Option<String>,
    updated_ts: i64,
}

struct ExistingComment {
    body: String,
    updated_ts: i64,
    event_id: String,
}

/// Built-in Jira polling connector driver implementing [`ConnectorDriver`].
pub struct JiraConnectorDriver {
    source_id: String,
    settings: JiraSettings,
    client: JiraClient,
    pool: DbPool,
    files_dir: PathBuf,
    server_name: String,
    hooks: Option<HookEngine>,
    plugin_api: PluginApi,
    started: AtomicBool,
    stop_tx: watch::Sender<bool>,
}

impl fmt::Debug for JiraConnectorDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JiraConnectorDriver")
            .field("source_id", &self.source_id)
            .field("base_url", &sanitize_url(&self.settings.base_url))
            .field("instance_type", &self.settings.instance_type)
            .field("started", &self.started.load(Ordering::SeqCst))
            .finish()
    }
}

impl JiraConnectorDriver {
    pub fn new(ctx: JiraDriverContext) -> Result<Self, JiraError> {
        let client = JiraClient::new(&ctx.settings, ctx.auth)?;
        let plugin_api =
            PluginApi::from_descriptor(&ctx.descriptor, ctx.pool.clone(), ctx.hooks.clone())
                .map_err(|error| JiraError::Plugin(error.to_string()))?
                .with_context(TaskContext::new().insert("source_id", ctx.source_id.clone()));
        let (stop_tx, _) = watch::channel(false);
        Ok(Self {
            source_id: ctx.source_id,
            settings: ctx.settings,
            client,
            pool: ctx.pool,
            files_dir: ctx.files_dir,
            server_name: ctx.server_name,
            hooks: ctx.hooks,
            plugin_api,
            started: AtomicBool::new(false),
            stop_tx,
        })
    }

    pub fn settings(&self) -> &JiraSettings {
        &self.settings
    }

    pub fn source_id(&self) -> &str {
        &self.source_id
    }

    /// One polling increment: search JQL, ingest changed issues and advance
    /// each issue's cursor only after all processing succeeded.
    pub async fn poll_once(&self) -> Result<JiraPollStats, JiraError> {
        let issues = self.client.search_all_issues(&self.settings.jql).await?;
        let mut stats = JiraPollStats {
            issues_seen: issues.len(),
            ..JiraPollStats::default()
        };
        let mut source_ready = false;
        let repo = Repository::new(&self.pool);
        for issue_value in issues {
            let issue = parse_issue(&issue_value, &self.settings)?;
            let existing_chat = self.find_chat_by_external(&issue.key).await?;
            let cursor = existing_chat
                .as_ref()
                .and_then(|(_, cursor)| cursor.as_deref())
                .and_then(|raw| raw.trim().parse::<i64>().ok());
            let existing_issue = self.load_existing_issue(&issue.key).await?;
            let will_skip = existing_issue.as_ref().is_some_and(|existing| {
                cursor.is_some_and(|cursor| cursor >= issue.updated_ms)
                    && existing.updated_ts >= issue.updated_ms
            });
            if will_skip {
                // Project bindings can change in config without a Jira
                // `updated` bump; keep existing issue chats re-bound.
                if let Some((chat_id, _)) = &existing_chat {
                    self.bind_project(chat_id, &issue).await?;
                }
                stats.issues_skipped += 1;
                continue;
            }
            let now = chrono::Utc::now().to_rfc3339();
            if !source_ready {
                repo.upsert_source(&Source {
                    source_id: self.source_id.clone(),
                    source_type: EVENT_SOURCE_TYPE.to_string(),
                    external_id: Some(self.source_id.clone()),
                    display_name: Some("Jira".to_string()),
                    avatar_sha256: None,
                    config: None,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                })
                .await
                .map_err(|error| JiraError::Storage(error.to_string()))?;
                source_ready = true;
            }
            let chat_id = self
                .ensure_issue_chat(
                    &issue,
                    existing_chat.as_ref().map(|(chat_id, _)| chat_id.clone()),
                )
                .await?;
            self.bind_project(&chat_id, &issue).await?;

            let comments = self.client.fetch_comments(&issue.key).await?;
            let existing_comments = self.load_existing_comments(&issue.key).await?;

            let mut envelopes: Vec<Value> = Vec::new();
            let mut comment_upserts: Vec<Value> = Vec::new();
            let mut attachment_jobs: Vec<AttachmentJob> = Vec::new();

            // Description (comment message; edits and clears via m.replace).
            let desc_base_event_id = format!("jira:{}:{}:desc", self.source_id, issue.key);
            let old_description = existing_issue
                .as_ref()
                .and_then(|existing| existing.description.clone())
                .unwrap_or_default();
            let new_description = issue.description.as_deref().unwrap_or("");
            if existing_issue.is_none() {
                if !new_description.trim().is_empty() {
                    let ts = issue.created_ms.unwrap_or(issue.updated_ms).max(0);
                    envelopes.push(envelope(
                        &desc_base_event_id,
                        &issue.key,
                        &issue.reporter_sender,
                        "m.room.message",
                        ts,
                        json!({
                            "msgtype": "comment",
                            "body": new_description,
                            "jira_issue": issue.key,
                            "jira_kind": "description",
                        }),
                    ));
                }
            } else if old_description != new_description {
                let base_exists = self.event_exists(&desc_base_event_id).await?;
                if !base_exists {
                    if !new_description.trim().is_empty() {
                        let ts = issue.created_ms.unwrap_or(issue.updated_ms).max(0);
                        envelopes.push(envelope(
                            &desc_base_event_id,
                            &issue.key,
                            &issue.reporter_sender,
                            "m.room.message",
                            ts,
                            json!({
                                "msgtype": "comment",
                                "body": new_description,
                                "jira_issue": issue.key,
                                "jira_kind": "description",
                            }),
                        ));
                    }
                } else {
                    let edit_id = format!(
                        "jira:{}:{}:desc:edit:{}:{}",
                        self.source_id,
                        issue.key,
                        issue.updated_ms,
                        content_hash(new_description)
                    );
                    envelopes.push(replacement_envelope(
                        &edit_id,
                        &issue.key,
                        &issue.reporter_sender,
                        issue.updated_ms.max(0),
                        &desc_base_event_id,
                        new_description,
                    ));
                }
            }

            // Comments (Jira REST comment model has no attachments field).
            for comment in &comments {
                let comment_id = match value_string(comment.get("id")) {
                    Some(id) => id,
                    None => continue,
                };
                let body = comment.get("body").map(jira_text).unwrap_or_default();
                let author_obj = comment.get("author");
                let author_name = author_obj.and_then(display_or_name);
                let author_id = author_obj
                    .and_then(account_or_name)
                    .or_else(|| author_name.clone())
                    .unwrap_or_else(|| "unknown".to_string());
                let sender = format!("jira:user:{}", sender_token(&author_id));
                let created_ms =
                    parse_jira_time(comment.get("created")).unwrap_or(issue.updated_ms);
                let updated_ms = parse_jira_time(comment.get("updated")).unwrap_or(created_ms);
                let base_event_id = format!(
                    "jira:{}:{}:comment:{}",
                    self.source_id, issue.key, comment_id
                );
                match existing_comments.get(&comment_id) {
                    None => {
                        envelopes.push(envelope(
                            &base_event_id,
                            &issue.key,
                            &sender,
                            "m.room.message",
                            created_ms,
                            json!({
                                "msgtype": "comment",
                                "body": body,
                                "jira_issue": issue.key,
                                "jira_comment_id": comment_id,
                            }),
                        ));
                    }
                    Some(existing) if existing.updated_ts < updated_ms || existing.body != body => {
                        let edit_id = format!(
                            "{}:edit:{}:{}",
                            base_event_id,
                            updated_ms,
                            content_hash(&body)
                        );
                        envelopes.push(replacement_envelope(
                            &edit_id,
                            &issue.key,
                            &sender,
                            updated_ms,
                            &existing.event_id,
                            &body,
                        ));
                    }
                    Some(_) => {}
                }
                comment_upserts.push(json!({
                    "issue_key": issue.key,
                    "comment_id": comment_id,
                    "author": author_name,
                    "body": body,
                    "created_ts": created_ms,
                    "updated_ts": updated_ms,
                    "event_id": base_event_id,
                }));
            }

            // Status transition system message.
            if let Some(status) = issue.status.as_deref() {
                let old_status = existing_issue
                    .as_ref()
                    .and_then(|existing| existing.status.as_deref());
                let changed = match existing_issue.as_ref() {
                    None => true,
                    Some(existing) => existing.status.as_deref() != Some(status),
                };
                if changed {
                    let ts = issue.updated_ms.max(0);
                    let body = match (existing_issue.as_ref(), old_status) {
                        (Some(_), Some(old)) => format!("Status changed: {old} -> {status}"),
                        _ => format!("Issue status: {status}"),
                    };
                    let event_id = format!(
                        "jira:{}:{}:status:{}:{}",
                        self.source_id,
                        issue.key,
                        issue.updated_ms,
                        content_hash(&body)
                    );
                    envelopes.push(envelope(
                        &event_id,
                        &issue.key,
                        "jira:system",
                        "m.room.message",
                        ts,
                        json!({"msgtype": "system", "body": body, "jira_issue": issue.key}),
                    ));
                }
            }

            // Issue attachments.
            for attachment in &issue.attachments {
                let att_id = value_string(attachment.get("id")).unwrap_or_else(|| {
                    value_string(attachment.get("filename")).unwrap_or_default()
                });
                if att_id.is_empty() {
                    continue;
                }
                let event_id = format!(
                    "jira:{}:{}:attachment:{}",
                    self.source_id, issue.key, att_id
                );
                attachment_jobs.push(AttachmentJob {
                    event_id,
                    issue_key: issue.key.clone(),
                    attachment: attachment.clone(),
                    sender: issue.reporter_sender.clone(),
                    fallback_ts: issue.updated_ms,
                    extra_content: json!({
                        "jira_issue": issue.key,
                        "jira_attachment_id": att_id,
                    }),
                });
            }

            // Process new attachments (skip downloads for already-ingested
            // attachment events; retries remain idempotent via event_id).
            for job in attachment_jobs {
                if self.event_exists(&job.event_id).await? {
                    continue;
                }
                match self.build_attachment_envelope(&job).await {
                    Ok(Some(envelope)) => envelopes.push(envelope),
                    Ok(None) => {
                        stats.attachments_skipped += 1;
                    }
                    Err(error) => {
                        // A broken/missing/oversized attachment must not block
                        // the issue, other attachments/issues or the cursor.
                        stats.attachments_skipped += 1;
                        tracing::warn!(
                            plugin = "jira_connector",
                            source_id = %self.source_id,
                            issue_key = %job.issue_key,
                            event_id = %job.event_id,
                            error = %error,
                            "Jira attachment skipped"
                        );
                    }
                }
            }

            envelopes.sort_by(|left, right| {
                let left_ts = left
                    .get("origin_server_ts")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let right_ts = right
                    .get("origin_server_ts")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                left_ts.cmp(&right_ts).then_with(|| {
                    left.get("event_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .cmp(
                            right
                                .get("event_id")
                                .and_then(Value::as_str)
                                .unwrap_or_default(),
                        )
                })
            });
            let mut events = Vec::with_capacity(envelopes.len());
            for envelope in envelopes {
                events.push(
                    NormalizedEvent::from_matrix(&self.source_id, EVENT_PROVENANCE, envelope, None)
                        .map_err(|error| JiraError::Ingest(error.to_string()))?,
                );
            }
            stats.events_generated += events.len();
            if !events.is_empty() {
                let report = match &self.hooks {
                    Some(hooks) => Ingestor::with_hooks(&self.pool, hooks.clone())
                        .ingest(&self.source_id, EVENT_PROVENANCE, &events)
                        .await
                        .map_err(|error| JiraError::Ingest(error.to_string()))?,
                    None => Ingestor::new(&self.pool)
                        .ingest(&self.source_id, EVENT_PROVENANCE, &events)
                        .await
                        .map_err(|error| JiraError::Ingest(error.to_string()))?,
                };
                stats.events_inserted += report.inserted_events;
                stats.messages_projected += report.projected_messages;
            }

            for comment in comment_upserts {
                self.plugin_api
                    .insert_mapped("comment", "jira_connector_comments", &comment)
                    .await
                    .map_err(|error| JiraError::Plugin(error.to_string()))?;
                stats.comments_upserted += 1;
            }
            let issue_payload = json!({
                "issue_key": issue.key,
                "project_key": issue.project_key,
                "summary": issue.summary,
                "status": issue.status,
                "status_category": issue.status_category,
                "assignee": issue.assignee,
                "priority": issue.priority,
                "sprint": issue.sprint,
                "issue_type": issue.issue_type,
                "reporter": issue.reporter,
                "description": issue.description,
                "url": issue.url,
                "updated_ts": issue.updated_ms,
            });
            self.plugin_api
                .insert_mapped("issue", "jira_connector_issues", &issue_payload)
                .await
                .map_err(|error| JiraError::Plugin(error.to_string()))?;
            let cursor = issue.updated_ms.to_string();
            set_chat_watermark(&self.pool, &chat_id, Some(cursor.as_str()))
                .await
                .map_err(|error| JiraError::Storage(error.to_string()))?;
            stats.issues_processed += 1;
        }
        Ok(stats)
    }

    /// Polling loop with graceful shutdown and retryable-error backoff. The
    /// loop never logs credentials; each error is sanitized upstream.
    pub async fn run_polling(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        self.started.store(true, Ordering::SeqCst);
        let mut stop_rx = self.stop_tx.subscribe();
        let base_interval = Duration::from_secs(self.settings.poll_interval_s.max(1));
        let mut backoff = base_interval;
        loop {
            if *shutdown.borrow() || *stop_rx.borrow() {
                break;
            }
            let result = tokio::select! {
                result = self.poll_once() => result,
                _ = wait_for_any_stop(&mut shutdown, &mut stop_rx) => break,
            };
            match result {
                Ok(stats) => {
                    tracing::info!(
                        plugin = "jira_connector",
                        source_id = %self.source_id,
                        issues_seen = stats.issues_seen,
                        issues_processed = stats.issues_processed,
                        issues_skipped = stats.issues_skipped,
                        events_generated = stats.events_generated,
                        attachments_skipped = stats.attachments_skipped,
                        "Jira poll completed"
                    );
                    backoff = base_interval;
                }
                Err(error) => {
                    tracing::warn!(
                        plugin = "jira_connector",
                        source_id = %self.source_id,
                        retryable = error.is_retryable(),
                        error = %error,
                        "Jira poll failed"
                    );
                    backoff = if error.is_retryable() {
                        backoff
                            .saturating_mul(2)
                            .clamp(Duration::from_secs(1), Duration::from_secs(300))
                    } else {
                        base_interval
                    };
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = wait_for_any_stop(&mut shutdown, &mut stop_rx) => break,
            }
        }
        self.started.store(false, Ordering::SeqCst);
    }

    async fn find_chat_by_external(
        &self,
        external_id: &str,
    ) -> Result<Option<(String, Option<String>)>, JiraError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT chat_id, backfill_cursor FROM chats WHERE source_id = {} AND external_id = {}",
            dialect.placeholder(1),
            dialect.placeholder(2)
        );
        let row: Option<(String, Option<String>)> = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(&self.source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(&self.source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(&self.source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await
            }
        }
        .map_err(|error| JiraError::Storage(error.to_string()))?;
        Ok(row)
    }

    async fn event_exists(&self, event_id: &str) -> Result<bool, JiraError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT event_id FROM events WHERE event_id = {}",
            dialect.placeholder(1)
        );
        let row: Option<String> = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::Postgres(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::MySql(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await
            }
        }
        .map_err(|error| JiraError::Storage(error.to_string()))?;
        Ok(row.is_some())
    }

    async fn project_exists(&self, project_id: &str) -> Result<bool, JiraError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT project_id FROM projects WHERE project_id = {}",
            dialect.placeholder(1)
        );
        let row: Option<String> = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(project_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::Postgres(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(project_id)
                    .fetch_optional(pool)
                    .await
            }
            DbPool::MySql(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(project_id)
                    .fetch_optional(pool)
                    .await
            }
        }
        .map_err(|error| JiraError::Storage(error.to_string()))?;
        Ok(row.is_some())
    }

    async fn ensure_issue_chat(
        &self,
        issue: &ParsedIssue,
        existing_chat_id: Option<String>,
    ) -> Result<String, JiraError> {
        let repo = Repository::new(&self.pool);
        let now = chrono::Utc::now().to_rfc3339();
        let title = match issue.summary.as_deref() {
            Some(summary) if !summary.trim().is_empty() => format!("{}: {}", issue.key, summary),
            _ => issue.key.clone(),
        };
        let metadata = serde_json::to_string(&json!({
            "jira_issue_key": issue.key,
            "jira_project_key": issue.project_key,
            "jira_url": issue.url,
        }))
        .unwrap_or_default();
        let chat_id = if let Some(chat_id) = existing_chat_id {
            chat_id
        } else {
            format!("jira:{}:{}", self.source_id, issue.key)
        };
        if let Some(mut chat) = repo
            .get_chat(&chat_id)
            .await
            .map_err(|error| JiraError::Storage(error.to_string()))?
        {
            chat.title = Some(title);
            chat.topic = issue.url.clone();
            chat.metadata = Some(metadata);
            chat.updated_at = now;
            repo.upsert_chat(&chat)
                .await
                .map_err(|error| JiraError::Storage(error.to_string()))?;
        } else {
            let chat = Chat {
                chat_id: chat_id.clone(),
                source_id: self.source_id.clone(),
                external_id: Some(issue.key.clone()),
                chat_type: "issue".to_string(),
                title: Some(title),
                topic: issue.url.clone(),
                avatar_sha256: None,
                is_archived: false,
                last_activity_ts: None,
                backfill_cursor: None,
                metadata: Some(metadata),
                created_at: now.clone(),
                updated_at: now,
            };
            repo.upsert_chat(&chat)
                .await
                .map_err(|error| JiraError::Storage(error.to_string()))?;
        }
        Ok(chat_id)
    }

    async fn current_chat_projects(&self, chat_id: &str) -> Result<Vec<String>, JiraError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT project_id FROM project_chats WHERE chat_id = {} ORDER BY project_id",
            dialect.placeholder(1)
        );
        let rows: Vec<String> = match &self.pool {
            DbPool::Sqlite(pool) => sqlx::query_scalar(&sql).bind(chat_id).fetch_all(pool).await,
            DbPool::Postgres(pool) => sqlx::query_scalar(&sql).bind(chat_id).fetch_all(pool).await,
            DbPool::MySql(pool) => sqlx::query_scalar(&sql).bind(chat_id).fetch_all(pool).await,
        }
        .map_err(|error| JiraError::Storage(error.to_string()))?;
        Ok(rows)
    }

    async fn bind_project(&self, chat_id: &str, issue: &ParsedIssue) -> Result<(), JiraError> {
        let Some(project_key) = issue.project_key.as_deref() else {
            return Ok(());
        };
        let Some(local_project_id) = self.settings.project_bindings.get(project_key) else {
            return Ok(());
        };
        let local_project_id = local_project_id.trim();
        if local_project_id.is_empty() {
            return Ok(());
        }
        if !self.project_exists(local_project_id).await? {
            tracing::warn!(
                plugin = "jira_connector",
                source_id = %self.source_id,
                jira_project = %project_key,
                project_id = %local_project_id,
                "Jira project binding skipped: local project does not exist"
            );
            return Ok(());
        }
        let current = self.current_chat_projects(chat_id).await?;
        if current.len() == 1 && current[0] == local_project_id {
            return Ok(());
        }
        let repository = ProjectRepository::new(&self.pool);
        for existing in current
            .iter()
            .filter(|project_id| project_id.as_str() != local_project_id)
        {
            repository
                .unassign_chat(existing, chat_id, self.hooks.as_ref())
                .await
                .map_err(|error| JiraError::Storage(error.to_string()))?;
        }
        repository
            .assign_chat(local_project_id, chat_id, "primary", self.hooks.as_ref())
            .await
            .map_err(|error| JiraError::Storage(error.to_string()))?;
        Ok(())
    }

    async fn load_existing_issue(
        &self,
        issue_key: &str,
    ) -> Result<Option<ExistingIssue>, JiraError> {
        let rows = self
            .plugin_api
            .query(
                "SELECT status, description, updated_ts FROM jira_connector_issues \
                 WHERE source_id = :source_id AND issue_key = :issue_key LIMIT 10",
                &json!({"issue_key": issue_key}),
            )
            .await
            .map_err(|error| JiraError::Plugin(error.to_string()))?;
        Ok(rows.into_iter().next().map(|row| ExistingIssue {
            status: row_string(&row, "status"),
            description: row_string(&row, "description"),
            updated_ts: row_i64(&row, "updated_ts").unwrap_or(0),
        }))
    }

    async fn load_existing_comments(
        &self,
        issue_key: &str,
    ) -> Result<HashMap<String, ExistingComment>, JiraError> {
        let rows = self
            .plugin_api
            .query(
                "SELECT comment_id, body, updated_ts, event_id FROM jira_connector_comments \
                 WHERE source_id = :source_id AND issue_key = :issue_key LIMIT 10000",
                &json!({"issue_key": issue_key}),
            )
            .await
            .map_err(|error| JiraError::Plugin(error.to_string()))?;
        let mut comments = HashMap::new();
        for row in rows {
            let Some(comment_id) = row_string(&row, "comment_id") else {
                continue;
            };
            comments.insert(
                comment_id,
                ExistingComment {
                    body: row_string(&row, "body").unwrap_or_default(),
                    updated_ts: row_i64(&row, "updated_ts").unwrap_or(0),
                    event_id: row_string(&row, "event_id").unwrap_or_default(),
                },
            );
        }
        Ok(comments)
    }

    async fn build_attachment_envelope(
        &self,
        job: &AttachmentJob,
    ) -> Result<Option<Value>, JiraError> {
        let Some(url) = job
            .attachment
            .get("content")
            .and_then(Value::as_str)
            .filter(|url| !url.is_empty())
        else {
            tracing::warn!(
                plugin = "jira_connector",
                event_id = %job.event_id,
                "Jira attachment has no content URL; skipped"
            );
            return Ok(None);
        };
        let filename = job
            .attachment
            .get("filename")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or("attachment");
        let (bytes, content_type) = self.client.download_attachment(url).await?;
        let sha256 = hex::encode(Sha256::digest(&bytes));
        write_cas_object(&self.files_dir, &sha256, &bytes)?;
        let mime = job
            .attachment
            .get("mimeType")
            .and_then(Value::as_str)
            .filter(|mime| !mime.trim().is_empty())
            .map(str::to_owned)
            .or(content_type)
            .unwrap_or_else(|| "application/octet-stream".to_string());
        let relative_path = cas_relative_path(&sha256);
        let repo = Repository::new(&self.pool);
        let file = FileRecord {
            sha256: sha256.clone(),
            disk_path: relative_path.to_string_lossy().replace('\\', "/"),
            thumb_path: None,
            mime_type: mime.clone(),
            size_bytes: bytes.len() as i64,
            width: None,
            height: None,
            duration_ms: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.insert_file(&file)
            .await
            .map_err(|error| JiraError::Storage(error.to_string()))?;
        let mxc = format!("mxc://{}/{}", self.server_name, sha256);
        repo.upsert_media_map(&mxc, &sha256)
            .await
            .map_err(|error| JiraError::Storage(error.to_string()))?;
        let msgtype = if mime.starts_with("image/") {
            "m.image"
        } else {
            "m.file"
        };
        let mut content = Map::new();
        content.insert("msgtype".to_string(), Value::String(msgtype.to_string()));
        content.insert(
            "body".to_string(),
            Value::String(format!("Attachment: {filename}")),
        );
        content.insert("filename".to_string(), Value::String(filename.to_string()));
        content.insert("url".to_string(), Value::String(mxc));
        if let Some(extra) = job.extra_content.as_object() {
            for (key, value) in extra {
                content.insert(key.clone(), value.clone());
            }
        }
        let ts = parse_jira_time(job.attachment.get("created")).unwrap_or(job.fallback_ts);
        Ok(Some(envelope(
            &job.event_id,
            &job.issue_key,
            &job.sender,
            "m.room.message",
            ts.max(0),
            Value::Object(content),
        )))
    }
}

struct AttachmentJob {
    event_id: String,
    issue_key: String,
    attachment: Value,
    sender: String,
    fallback_ts: i64,
    extra_content: Value,
}

#[async_trait]
impl ConnectorDriver for JiraConnectorDriver {
    fn source_id(&self) -> &str {
        &self.source_id
    }

    fn mode(&self) -> DriverMode {
        // Builtin polling connector has no driver.yaml mode; ConfigOnly is the
        // closest stable status representation (no admin_api/command hooks).
        DriverMode::ConfigOnly
    }

    async fn start(&self) -> Result<DriverStatus, DriverError> {
        let _ = self.stop_tx.send(false);
        self.started.store(true, Ordering::SeqCst);
        self.status().await
    }

    async fn status(&self) -> Result<DriverStatus, DriverError> {
        Ok(DriverStatus {
            source_id: self.source_id.clone(),
            mode: self.mode(),
            running: self.started.load(Ordering::SeqCst),
            detail: Some(format!(
                "builtin Jira polling connector (instance_type={:?}, polling-only, no webhook)",
                self.settings.instance_type
            )),
        })
    }

    async fn stop(&self) -> Result<(), DriverError> {
        self.started.store(false, Ordering::SeqCst);
        let _ = self.stop_tx.send(true);
        Ok(())
    }
}

fn parse_issue(value: &Value, settings: &JiraSettings) -> Result<ParsedIssue, JiraError> {
    let key = value
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| JiraError::InvalidResponse("issue is missing 'key'".into()))?;
    let fields = value
        .get("fields")
        .and_then(Value::as_object)
        .ok_or_else(|| JiraError::InvalidResponse(format!("issue {key} is missing 'fields'")))?;
    let created_ms = parse_jira_time(fields.get("created"));
    let updated_ms = parse_jira_time(fields.get("updated"))
        .or(created_ms)
        .unwrap_or(0);
    let project_key = fields
        .get("project")
        .and_then(|project| project.get("key"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            key.split_once('-')
                .map(|(project, _)| project.to_string())
                .filter(|project| !project.is_empty())
        });
    let reporter_obj = fields.get("reporter");
    let reporter = reporter_obj.and_then(display_or_name);
    let reporter_id = reporter_obj
        .and_then(account_or_name)
        .or_else(|| reporter.clone())
        .unwrap_or_else(|| "system".to_string());
    let reporter_sender = format!("jira:user:{}", sender_token(&reporter_id));
    let url = value
        .get("self")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            Some(format!(
                "{}/browse/{}",
                settings.base_url.trim_end_matches('/'),
                key
            ))
        });
    Ok(ParsedIssue {
        key,
        project_key,
        summary: fields
            .get("summary")
            .and_then(Value::as_str)
            .map(str::to_owned),
        description: fields.get("description").and_then(jira_text_opt),
        status: fields
            .get("status")
            .and_then(|status| status.get("name"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        status_category: fields
            .get("status")
            .and_then(|status| status.get("statusCategory"))
            .and_then(|category| category.get("name").or_else(|| category.get("key")))
            .and_then(Value::as_str)
            .map(str::to_owned),
        assignee: fields.get("assignee").and_then(display_or_name),
        priority: fields
            .get("priority")
            .and_then(|priority| priority.get("name"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        sprint: settings
            .sprint_field
            .as_deref()
            .map(str::trim)
            .filter(|field| !field.is_empty())
            .and_then(|field| fields.get(field))
            .and_then(normalize_sprint),
        issue_type: fields
            .get("issuetype")
            .and_then(|issue_type| issue_type.get("name"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        reporter,
        reporter_sender,
        url,
        created_ms,
        updated_ms,
        attachments: fields
            .get("attachment")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
    })
}

fn value_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn display_or_name(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.trim().is_empty() => Some(text.trim().to_string()),
        Value::Object(object) => ["displayName", "name", "value", "emailAddress", "accountId"]
            .iter()
            .find_map(|key| {
                object
                    .get(*key)
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .map(str::trim)
                    .map(str::to_owned)
            }),
        _ => None,
    }
}

fn normalize_sprint(value: &Value) -> Option<String> {
    match value {
        Value::Array(items) => {
            let mut names = Vec::new();
            for item in items {
                if let Some(name) = normalize_sprint(item)
                    && !names.iter().any(|existing| existing == &name)
                {
                    names.push(name);
                }
            }
            (!names.is_empty()).then(|| names.join(", "))
        }
        Value::String(text) if !text.trim().is_empty() => Some(text.trim().to_string()),
        Value::Object(_) => display_or_name(value),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn account_or_name(value: &Value) -> Option<String> {
    let object = value.as_object()?;
    ["accountId", "name", "key", "emailAddress", "displayName"]
        .iter()
        .find_map(|key| {
            object
                .get(*key)
                .and_then(Value::as_str)
                .filter(|text| !text.trim().is_empty())
                .map(str::to_owned)
        })
}

fn sender_token(value: &str) -> String {
    let cleaned: String = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.' | '@') {
                character
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "unknown".to_string()
    } else {
        cleaned
    }
}

fn parse_jira_time(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    if let Some(number) = value.as_i64() {
        return Some(number);
    }
    let text = value.as_str()?;
    if let Ok(parsed) = DateTime::parse_from_rfc3339(text) {
        return Some(parsed.timestamp_millis());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%dT%H:%M:%S%z"] {
        if let Ok(parsed) = DateTime::parse_from_str(text, format) {
            return Some(parsed.timestamp_millis());
        }
    }
    None
}

fn jira_text(value: &Value) -> String {
    jira_text_opt(value).unwrap_or_default()
}

fn jira_text_opt(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        Value::Object(_) | Value::Array(_) => {
            let mut out = String::new();
            collect_adf_text(value, &mut out);
            let trimmed = out.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        }
        other => Some(other.to_string()),
    }
}

fn collect_adf_text(value: &Value, out: &mut String) {
    match value {
        Value::String(text) => out.push_str(text),
        Value::Array(items) => {
            for item in items {
                collect_adf_text(item, out);
            }
        }
        Value::Object(object) => {
            if let Some(text) = object.get("text").and_then(Value::as_str) {
                out.push_str(text);
            }
            if let Some(content) = object.get("content") {
                collect_adf_text(content, out);
            }
            if matches!(
                object.get("type").and_then(Value::as_str),
                Some("paragraph" | "heading" | "listItem" | "codeBlock" | "blockquote")
            ) && !out.ends_with('\n')
            {
                out.push('\n');
            }
        }
        _ => {}
    }
}

fn envelope(
    event_id: &str,
    room_id: &str,
    sender: &str,
    event_type: &str,
    ts: i64,
    content: Value,
) -> Value {
    json!({
        "event_id": event_id,
        "room_id": room_id,
        "sender": sender,
        "type": event_type,
        "origin_server_ts": ts,
        "content": content,
    })
}

fn replacement_envelope(
    event_id: &str,
    room_id: &str,
    sender: &str,
    ts: i64,
    target_event_id: &str,
    new_body: &str,
) -> Value {
    envelope(
        event_id,
        room_id,
        sender,
        "m.room.message",
        ts,
        json!({
            "msgtype": "comment",
            "body": new_body,
            "m.new_content": {"msgtype": "comment", "body": new_body},
            "m.relates_to": {"rel_type": "m.replace", "event_id": target_event_id},
        }),
    )
}

fn content_hash(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    hex::encode(&digest[..8])
}

fn row_string(row: &Row, key: &str) -> Option<String> {
    match row.get(key)? {
        Value::String(text) => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

fn row_i64(row: &Row, key: &str) -> Option<i64> {
    match row.get(key)? {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

fn cas_relative_path(sha256: &str) -> PathBuf {
    PathBuf::from(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.bin"))
}

fn write_cas_object(files_dir: &Path, sha256: &str, bytes: &[u8]) -> Result<(), JiraError> {
    let relative = cas_relative_path(sha256);
    let absolute = files_dir.join(&relative);
    let Some(parent) = absolute.parent() else {
        return Err(JiraError::Storage("invalid CAS path".into()));
    };
    fs::create_dir_all(parent).map_err(|error| map_io("create CAS directory", error))?;
    if absolute.exists() {
        return Ok(());
    }
    let temp_path = parent.join(format!(".jira-{}.tmp", crate::new_ulid()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp_path)
        .map_err(|error| map_io("create CAS temp file", error))?;
    if let Err(error) = file.write_all(bytes) {
        drop(file);
        let _ = fs::remove_file(&temp_path);
        return Err(map_io("write CAS temp file", error));
    }
    if let Err(error) = file.sync_all() {
        drop(file);
        let _ = fs::remove_file(&temp_path);
        return Err(map_io("sync CAS temp file", error));
    }
    drop(file);
    if let Err(error) = fs::rename(&temp_path, &absolute) {
        let _ = fs::remove_file(&temp_path);
        if !absolute.exists() {
            return Err(map_io("publish CAS object", error));
        }
    }
    Ok(())
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.wait_for(|value| *value).await;
}

async fn wait_for_any_stop(shutdown: &mut watch::Receiver<bool>, stop: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() || *stop.borrow() {
        return;
    }
    tokio::select! {
        _ = wait_for_shutdown(shutdown) => {}
        _ = wait_for_shutdown(stop) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_validation_and_url_sanitization() {
        let settings = JiraSettings {
            instance_type: JiraInstanceType::Cloud,
            base_url: "http://127.0.0.1:8080".into(),
            email_env: "JIRA_EMAIL".into(),
            api_token_env: "JIRA_API_TOKEN".into(),
            personal_access_token_env: "JIRA_PAT".into(),
            jql: "project = PROJ".into(),
            sprint_field: Some("customfield_10020".into()),
            poll_interval_s: 60,
            request_timeout_s: 30,
            page_size: 50,
            max_attachment_bytes: 1024,
            project_bindings: BTreeMap::new(),
        };
        assert!(settings.validate().is_ok());
        let mut bad = settings.clone();
        bad.base_url = "https://user:pass@example.test?q=1".into();
        assert!(bad.validate().is_err());
        bad.base_url = "ftp://example.test".into();
        assert!(bad.validate().is_err());
        let sanitized = sanitize_diagnostic(
            "request to https://user:secret@example.test/path?token=abc failed Bearer xyz",
            &["secret"],
        );
        assert!(!sanitized.contains("secret"), "{sanitized}");
        assert!(!sanitized.contains("user:"), "{sanitized}");
        assert!(!sanitized.contains("token=abc"), "{sanitized}");
        assert!(!sanitized.contains("xyz"), "{sanitized}");
        assert!(
            sanitized.contains("https://example.test/path"),
            "{sanitized}"
        );
        let ipv6 = sanitize_diagnostic(
            "connect to https://user:secret@[2001:db8::1]:8443/jira/path?q=1#frag failed",
            &["secret"],
        );
        assert!(!ipv6.contains("secret"), "{ipv6}");
        assert!(!ipv6.contains("user"), "{ipv6}");
        assert!(!ipv6.contains('?'), "{ipv6}");
        assert!(!ipv6.contains("#frag"), "{ipv6}");
        assert!(
            ipv6.contains("https://[2001:db8::1]:8443/jira/path"),
            "{ipv6}"
        );
        let token_in_url = sanitize_diagnostic(
            "GET https://jira.example/secret-path?token=token-secret-123",
            &["token-secret-123"],
        );
        assert!(!token_in_url.contains("token-secret-123"), "{token_in_url}");
        assert!(!token_in_url.contains('?'), "{token_in_url}");
    }

    #[test]
    fn origins_are_compared_strictly_and_https_validates() {
        let base = reqwest::Url::parse("http://127.0.0.1:8080").unwrap();
        let base_origin = origin_of(&base).unwrap();
        assert!(same_origin(
            &base_origin,
            &reqwest::Url::parse("http://127.0.0.1:8080/path").unwrap()
        ));
        assert!(!same_origin(
            &base_origin,
            &reqwest::Url::parse("http://127.0.0.1:8080.evil/path").unwrap_or(
                reqwest::Url::parse("http://127.0.0.1:8080@127.0.0.1:9090/path").unwrap()
            )
        ));
        assert!(!same_origin(
            &base_origin,
            &reqwest::Url::parse("http://127.0.0.1:8080@evil.example/path").unwrap()
        ));
        assert!(!same_origin(
            &base_origin,
            &reqwest::Url::parse("http://127.0.0.1:808080/path")
                .unwrap_or(reqwest::Url::parse("http://127.0.0.1:8081/path").unwrap())
        ));
        assert!(!same_origin(
            &base_origin,
            &reqwest::Url::parse("https://127.0.0.1:8080/path").unwrap()
        ));
        let cloud = JiraSettings {
            instance_type: JiraInstanceType::Cloud,
            base_url: "https://example.atlassian.net".into(),
            email_env: "JIRA_EMAIL".into(),
            api_token_env: "JIRA_API_TOKEN".into(),
            personal_access_token_env: "JIRA_PAT".into(),
            jql: "project = PROJ".into(),
            sprint_field: Some("customfield_10020".into()),
            poll_interval_s: 60,
            request_timeout_s: 30,
            page_size: 50,
            max_attachment_bytes: 1024,
            project_bindings: BTreeMap::new(),
        };
        assert!(cloud.validate().is_ok());
        let auth = JiraAuth::Cloud {
            email: "user@example.test".into(),
            api_token: "token".into(),
        };
        assert!(JiraClient::new(&cloud, auth).is_ok());
        let mut empty_sprint = cloud.clone();
        empty_sprint.sprint_field = Some("  ".into());
        assert!(empty_sprint.validate().is_err());
    }

    #[test]
    fn jira_time_and_adf_extraction() {
        assert_eq!(
            parse_jira_time(Some(&json!("2026-01-01T00:00:00.000+0000"))),
            Some(1_767_225_600_000)
        );
        assert_eq!(
            parse_jira_time(Some(&json!("2026-01-01T00:00:00Z"))),
            Some(1_767_225_600_000)
        );
        let adf = json!({
            "type": "doc",
            "content": [
                {"type": "paragraph", "content": [{"type": "text", "text": "hello"}]},
                {"type": "paragraph", "content": [{"type": "text", "text": "world"}]}
            ]
        });
        assert_eq!(jira_text(&adf), "hello\nworld");
    }

    #[test]
    fn auth_resolution_names_missing_env_and_redacts_debug() {
        let mut settings = JiraSettings {
            instance_type: JiraInstanceType::Cloud,
            base_url: "http://127.0.0.1:8080".into(),
            email_env: "JIRA_EMAIL".into(),
            api_token_env: "JIRA_API_TOKEN".into(),
            personal_access_token_env: "JIRA_PAT".into(),
            jql: "project = PROJ".into(),
            sprint_field: Some("customfield_10020".into()),
            poll_interval_s: 60,
            request_timeout_s: 30,
            page_size: 50,
            max_attachment_bytes: 1024,
            project_bindings: BTreeMap::new(),
        };
        let missing = JiraAuth::resolve(&settings, &|name| match name {
            "JIRA_EMAIL" => Some("user@example.test".into()),
            _ => None,
        })
        .unwrap_err();
        assert!(missing.to_string().contains("JIRA_API_TOKEN"));
        let auth = JiraAuth::resolve(&settings, &|name| match name {
            "JIRA_EMAIL" => Some("user@example.test".into()),
            "JIRA_API_TOKEN" => Some("top-secret-token".into()),
            _ => None,
        })
        .unwrap();
        assert!(!format!("{auth:?}").contains("top-secret-token"));
        settings.instance_type = JiraInstanceType::ServerDc;
        let pat = JiraAuth::resolve(&settings, &|name| match name {
            "JIRA_PAT" => Some("pat-secret".into()),
            _ => None,
        })
        .unwrap();
        assert!(!format!("{pat:?}").contains("pat-secret"));
    }
}
