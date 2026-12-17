//! `ConnectorDriver` trait, driver modes (`admin_api | command | config_only`),
//! the test/importer fixture driver, and the mautrix connector driver
//! (task 21, spec §12.1/§12.2, FR-2.2/FR-2.5).
//!
//! Drivers only know how to produce batches of Matrix-shaped events for a
//! requested range (or, for mautrix, how to ask the bridge to do so). All
//! persistence goes back through the `BackfillBatchSink`, which calls the
//! shared `ingest(provenance = "backfill")` path and persists the per-job
//! cursor after each batch.

use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ingest::NormalizedEvent;

#[derive(Debug, thiserror::Error)]
pub enum DriverError {
    #[error("driver is not started")]
    NotStarted,
    #[error("driver mode '{mode}' cannot execute backfill: {message}")]
    UnsupportedMode { mode: DriverMode, message: String },
    #[error("invalid fixture cursor: {0}")]
    InvalidCursor(String),
    #[error("invalid fixture event: {0}")]
    InvalidFixture(String),
    #[error("backfill ingest failed: {0}")]
    Ingest(String),
    #[error("admin API request failed: {0}")]
    AdminApi(String),
    #[error("command failed: {0}")]
    CommandFailed(String),
    #[error("simulated interruption: {0}")]
    Interrupted(String),
    #[error("driver stopped by shutdown")]
    Shutdown,
    #[error("driver IO error: {0}")]
    Io(String),
}

impl From<DriverConfigError> for DriverError {
    fn from(error: DriverConfigError) -> Self {
        DriverError::Io(error.to_string())
    }
}

/// How the core manages backfill through a connector's `driver.yaml`.
/// This is the exact set allowed in `driver.yaml` (spec §12.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriverMode {
    AdminApi,
    Command,
    ConfigOnly,
}

impl DriverMode {
    pub fn as_str(self) -> &'static str {
        match self {
            DriverMode::AdminApi => "admin_api",
            DriverMode::Command => "command",
            DriverMode::ConfigOnly => "config_only",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "admin_api" => Some(DriverMode::AdminApi),
            "command" => Some(DriverMode::Command),
            "config_only" => Some(DriverMode::ConfigOnly),
            _ => None,
        }
    }
}

impl std::fmt::Display for DriverMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for DriverMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        DriverMode::parse(value).ok_or_else(|| {
            format!("unknown driver mode '{value}' (expected admin_api|command|config_only)")
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverStatus {
    pub source_id: String,
    pub mode: DriverMode,
    pub running: bool,
    pub detail: Option<String>,
}

/// Requested backfill range passed to a driver. `cursor` is the persisted
/// per-job `job_cursor` (resume position), empty on a fresh job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillRange {
    pub job_id: String,
    pub source_id: String,
    pub chat_id: Option<String>,
    pub from_ts: i64,
    pub to_ts: i64,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BatchInsertion {
    pub inserted: usize,
    pub skipped: usize,
}

/// Sink handed to [`ConnectorDriver::backfill`]. The orchestrator implements
/// it: every batch is ingested with `provenance = "backfill"`, the job cursor
/// and stats are persisted immediately, and pacing (`batch_pause_ms`) is
/// applied between batches. Bridge-side rate limits (FloodWait etc.) stay in
/// the bridge; drivers report only backoff/progress messages through
/// [`BackfillBatchSink::progress`].
#[async_trait]
pub trait BackfillBatchSink: Send + Sync {
    async fn write_batch(
        &self,
        events: Vec<NormalizedEvent>,
        next_cursor: Option<String>,
    ) -> Result<BatchInsertion, DriverError>;

    async fn progress(&self, message: &str);

    async fn backoff(&self, message: &str) {
        self.progress(message).await;
    }

    /// Importer drivers may expose source/chat counters in job `stats`.
    async fn record_import_summary(&self, _sources: u64, _chats: u64) {}

    /// Record a non-fatal per-record import error in job `stats`.
    async fn record_error(&self, _message: &str) {}
}

/// Connector driver lifecycle (FR-2.2, spec §12.2).
#[async_trait]
pub trait ConnectorDriver: Send + Sync {
    fn source_id(&self) -> &str;

    fn mode(&self) -> DriverMode;

    /// Local export directory for importer drivers. Cron gap-filling only
    /// schedules sources that expose local exports (importer driver v1).
    fn local_exports_dir(&self) -> Option<PathBuf> {
        None
    }

    /// Provenance written by the orchestrator's batch sink. Default is the
    /// task-21 `backfill` value; importer drivers override it with `import`.
    fn backfill_provenance(&self) -> &'static str {
        "backfill"
    }

    /// Optional overrides of the DB source used by `ingest` (task 22 Claude
    /// sessions always live under the registry source `sessions:claude_code`
    /// while the job/driver may use a different `source_id`).
    fn ingest_source_id(&self) -> Option<String> {
        None
    }

    async fn start(&self) -> Result<DriverStatus, DriverError>;

    async fn backfill(
        &self,
        range: BackfillRange,
        sink: &dyn BackfillBatchSink,
    ) -> Result<(), DriverError> {
        let _ = (range, sink);
        Err(DriverError::UnsupportedMode {
            mode: self.mode(),
            message: "driver does not implement backfill".to_string(),
        })
    }

    async fn status(&self) -> Result<DriverStatus, DriverError>;

    async fn stop(&self) -> Result<(), DriverError>;
}

// ---------------------------------------------------------------------------
// Fixture / test importer driver
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct FixtureBatch {
    /// Opaque per-batch cursor persisted in `core_backfill_jobs.job_cursor`
    /// after the batch has been ingested.
    pub cursor: String,
    /// Matrix event envelopes (same shape as live events).
    pub events: Vec<Value>,
}

/// In-process fixture/importer driver used for acceptance tests and as the
/// reference implementation of cursor-resumable batch reading. It reads
/// Matrix event envelopes from a fixture directory (JSON/JSONL) or from
/// programmatic batches, filters them by the requested range/chat, and writes
/// each batch through the sink (`ingest(provenance=backfill)`).
pub struct FixtureBackfillDriver {
    source_id: String,
    batches: Vec<FixtureBatch>,
    local_exports_dir: Option<PathBuf>,
    started: AtomicBool,
    interrupt_after_batches: Option<usize>,
    fail_after_batches: Option<usize>,
}

impl FixtureBackfillDriver {
    pub fn new(source_id: impl Into<String>) -> Self {
        Self {
            source_id: source_id.into(),
            batches: Vec::new(),
            local_exports_dir: None,
            started: AtomicBool::new(false),
            interrupt_after_batches: None,
            fail_after_batches: None,
        }
    }

    pub fn with_batch(mut self, cursor: impl Into<String>, events: Vec<Value>) -> Self {
        self.batches.push(FixtureBatch {
            cursor: cursor.into(),
            events,
        });
        self
    }

    pub fn with_batches(mut self, batches: Vec<FixtureBatch>) -> Self {
        self.batches = batches;
        self
    }

    pub fn with_local_exports(mut self, dir: impl Into<PathBuf>) -> Self {
        self.local_exports_dir = Some(dir.into());
        self
    }

    /// Simulate a process kill after `batches` batches have been persisted:
    /// the sink has already stored the cursor, and `backfill` returns
    /// [`DriverError::Interrupted`] so the job stays resumable.
    pub fn with_interrupt_after_batches(mut self, batches: usize) -> Self {
        self.interrupt_after_batches = Some(batches);
        self
    }

    /// Simulate a driver/bridge failure after `batches` batches (distinct
    /// from a crash: the job transitions to `failed`, its cursor is kept and
    /// the chat watermark must not move).
    pub fn with_fail_after_batches(mut self, batches: usize) -> Self {
        self.fail_after_batches = Some(batches);
        self
    }

    /// Read a fixture file (JSON array or JSONL) or every `.json`/`.jsonl`
    /// file in a directory, sorted by name, and chunk events into batches.
    pub fn from_fixture_dir(
        source_id: impl Into<String>,
        path: &Path,
        batch_size: usize,
    ) -> Result<Self, DriverError> {
        let mut events = Vec::new();
        if path.is_file() {
            events.extend(read_fixture_file(path)?);
        } else {
            let mut files: Vec<PathBuf> = std::fs::read_dir(path)
                .map_err(|error| DriverError::Io(format!("{}: {error}", path.display())))?
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|entry| {
                    entry.is_file()
                        && matches!(
                            entry.extension().and_then(|ext| ext.to_str()),
                            Some("json" | "jsonl")
                        )
                })
                .collect();
            files.sort();
            for file in files {
                events.extend(read_fixture_file(&file)?);
            }
        }
        let batch_size = batch_size.max(1);
        let mut batches = Vec::new();
        for (index, chunk) in events.chunks(batch_size).enumerate() {
            batches.push(FixtureBatch {
                cursor: format!("batch:{}", index + 1),
                events: chunk.to_vec(),
            });
        }
        Ok(Self::new(source_id)
            .with_batches(batches)
            .with_local_exports(path.to_path_buf()))
    }

    pub fn fixture_batches(&self) -> &[FixtureBatch] {
        &self.batches
    }
}

fn read_fixture_file(path: &Path) -> Result<Vec<Value>, DriverError> {
    let contents = std::fs::read_to_string(path)
        .map_err(|error| DriverError::Io(format!("{}: {error}", path.display())))?;
    let trimmed = contents.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        let values: Vec<Value> = serde_json::from_str(trimmed)
            .map_err(|error| DriverError::InvalidFixture(format!("{}: {error}", path.display())))?;
        return Ok(values);
    }
    let mut events = Vec::new();
    for (line_no, line) in trimmed.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(line).map_err(|error| {
            DriverError::InvalidFixture(format!("{}:{}: {error}", path.display(), line_no + 1))
        })?;
        events.push(value);
    }
    Ok(events)
}

#[async_trait]
impl ConnectorDriver for FixtureBackfillDriver {
    fn source_id(&self) -> &str {
        &self.source_id
    }

    fn mode(&self) -> DriverMode {
        // Builtin/in-process importer drivers are not configured through the
        // mautrix driver.yaml modes; report a stable value for status output.
        DriverMode::Command
    }

    fn local_exports_dir(&self) -> Option<PathBuf> {
        self.local_exports_dir.clone()
    }

    async fn start(&self) -> Result<DriverStatus, DriverError> {
        self.started.store(true, Ordering::SeqCst);
        self.status().await
    }

    async fn backfill(
        &self,
        range: BackfillRange,
        sink: &dyn BackfillBatchSink,
    ) -> Result<(), DriverError> {
        let start_index = match range.cursor.as_deref() {
            None => 0,
            Some(saved) => {
                let index = self
                    .batches
                    .iter()
                    .position(|batch| batch.cursor == saved)
                    .ok_or_else(|| DriverError::InvalidCursor(saved.to_string()))?;
                index + 1
            }
        };
        let mut processed = 0usize;
        for batch in self.batches.iter().skip(start_index) {
            let mut events = Vec::new();
            for value in &batch.events {
                let normalized =
                    NormalizedEvent::from_matrix(&self.source_id, "backfill", value.clone(), None)
                        .map_err(|error| DriverError::InvalidFixture(error.to_string()))?;
                if let Some(chat_id) = range.chat_id.as_deref()
                    && normalized.chat != chat_id
                {
                    continue;
                }
                if normalized.ts < range.from_ts || normalized.ts > range.to_ts {
                    continue;
                }
                events.push(normalized);
            }
            sink.write_batch(events, Some(batch.cursor.clone())).await?;
            processed += 1;
            if self.interrupt_after_batches == Some(processed) {
                return Err(DriverError::Interrupted(format!(
                    "interrupted after {processed} batch(es)"
                )));
            }
            if self.fail_after_batches == Some(processed) {
                return Err(DriverError::InvalidFixture(format!(
                    "simulated bridge failure after {processed} batch(es)"
                )));
            }
        }
        Ok(())
    }

    async fn status(&self) -> Result<DriverStatus, DriverError> {
        Ok(DriverStatus {
            source_id: self.source_id.clone(),
            mode: self.mode(),
            running: self.started.load(Ordering::SeqCst),
            detail: Some(format!(
                "fixture driver: {} batch(es), local_exports={}",
                self.batches.len(),
                self.local_exports_dir.is_some()
            )),
        })
    }

    async fn stop(&self) -> Result<(), DriverError> {
        self.started.store(false, Ordering::SeqCst);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// driver.yaml parsing and mautrix driver
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum DriverConfigError {
    #[error("failed to read driver config {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to parse driver.yaml: {0}")]
    Parse(String),
    #[error("invalid driver.yaml: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminApiConfig {
    #[serde(default, alias = "base_url")]
    pub url: String,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandConfig {
    #[serde(default, alias = "cmd")]
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Parsed `matrix_connectors/<connector>/driver.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverConfig {
    #[serde(default)]
    pub source_id: Option<String>,
    pub mode: DriverMode,
    #[serde(default)]
    pub admin_api: Option<AdminApiConfig>,
    #[serde(default)]
    pub command: Option<CommandConfig>,
    /// Honest FR-2.5 limitation documented by the connector (e.g. mautrix
    /// backfill is enabled only before the first login).
    #[serde(default)]
    pub limitation: Option<String>,
    #[serde(default)]
    pub limitations: Vec<String>,
}

impl DriverConfig {
    pub fn parse(text: &str) -> Result<Self, DriverConfigError> {
        let mut config: DriverConfig = serde_yaml::from_str(text)
            .map_err(|error| DriverConfigError::Parse(error.to_string()))?;
        // Normalize the scalar fields the driver actually uses; whitespace
        // inside a URL/program is rejected by validate() below.
        if let Some(source_id) = config.source_id.as_mut() {
            *source_id = source_id.trim().to_string();
        }
        if let Some(admin) = config.admin_api.as_mut() {
            admin.url = admin.url.trim().to_string();
        }
        if let Some(command) = config.command.as_mut() {
            command.program = command.program.trim().to_string();
        }
        config.validate()?;
        Ok(config)
    }

    pub fn load_from_path(path: &Path) -> Result<Self, DriverConfigError> {
        let contents = std::fs::read_to_string(path).map_err(|source| DriverConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        Self::parse(&contents)
    }

    pub fn validate(&self) -> Result<(), DriverConfigError> {
        if let Some(source_id) = &self.source_id
            && source_id.trim().is_empty()
        {
            return Err(DriverConfigError::Invalid(
                "source_id must not be empty".to_string(),
            ));
        }
        match self.mode {
            DriverMode::AdminApi => {
                let Some(admin) = self.admin_api.as_ref() else {
                    return Err(DriverConfigError::Invalid(
                        "mode admin_api requires an admin_api section with url".to_string(),
                    ));
                };
                let url = admin.url.trim();
                if url.is_empty() {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url must not be empty".to_string(),
                    ));
                }
                if url.chars().any(char::is_whitespace) {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url must not contain whitespace".to_string(),
                    ));
                }
                if url.starts_with("https://") {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url uses https:// which is not supported (no TLS stack); use http://"
                            .to_string(),
                    ));
                }
                if !url.starts_with("http://") {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url must start with http://".to_string(),
                    ));
                }
                let rest = &url["http://".len()..];
                let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
                if authority.is_empty() {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url must include a host".to_string(),
                    ));
                }
                if authority.contains('@') {
                    return Err(DriverConfigError::Invalid(
                        "admin_api.url must not contain userinfo/credentials; pass secrets via env"
                            .to_string(),
                    ));
                }
            }
            DriverMode::Command => {
                let Some(command) = self.command.as_ref() else {
                    return Err(DriverConfigError::Invalid(
                        "mode command requires a command section with program".to_string(),
                    ));
                };
                if command.program.trim().is_empty() {
                    return Err(DriverConfigError::Invalid(
                        "command.program must not be empty".to_string(),
                    ));
                }
            }
            DriverMode::ConfigOnly => {
                if self.admin_api.is_some() {
                    return Err(DriverConfigError::Invalid(
                        "mode config_only must not define an admin_api section".to_string(),
                    ));
                }
                if self.command.is_some() {
                    return Err(DriverConfigError::Invalid(
                        "mode config_only must not define a command section".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn limitation_text(&self) -> Option<String> {
        let mut parts = Vec::new();
        if let Some(text) = self.limitation.as_deref().map(str::trim)
            && !text.is_empty()
        {
            parts.push(text.to_string());
        }
        for text in &self.limitations {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }
}

/// Mautrix bridge connector driver. Backfill availability is per-connector:
/// - `config_only`: mautrix backfill is configured in the bridge config
///   *before the first login*; arbitrary ranges cannot be requested later
///   (FR-2.5). `backfill()` returns an honest unsupported error.
/// - `admin_api`: POSTs the range to the bridge's admin API endpoint (where
///   the bridge provides one); the bridge itself performs the export.
/// - `command`: runs a configured bridge command/helper with range arguments.
pub struct MautrixDriver {
    source_id: String,
    config: DriverConfig,
    started: AtomicBool,
}

impl MautrixDriver {
    pub fn new(
        source_id: impl Into<String>,
        config: DriverConfig,
    ) -> Result<Self, DriverConfigError> {
        config.validate()?;
        let source_id = source_id.into();
        let source_id = source_id.trim().to_string();
        if source_id.is_empty() {
            return Err(DriverConfigError::Invalid(
                "source_id must not be empty".to_string(),
            ));
        }
        Ok(Self {
            source_id,
            config,
            started: AtomicBool::new(false),
        })
    }

    pub fn from_config(
        source_id: Option<String>,
        config: DriverConfig,
    ) -> Result<Self, DriverConfigError> {
        let resolved = match source_id.or_else(|| config.source_id.clone()) {
            Some(id) if !id.trim().is_empty() => id.trim().to_string(),
            _ => {
                return Err(DriverConfigError::Invalid(
                    "driver.yaml/manifest must define a non-empty source_id".to_string(),
                ));
            }
        };
        Self::new(resolved, config)
    }

    pub fn config(&self) -> &DriverConfig {
        &self.config
    }
}

fn default_mautrix_limitation() -> String {
    "mautrix backfill is enabled in the bridge config before the first login \
     (backfill.enabled + limits); requesting an arbitrary period for existing \
     rooms needs an importer driver (FR-2.5, task 22)"
        .to_string()
}

#[async_trait]
impl ConnectorDriver for MautrixDriver {
    fn source_id(&self) -> &str {
        &self.source_id
    }

    fn mode(&self) -> DriverMode {
        self.config.mode
    }

    fn local_exports_dir(&self) -> Option<PathBuf> {
        None
    }

    async fn start(&self) -> Result<DriverStatus, DriverError> {
        self.started.store(true, Ordering::SeqCst);
        self.status().await
    }

    async fn backfill(
        &self,
        range: BackfillRange,
        sink: &dyn BackfillBatchSink,
    ) -> Result<(), DriverError> {
        match self.config.mode {
            DriverMode::ConfigOnly => {
                let message = self
                    .config
                    .limitation_text()
                    .unwrap_or_else(default_mautrix_limitation);
                Err(DriverError::UnsupportedMode {
                    mode: DriverMode::ConfigOnly,
                    message,
                })
            }
            DriverMode::AdminApi => {
                let admin = self.config.admin_api.as_ref().ok_or_else(|| {
                    DriverError::AdminApi("admin_api section is missing".to_string())
                })?;
                let body = serde_json::json!({
                    "source_id": range.source_id,
                    "chat_id": range.chat_id,
                    "from_ts": range.from_ts,
                    "to_ts": range.to_ts,
                    "cursor": range.cursor,
                })
                .to_string();
                let url = admin.url.clone();
                let timeout = Duration::from_millis(admin.timeout_ms.unwrap_or(5_000));
                sink.progress(&format!("admin_api POST {}", sanitize_url_for_log(&url)))
                    .await;
                let response =
                    tokio::task::spawn_blocking(move || http_post_json(&url, &body, timeout))
                        .await
                        .map_err(|error| {
                            DriverError::AdminApi(format!("task join error: {error}"))
                        })?;
                match response {
                    Ok(_) => {
                        sink.progress("bridge accepted admin_api backfill request")
                            .await;
                        Ok(())
                    }
                    Err(error) => Err(DriverError::AdminApi(error)),
                }
            }
            DriverMode::Command => {
                let command = self.config.command.as_ref().ok_or_else(|| {
                    DriverError::CommandFailed("command section is missing".to_string())
                })?;
                let program = command.program.clone();
                let args = build_command_args(&command.args, &range);
                let timeout = Duration::from_millis(command.timeout_ms.unwrap_or(10_000));
                sink.progress(&format!("command {program} ({} arg(s))", args.len()))
                    .await;
                let result =
                    tokio::task::spawn_blocking(move || run_command(&program, &args, timeout))
                        .await
                        .map_err(|error| {
                            DriverError::CommandFailed(format!("task join error: {error}"))
                        })?;
                match result {
                    Ok(()) => {
                        sink.progress("bridge command finished").await;
                        Ok(())
                    }
                    Err(error) => Err(DriverError::CommandFailed(error)),
                }
            }
        }
    }

    async fn status(&self) -> Result<DriverStatus, DriverError> {
        let detail = match self.config.mode {
            DriverMode::ConfigOnly => Some(
                self.config
                    .limitation_text()
                    .unwrap_or_else(default_mautrix_limitation),
            ),
            DriverMode::AdminApi => self
                .config
                .admin_api
                .as_ref()
                .map(|config| format!("admin_api url={}", sanitize_url_for_log(&config.url))),
            DriverMode::Command => self
                .config
                .command
                .as_ref()
                .map(|config| format!("command program={}", config.program)),
        };
        Ok(DriverStatus {
            source_id: self.source_id.clone(),
            mode: self.config.mode,
            running: self.started.load(Ordering::SeqCst),
            detail,
        })
    }

    async fn stop(&self) -> Result<(), DriverError> {
        self.started.store(false, Ordering::SeqCst);
        Ok(())
    }
}

fn build_command_args(configured: &[String], range: &BackfillRange) -> Vec<String> {
    let values = [
        ("{source_id}", range.source_id.clone()),
        ("{job_id}", range.job_id.clone()),
        ("{chat_id}", range.chat_id.clone().unwrap_or_default()),
        ("{from_ts}", range.from_ts.to_string()),
        ("{to_ts}", range.to_ts.to_string()),
        ("{cursor}", range.cursor.clone().unwrap_or_default()),
    ];
    let has_placeholder = configured.iter().any(|arg| {
        values
            .iter()
            .any(|(placeholder, _)| arg.contains(*placeholder))
    });
    if has_placeholder {
        return configured
            .iter()
            .map(|arg| {
                let mut expanded = arg.clone();
                for (placeholder, value) in &values {
                    expanded = expanded.replace(placeholder, value);
                }
                expanded
            })
            .collect();
    }
    let mut args = configured.to_vec();
    args.push("--source-id".to_string());
    args.push(range.source_id.clone());
    if let Some(chat_id) = &range.chat_id {
        args.push("--chat-id".to_string());
        args.push(chat_id.clone());
    }
    args.push("--from-ts".to_string());
    args.push(range.from_ts.to_string());
    args.push("--to-ts".to_string());
    args.push(range.to_ts.to_string());
    if let Some(cursor) = &range.cursor {
        args.push("--cursor".to_string());
        args.push(cursor.clone());
    }
    args
}

const MAX_COMMAND_OUTPUT_CAPTURE: usize = 4096;
const MAX_DIAGNOSTIC_CHARS: usize = 400;

fn spawn_pipe_reader<R: Read + Send + 'static>(mut pipe: R) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut captured = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = MAX_COMMAND_OUTPUT_CAPTURE.saturating_sub(captured.len());
                    if remaining > 0 {
                        let take = remaining.min(n);
                        captured.extend_from_slice(&chunk[..take]);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        captured
    })
}

/// Log/status-safe URL rendering: keeps scheme, host (without userinfo) and
/// path, dropping query strings and fragments (which may carry tokens).
fn sanitize_url_for_log(raw: &str) -> String {
    let trimmed = raw.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return "<invalid-url>".to_string();
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return "<invalid-url>".to_string();
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host = authority
        .rsplit_once('@')
        .map(|(_, host)| host)
        .unwrap_or(authority);
    let path = &rest[authority_end..];
    let path_only = path.split(['?', '#']).next().unwrap_or("");
    format!("{scheme}://{host}{path_only}")
}

/// Redact common secret shapes from command/HTTP diagnostics and bound their
/// length before they reach `DriverError`, `stats.last_error` or logs.
fn sanitize_diagnostic(raw: &str) -> String {
    static URL_RE: OnceLock<regex::Regex> = OnceLock::new();
    static BEARER_RE: OnceLock<regex::Regex> = OnceLock::new();
    static KV_RE: OnceLock<regex::Regex> = OnceLock::new();
    let url_re =
        URL_RE.get_or_init(|| regex::Regex::new(r"(?i)https?://[^\s]+").expect("valid url regex"));
    let bearer_re = BEARER_RE.get_or_init(|| {
        regex::Regex::new(r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]+").expect("valid bearer regex")
    });
    let kv_re = KV_RE.get_or_init(|| {
        regex::Regex::new(
            r"(?i)\b(token|secret|password|passwd|api[_-]?key|authorization)(\s*[:=]\s*)([^\s,;]+)",
        )
        .expect("valid key/value regex")
    });
    let redacted_urls = url_re
        .replace_all(raw, |caps: &regex::Captures<'_>| {
            sanitize_url_for_log(&caps[0])
        })
        .into_owned();
    let redacted_bearers = bearer_re
        .replace_all(&redacted_urls, "${1}<redacted>")
        .into_owned();
    let redacted_kv = kv_re
        .replace_all(&redacted_bearers, "${1}${2}<redacted>")
        .into_owned();
    let trimmed = redacted_kv.trim();
    let mut out: String = trimmed.chars().take(MAX_DIAGNOSTIC_CHARS).collect();
    if trimmed.chars().count() > MAX_DIAGNOSTIC_CHARS {
        out.push_str("...(truncated)");
    }
    out
}

fn run_command(program: &str, args: &[String], timeout: Duration) -> Result<(), String> {
    let mut child = std::process::Command::new(program)
        .args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| format!("failed to spawn '{program}': {error}"))?;
    let stdout_reader = child.stdout.take().map(spawn_pipe_reader);
    let stderr_reader = child.stderr.take().map(spawn_pipe_reader);
    let deadline = std::time::Instant::now() + timeout;
    let wait_result = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!("'{program}' timed out after {timeout:?}"));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!("failed to wait for '{program}': {error}"));
            }
        }
    };
    let status = match wait_result {
        Ok(status) => status,
        Err(error) => return Err(sanitize_diagnostic(&error)),
    };
    // Consume both pipes completely (they are drained on background threads)
    // so a chatty child can never block on a full pipe buffer.
    let _stdout_bytes = stdout_reader
        .and_then(|handle| handle.join().ok())
        .unwrap_or_default();
    let stderr_bytes = stderr_reader
        .and_then(|handle| handle.join().ok())
        .unwrap_or_default();
    if status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&stderr_bytes);
    let detail = sanitize_diagnostic(stderr.trim());
    let message = if detail.is_empty() {
        format!("'{program}' exited with {status}")
    } else {
        format!("'{program}' exited with {status}: {detail}")
    };
    Err(sanitize_diagnostic(&message))
}

/// Minimal HTTP/1.1 POST for the local bridge admin API. Plain HTTP only:
/// the core default build deliberately carries no TLS stack; HTTPS URLs
/// return an explicit error instead of pretending to work.
fn http_post_json(url: &str, body: &str, timeout: Duration) -> Result<String, String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| "only http:// admin_api URLs are supported (no TLS stack)".to_string())?;
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        return Err("admin_api URL has no host".to_string());
    }
    if authority.contains('@') {
        return Err(
            "admin_api URL must not contain userinfo/credentials; pass secrets via env".to_string(),
        );
    }
    let addr: SocketAddr = authority
        .to_socket_addrs()
        .map_err(|error| format!("failed to resolve '{authority}': {error}"))?
        .next()
        .ok_or_else(|| format!("no address for '{authority}'"))?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|error| format!("connect to {addr} failed: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("set read timeout failed: {error}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|error| format!("set write timeout failed: {error}"))?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|error| format!("write request failed: {error}"))?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|error| format!("read response failed: {error}"))?;
    let status_line = response.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| sanitize_diagnostic(&format!("malformed HTTP response: {status_line:?}")))?;
    if !(200..300).contains(&code) {
        return Err(sanitize_diagnostic(&format!(
            "admin API returned HTTP {code}: {}",
            response.lines().take(3).collect::<Vec<_>>().join(" ")
        )));
    }
    Ok(response)
}

/// Load every `<connectors_dir>/*/driver.yaml` as a configured driver.
/// Connectors without `driver.yaml` remain live-only. The source_id is taken
/// from `driver.yaml`, else `manifest.yaml` (`source_id`/`id`), else
/// `matrix:<registration.id>` just like the appservice registry.
pub fn load_configured_drivers(
    connectors_dir: &Path,
) -> Result<Vec<std::sync::Arc<dyn ConnectorDriver>>, DriverConfigError> {
    let mut paths = Vec::new();
    match std::fs::read_dir(connectors_dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|source| DriverConfigError::Io {
                    path: connectors_dir.display().to_string(),
                    source,
                })?;
                if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                    let path = entry.path().join("driver.yaml");
                    if path.is_file() {
                        paths.push(path);
                    }
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(DriverConfigError::Io {
                path: connectors_dir.display().to_string(),
                source,
            });
        }
    }
    paths.sort();
    let mut drivers: Vec<std::sync::Arc<dyn ConnectorDriver>> = Vec::new();
    let mut seen_sources: HashSet<String> = HashSet::new();
    for path in paths {
        let config = DriverConfig::load_from_path(&path)?;
        let connector_dir = path.parent().unwrap_or(connectors_dir);
        let source_id = resolve_driver_source_id(&config, connector_dir)?;
        if !seen_sources.insert(source_id.clone()) {
            return Err(DriverConfigError::Invalid(format!(
                "duplicate driver source_id '{source_id}' in {}",
                path.display()
            )));
        }
        let driver = MautrixDriver::from_config(Some(source_id), config)?;
        drivers.push(std::sync::Arc::new(driver));
    }
    Ok(drivers)
}

#[derive(Deserialize, Default)]
struct ManifestSource {
    source_id: Option<String>,
    id: Option<String>,
}

#[derive(Deserialize, Default)]
struct RegistrationId {
    id: Option<String>,
}

fn resolve_driver_source_id(
    config: &DriverConfig,
    connector_dir: &Path,
) -> Result<String, DriverConfigError> {
    if let Some(source_id) = config
        .source_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Ok(source_id.to_string());
    }
    let manifest_path = connector_dir.join("manifest.yaml");
    if manifest_path.is_file() {
        let contents =
            std::fs::read_to_string(&manifest_path).map_err(|source| DriverConfigError::Io {
                path: manifest_path.display().to_string(),
                source,
            })?;
        let manifest: ManifestSource = serde_yaml::from_str(&contents)
            .map_err(|error| DriverConfigError::Parse(error.to_string()))?;
        if let Some(source_id) = manifest
            .source_id
            .filter(|value| !value.trim().is_empty())
            .or_else(|| manifest.id.filter(|value| !value.trim().is_empty()))
        {
            return Ok(source_id);
        }
    }
    let registration_path = connector_dir.join("registration.yaml");
    if registration_path.is_file() {
        let contents = std::fs::read_to_string(&registration_path).map_err(|source| {
            DriverConfigError::Io {
                path: registration_path.display().to_string(),
                source,
            }
        })?;
        let registration: RegistrationId = serde_yaml::from_str(&contents)
            .map_err(|error| DriverConfigError::Parse(error.to_string()))?;
        if let Some(id) = registration.id.filter(|value| !value.trim().is_empty()) {
            return Ok(format!("matrix:{id}"));
        }
    }
    Err(DriverConfigError::Invalid(format!(
        "cannot determine source_id for driver in {}",
        connector_dir.display()
    )))
}
