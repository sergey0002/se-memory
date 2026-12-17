//! Portable JSONL transcript watcher/tailer (task 19).
//!
//! Implemented as a polling watcher instead of the `notify` crate: `notify`
//! is not present in the offline Cargo cache and a polling loop with a
//! configurable interval is portable, easy to test deterministically and
//! sufficient for local transcripts. Each watched file keeps its byte offset
//! exclusively in `core_file_cursors` (`source_id`, `path`, `device`, `inode`,
//! `byte_offset`, `last_uuid`); restarts never re-read processed lines.
//!
//! Error handling: read/parse/ingest errors are logged and do not abort the
//! scan of other files. Incomplete trailing lines (no `\n`) are left unread
//! until complete. Truncation or device/inode change resets the offset to 0;
//! deterministic `event_id` hashes deduplicate replays. Messages stay the
//! single write path via `Ingestor::ingest`; normalized_body/token_count/
//! salience are a separate post-commit derivation step (never ingest-TX).

use std::collections::{HashMap, HashSet};
use std::fs::{File, Metadata};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(crate) static SCAN_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::config::{SessionToolsConfig, TailerConfig};
use crate::db::{DbError, DbPool, Dialect};
use crate::ingest::{IngestError, Ingestor};
use crate::sessions::{AgentSession, RegisterSession, SessionError, SessionRegistry};
use crate::tokens::{HeuristicTokenEstimator, TokenEstimator, salience_for};
use crate::tool_noise::{derived_metadata, normalize_message, tool_output_hash};
use crate::transcript::{
    CompactionRecord, HARNESS_CLAUDE_CODE, HARNESS_CODEX, ParsedItem, TranscriptMessage,
    TranscriptParser,
};

#[derive(Debug, thiserror::Error)]
pub enum TailerError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Ingest(#[from] IngestError),
    #[error("tailer I/O error: {0}")]
    Io(String),
}

macro_rules! fetch_optional_tailer {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
        }
    }};
}

macro_rules! execute_tailer {
    ($pool:expr, $sql:expr, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
            DbPool::Postgres(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
            DbPool::MySql(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|r| r.rows_affected())?,
        }
    }};
}

type CursorRow = (Option<i64>, Option<i64>, i64, Option<String>);
type DeriveRow = (String, Option<String>, Option<String>, Option<String>);
type CursorFullRow = (
    String,
    String,
    Option<i64>,
    Option<i64>,
    i64,
    Option<String>,
);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanReport {
    pub files_seen: usize,
    pub files_processed: usize,
    pub bytes_processed: u64,
    pub messages_processed: usize,
    pub events_inserted: usize,
    pub projections_created: usize,
    pub compactions_detected: usize,
    pub errors: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCursor {
    pub source_id: String,
    pub path: String,
    pub device: Option<i64>,
    pub inode: Option<i64>,
    pub byte_offset: i64,
    pub last_uuid: Option<String>,
}

pub struct Tailer {
    pool: DbPool,
    config: TailerConfig,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
}

struct BlockingFileOutcome {
    up_to_date: bool,
    skipped: bool,
    len: i64,
    device: i64,
    inode: i64,
    reset: bool,
    advanced: u64,
    new_offset: i64,
    items: Vec<ParsedItem>,
    last_key: Option<String>,
    errors: usize,
}

/// Bounded-memory, blocking file read/parse step (runs in `spawn_blocking`).
/// Reads in 64 KiB chunks, never stores more than `max_line_bytes` of one
/// line, and advances the cursor over an oversized partial line at EOF so a
/// single huge line without `\n` cannot cause repeated full-file scans/polls.
#[allow(clippy::too_many_arguments)]
fn read_file_blocking(
    path: &Path,
    harness: &str,
    cursor_exists: bool,
    existing_device: Option<i64>,
    existing_inode: Option<i64>,
    existing_offset: i64,
    max_line_bytes: usize,
) -> Result<BlockingFileOutcome, String> {
    let metadata =
        std::fs::metadata(path).map_err(|error| format!("stat {}: {error}", path.display()))?;
    if !metadata.is_file() {
        return Ok(BlockingFileOutcome {
            up_to_date: true,
            skipped: true,
            len: 0,
            device: 0,
            inode: 0,
            reset: false,
            advanced: 0,
            new_offset: 0,
            items: Vec::new(),
            last_key: None,
            errors: 0,
        });
    }
    let len = metadata.len() as i64;
    let (device, inode) = device_inode(&metadata);
    let mut offset = existing_offset.max(0);
    let reset = existing_device.is_some_and(|old| old != device)
        || existing_inode.is_some_and(|old| old != inode)
        || len < offset;
    if reset {
        offset = 0;
    }
    if cursor_exists && !reset && len == offset {
        return Ok(BlockingFileOutcome {
            up_to_date: true,
            skipped: false,
            len,
            device,
            inode,
            reset,
            advanced: 0,
            new_offset: offset,
            items: Vec::new(),
            last_key: None,
            errors: 0,
        });
    }
    if len == 0 {
        return Ok(BlockingFileOutcome {
            up_to_date: false,
            skipped: false,
            len,
            device,
            inode,
            reset,
            advanced: 0,
            new_offset: 0,
            items: Vec::new(),
            last_key: None,
            errors: 0,
        });
    }

    let mut file = File::open(path).map_err(|error| format!("open {}: {error}", path.display()))?;
    let mut parser = TranscriptParser::new(harness, Some(path));
    if harness == HARNESS_CODEX {
        let mut prefix = Vec::new();
        let mut prefix_buf = [0u8; 8192];
        let mut total = 0usize;
        file.seek(SeekFrom::Start(0))
            .map_err(|error| format!("seek prefix {}: {error}", path.display()))?;
        while total < 65_536 {
            let read = file
                .read(&mut prefix_buf)
                .map_err(|error| format!("read prefix {}: {error}", path.display()))?;
            if read == 0 {
                break;
            }
            prefix.extend_from_slice(&prefix_buf[..read]);
            total += read;
            if read < prefix_buf.len() {
                break;
            }
        }
        parser.prime_from_prefix(&prefix);
    }
    file.seek(SeekFrom::Start(offset as u64))
        .map_err(|error| format!("seek {}: {error}", path.display()))?;

    let mut parsed_items: Vec<ParsedItem> = Vec::new();
    let mut last_key: Option<String> = None;
    let mut errors = 0usize;
    let mut consumed_complete: u64 = 0;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut line_total_bytes: u64 = 0;
    let mut discard_until_newline = false;
    let mut buffer = [0u8; 64 * 1024];

    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("read {}: {error}", path.display()))?;
        if read == 0 {
            break;
        }
        let mut pos = 0usize;
        while pos < read {
            if discard_until_newline {
                if let Some(rel) = buffer[pos..read].iter().position(|byte| *byte == b'\n') {
                    let bytes_before_newline = rel as u64;
                    consumed_complete += line_total_bytes + bytes_before_newline + 1;
                    line_total_bytes = 0;
                    discard_until_newline = false;
                    pos += rel + 1;
                } else {
                    line_total_bytes += (read - pos) as u64;
                    pos = read;
                }
                continue;
            }
            if let Some(rel) = buffer[pos..read].iter().position(|byte| *byte == b'\n') {
                let chunk_line_bytes = rel as u64;
                let total_line = line_total_bytes + chunk_line_bytes;
                if total_line > max_line_bytes as u64 {
                    errors += 1;
                    tracing::warn!(
                        plugin = "core",
                        module = "tailer",
                        path = %path.display(),
                        bytes = total_line,
                        max_line_bytes,
                        "skipping oversized transcript line"
                    );
                    consumed_complete += total_line + 1;
                    line_total_bytes = 0;
                    line_buf.clear();
                    pos += rel + 1;
                    continue;
                }
                line_buf.extend_from_slice(&buffer[pos..pos + rel]);
                let mut line_bytes = line_buf.as_slice();
                if line_bytes.ends_with(b"\r") {
                    line_bytes = &line_bytes[..line_bytes.len() - 1];
                }
                match std::str::from_utf8(line_bytes) {
                    Ok(line) => {
                        if !line.trim().is_empty() {
                            match parser.parse_line(line) {
                                Ok(items) => {
                                    for item in items {
                                        match &item {
                                            ParsedItem::Message(message) => {
                                                last_key = Some(message.record_key.clone());
                                            }
                                            ParsedItem::Compaction(marker) => {
                                                last_key = Some(marker.record_key.clone());
                                            }
                                        }
                                        parsed_items.push(item);
                                    }
                                }
                                Err(error) => {
                                    errors += 1;
                                    tracing::warn!(
                                        plugin = "core",
                                        module = "tailer",
                                        path = %path.display(),
                                        error = %error,
                                        "skipping malformed transcript line"
                                    );
                                }
                            }
                        }
                    }
                    Err(error) => {
                        errors += 1;
                        tracing::warn!(
                            plugin = "core",
                            module = "tailer",
                            path = %path.display(),
                            error = %error,
                            "skipping non-UTF8 transcript line"
                        );
                    }
                }
                consumed_complete += total_line + 1;
                line_total_bytes = 0;
                line_buf.clear();
                pos += rel + 1;
            } else {
                let chunk_len = (read - pos) as u64;
                if line_total_bytes + chunk_len > max_line_bytes as u64 {
                    if !discard_until_newline {
                        errors += 1;
                        tracing::warn!(
                            plugin = "core",
                            module = "tailer",
                            path = %path.display(),
                            bytes = line_total_bytes + chunk_len,
                            max_line_bytes,
                            "skipping oversized incomplete transcript line"
                        );
                    }
                    line_total_bytes += chunk_len;
                    line_buf.clear();
                    discard_until_newline = true;
                } else {
                    line_buf.extend_from_slice(&buffer[pos..read]);
                    line_total_bytes += chunk_len;
                }
                pos = read;
            }
        }
    }

    // If an oversized partial line ended at EOF without a newline, its bytes
    // are already marked oversized/error: advance past them to avoid
    // re-reading the huge prefix on every poll. Normal partial lines stay
    // unread (wait for newline).
    let skipped_partial = if discard_until_newline {
        line_total_bytes
    } else {
        0
    };
    let advanced = consumed_complete + skipped_partial;
    Ok(BlockingFileOutcome {
        up_to_date: false,
        skipped: false,
        len,
        device,
        inode,
        reset,
        advanced,
        new_offset: offset + advanced as i64,
        items: parsed_items,
        last_key,
        errors,
    })
}

impl Tailer {
    pub fn new(pool: DbPool, config: TailerConfig) -> Self {
        Self {
            pool,
            config,
            session_tools: SessionToolsConfig::default(),
            ai_summary: None,
        }
    }

    /// Attach runtime session-tool config and optional AI summary context so
    /// fallback compaction rebuilds use the real config and AI lifecycle.
    pub fn with_session_context(
        mut self,
        session_tools: SessionToolsConfig,
        ai_summary: Option<crate::session_mcp::SummaryAiContext>,
    ) -> Self {
        self.session_tools = session_tools;
        self.ai_summary = ai_summary;
        self
    }

    pub fn pool(&self) -> &DbPool {
        &self.pool
    }

    pub fn config(&self) -> &TailerConfig {
        &self.config
    }

    /// Run the polling watcher until `shutdown` becomes true (or is dropped).
    /// Individual scan errors are logged; the loop never crashes the server.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let interval = Duration::from_millis(self.config.poll_interval_ms.max(1));
        loop {
            if *shutdown.borrow() {
                break;
            }
            match self.scan_once().await {
                Ok(report) => {
                    if report.files_processed > 0 || report.errors > 0 {
                        tracing::debug!(
                            plugin = "core",
                            module = "tailer",
                            files = report.files_seen,
                            processed = report.files_processed,
                            messages = report.messages_processed,
                            errors = report.errors,
                            "tailer scan completed"
                        );
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        plugin = "core",
                        module = "tailer",
                        error = %error,
                        "tailer scan failed"
                    );
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        tracing::info!(plugin = "core", module = "tailer", "tailer stopped");
    }

    pub fn spawn(self, shutdown: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(self.run(shutdown))
    }

    /// One incremental scan of all configured harness roots. Safe when
    /// directories are absent (treated as empty).
    pub async fn scan_once(&self) -> Result<ScanReport, TailerError> {
        // Serialize poll-loop and checkpoint/pre-compact scans in this process
        // so cursor updates and replay dedup cannot race.
        let _guard = SCAN_LOCK.lock().await;
        self.scan_once_locked().await
    }

    async fn scan_once_locked(&self) -> Result<ScanReport, TailerError> {
        let mut report = ScanReport::default();
        let mut seen = HashSet::new();
        let roots = [
            (
                HARNESS_CLAUDE_CODE,
                self.config.claude_projects_dir.as_str(),
            ),
            (HARNESS_CODEX, self.config.codex_sessions_dir.as_str()),
        ];
        for (harness, raw_root) in roots {
            let Some(root) = expand_tilde(raw_root) else {
                tracing::warn!(
                    plugin = "core",
                    module = "tailer",
                    harness,
                    path = raw_root,
                    "tailer path could not be expanded (HOME missing)"
                );
                continue;
            };
            let root_for_scan = root.clone();
            let files = tokio::task::spawn_blocking(move || {
                if !root_for_scan.is_dir() {
                    return Vec::new();
                }
                let mut files = Vec::new();
                collect_jsonl_files(&root_for_scan, &mut files);
                files.sort();
                files
            })
            .await
            .unwrap_or_default();
            for file in files {
                if !seen.insert((harness.to_string(), file.clone())) {
                    continue;
                }
                report.files_seen += 1;
                match self.process_file(&file, harness).await {
                    Ok(file_report) => {
                        report.files_processed += file_report.files_processed;
                        report.bytes_processed += file_report.bytes_processed;
                        report.messages_processed += file_report.messages_processed;
                        report.events_inserted += file_report.events_inserted;
                        report.projections_created += file_report.projections_created;
                        report.compactions_detected += file_report.compactions_detected;
                        report.errors += file_report.errors;
                    }
                    Err(error) => {
                        report.errors += 1;
                        tracing::warn!(
                            plugin = "core",
                            module = "tailer",
                            harness,
                            path = %file.display(),
                            error = %error,
                            "failed to tail transcript file"
                        );
                    }
                }
            }
        }
        Ok(report)
    }

    async fn process_file(&self, path: &Path, harness: &str) -> Result<ScanReport, TailerError> {
        let mut report = ScanReport::default();
        let path_string = path.to_string_lossy().into_owned();
        let source_id = format!("sessions:{harness}");
        let dialect = self.pool.dialect();
        let ph1 = dialect.placeholder(1);
        let ph2 = dialect.placeholder(2);
        let cursor_sql = format!(
            "SELECT device, inode, byte_offset, last_uuid FROM core_file_cursors WHERE source_id = {ph1} AND path = {ph2}"
        );
        let existing: Option<CursorRow> = fetch_optional_tailer!(
            &self.pool,
            &cursor_sql,
            CursorRow,
            [&source_id, &path_string]
        );
        let existing_device = existing.as_ref().and_then(|row| row.0);
        let existing_inode = existing.as_ref().and_then(|row| row.1);
        let existing_offset = existing.as_ref().map(|row| row.2).unwrap_or(0);
        let cursor_exists = existing.is_some();
        let old_last_uuid = existing.as_ref().and_then(|row| row.3.clone());

        let path_for_blocking = path.to_path_buf();
        let harness_owned = harness.to_string();
        let max_line_bytes = self.config.max_line_bytes;
        let outcome = tokio::task::spawn_blocking(move || {
            read_file_blocking(
                &path_for_blocking,
                &harness_owned,
                cursor_exists,
                existing_device,
                existing_inode,
                existing_offset,
                max_line_bytes,
            )
        })
        .await
        .map_err(|error| TailerError::Io(format!("tailer blocking read task failed: {error}")))?
        .map_err(TailerError::Io)?;

        if outcome.up_to_date || outcome.skipped {
            return Ok(report);
        }
        if outcome.len == 0 {
            if outcome.reset {
                self.save_cursor(
                    &source_id,
                    &path_string,
                    outcome.device,
                    outcome.inode,
                    0,
                    old_last_uuid,
                )
                .await?;
            }
            return Ok(report);
        }
        report.errors += outcome.errors;

        let mut sessions_by_external: HashMap<String, AgentSession> = HashMap::new();
        let mut normalized_events = Vec::new();
        let mut derived_messages: Vec<TranscriptMessage> = Vec::new();
        let mut fallback_compactions: Vec<(AgentSession, CompactionRecord)> = Vec::new();

        for item in &outcome.items {
            match item {
                ParsedItem::Message(message) => {
                    let session = self
                        .ensure_session(message, &mut sessions_by_external)
                        .await?;
                    let event = message.to_normalized_event(&message.session_id);
                    let _ = &session;
                    normalized_events.push(event);
                    derived_messages.push(message.clone());
                }
                ParsedItem::Compaction(marker) => {
                    let session = self
                        .ensure_compaction_session(marker, &mut sessions_by_external)
                        .await?;
                    normalized_events.push(marker.to_normalized_event(&marker.session_id));
                    fallback_compactions.push((session, marker.clone()));
                }
            }
        }

        if !normalized_events.is_empty() {
            let source_id = format!("sessions:{harness}");
            let ingest_report = Ingestor::new(&self.pool)
                .ingest(&source_id, "tailer", &normalized_events)
                .await?;
            report.events_inserted += ingest_report.inserted_events;
            report.projections_created += ingest_report.projected_messages;
            for message in &derived_messages {
                // Ingest is already committed: a derivation failure must not
                // abort the file/cursor (otherwise every poll replays the file
                // and later lines stall). Log, count, and continue.
                match self.derive_message(message).await {
                    Ok(()) => {}
                    Err(error) => {
                        report.errors += 1;
                        tracing::warn!(
                            plugin = "core",
                            module = "tailer",
                            path = %path.display(),
                            event_id = %message.event_id,
                            error = %error,
                            "post-commit message derivation failed; continuing"
                        );
                    }
                }
                report.messages_processed += 1;
            }
            for (session, marker) in &fallback_compactions {
                match self.record_fallback_compaction(session, marker).await {
                    Ok(true) => report.compactions_detected += 1,
                    Ok(false) => {}
                    Err(error) => {
                        report.errors += 1;
                        tracing::warn!(
                            plugin = "core",
                            module = "tailer",
                            path = %path.display(),
                            compaction_key = %marker.record_key,
                            error = %error,
                            "fallback compaction record failed; continuing"
                        );
                    }
                }
            }
        }

        if outcome.advanced > 0 || outcome.reset {
            self.save_cursor(
                &source_id,
                &path_string,
                outcome.device,
                outcome.inode,
                outcome.new_offset,
                outcome.last_key.or(old_last_uuid),
            )
            .await?;
            report.bytes_processed += outcome.advanced;
        }
        if !outcome.items.is_empty() {
            report.files_processed += 1;
        }
        Ok(report)
    }

    async fn ensure_session(
        &self,
        message: &TranscriptMessage,
        cache: &mut HashMap<String, AgentSession>,
    ) -> Result<AgentSession, TailerError> {
        if let Some(session) = cache.get(&message.session_id) {
            let model_changed = message
                .model
                .as_deref()
                .is_some_and(|model| session.model.as_deref() != Some(model));
            let cwd_changed = message
                .cwd
                .as_deref()
                .is_some_and(|cwd| session.cwd.as_deref() != Some(cwd));
            if !model_changed && !cwd_changed {
                return Ok(session.clone());
            }
        }
        let session = self
            .register_or_update_session(
                &message.harness,
                &message.session_id,
                message.parent_session_id.clone(),
                message.agent_kind.clone(),
                message.cwd.clone(),
                message.model.clone(),
                message.ts,
            )
            .await?;
        cache.insert(message.session_id.clone(), session.clone());
        Ok(session)
    }

    async fn ensure_compaction_session(
        &self,
        marker: &CompactionRecord,
        cache: &mut HashMap<String, AgentSession>,
    ) -> Result<AgentSession, TailerError> {
        if let Some(session) = cache.get(&marker.session_id) {
            return Ok(session.clone());
        }
        let session = self
            .register_or_update_session(
                &marker.harness,
                &marker.session_id,
                marker.parent_session_id.clone(),
                marker.agent_kind.clone(),
                None,
                None,
                marker.ts,
            )
            .await?;
        cache.insert(marker.session_id.clone(), session.clone());
        Ok(session)
    }

    #[allow(clippy::too_many_arguments)]
    async fn register_or_update_session(
        &self,
        harness: &str,
        external_session_id: &str,
        parent_external: Option<String>,
        agent_kind: Option<String>,
        cwd: Option<String>,
        model: Option<String>,
        ts: i64,
    ) -> Result<AgentSession, TailerError> {
        let registry = SessionRegistry::new(&self.pool);
        let existing = registry
            .find_session_by_external(harness, external_session_id)
            .await?;
        let mut parent_internal = existing
            .as_ref()
            .and_then(|session| session.parent_session_id.clone());
        if let Some(parent_ext) = parent_external.as_deref()
            && parent_ext != external_session_id
        {
            let parent = match registry
                .find_session_by_external(harness, parent_ext)
                .await?
            {
                Some(parent) => parent,
                None => {
                    let title = parent_ext.rsplit('/').next().map(str::to_string);
                    registry
                        .register(RegisterSession {
                            external_session_id: parent_ext.to_string(),
                            harness: harness.to_string(),
                            project_id: None,
                            parent_session_id: None,
                            agent_kind: Some("main".to_string()),
                            cwd: None,
                            repo: None,
                            branch: None,
                            model: None,
                            context_limit_tokens: None,
                            compact_threshold_tokens: None,
                            status: None,
                            started_at: None,
                            ended_at: None,
                            title,
                        })
                        .await?
                }
            };
            parent_internal = Some(parent.session_id);
        }
        let resolved_kind =
            if agent_kind.as_deref() == Some("subagent") || parent_external.is_some() {
                Some("subagent".to_string())
            } else {
                agent_kind.clone()
            };
        let needs_update = existing.is_none()
            || parent_internal != existing.as_ref().and_then(|s| s.parent_session_id.clone())
            || resolved_kind.as_deref().is_some_and(|kind| {
                existing
                    .as_ref()
                    .is_some_and(|session| session.agent_kind != kind)
            })
            || cwd.as_deref().is_some_and(|value| {
                existing
                    .as_ref()
                    .is_some_and(|session| session.cwd.as_deref() != Some(value))
            })
            || model.as_deref().is_some_and(|value| {
                existing
                    .as_ref()
                    .is_some_and(|session| session.model.as_deref() != Some(value))
            });
        if !needs_update && let Some(session) = existing {
            return Ok(session);
        }
        let started_at = (ts > 0)
            .then(|| chrono::DateTime::from_timestamp_millis(ts).map(|time| time.to_rfc3339()))
            .flatten();
        let session = registry
            .register(RegisterSession {
                external_session_id: external_session_id.to_string(),
                harness: harness.to_string(),
                project_id: None,
                parent_session_id: parent_internal,
                agent_kind: resolved_kind,
                cwd,
                repo: None,
                branch: None,
                model,
                context_limit_tokens: None,
                compact_threshold_tokens: None,
                status: None,
                started_at: if existing.is_none() { started_at } else { None },
                ended_at: None,
                title: if existing.is_none() {
                    Some(
                        external_session_id
                            .rsplit('/')
                            .next()
                            .unwrap_or(external_session_id)
                            .to_string(),
                    )
                } else {
                    None
                },
            })
            .await?;
        Ok(session)
    }

    async fn derive_message(&self, message: &TranscriptMessage) -> Result<(), TailerError> {
        derive_message_fields(&self.pool, &self.config, message).await
    }

    async fn record_fallback_compaction(
        &self,
        session: &AgentSession,
        marker: &CompactionRecord,
    ) -> Result<bool, TailerError> {
        let affected = record_fallback_compaction_for(&self.pool, session, marker).await?;
        if affected {
            crate::session_mcp::spawn_background_rebuild_with_context(
                self.pool.clone(),
                session.session_id.clone(),
                self.session_tools.clone(),
                self.ai_summary.clone(),
            );
        }
        Ok(affected)
    }

    async fn save_cursor(
        &self,
        source_id: &str,
        path: &str,
        device: i64,
        inode: i64,
        byte_offset: i64,
        last_uuid: Option<String>,
    ) -> Result<(), TailerError> {
        let dialect = self.pool.dialect();
        let now = Utc::now().to_rfc3339();
        let conflict = match dialect {
            Dialect::MySql => {
                "ON DUPLICATE KEY UPDATE device = VALUES(device), inode = VALUES(inode), byte_offset = VALUES(byte_offset), last_uuid = VALUES(last_uuid), updated_at = VALUES(updated_at)"
            }
            _ => {
                "ON CONFLICT (source_id, path) DO UPDATE SET device = excluded.device, inode = excluded.inode, byte_offset = excluded.byte_offset, last_uuid = excluded.last_uuid, updated_at = excluded.updated_at"
            }
        };
        let sql = format!(
            "INSERT INTO core_file_cursors (source_id, path, device, inode, byte_offset, last_uuid, updated_at) VALUES ({}, {}, {}, {}, {}, {}, {}) {conflict}",
            dialect.placeholder(1),
            dialect.placeholder(2),
            dialect.placeholder(3),
            dialect.placeholder(4),
            dialect.placeholder(5),
            dialect.placeholder(6),
            dialect.placeholder(7)
        );
        execute_tailer!(
            &self.pool,
            &sql,
            [
                source_id,
                path,
                Some(device),
                Some(inode),
                byte_offset,
                last_uuid.as_deref(),
                &now
            ]
        );
        Ok(())
    }
}

/// Post-commit text derivation shared by the live tailer and the Claude bulk
/// importer (task 22). Normalizes `messages.normalized_body`, tokens, salience
/// and metadata without touching `events.json` or `messages.text_body`.
pub(crate) async fn derive_message_fields(
    pool: &DbPool,
    config: &TailerConfig,
    message: &TranscriptMessage,
) -> Result<(), TailerError> {
    let estimator = HeuristicTokenEstimator::new();
    let dialect = pool.dialect();
    let ph1 = dialect.placeholder(1);
    let row_sql = format!(
        "SELECT chat_id, text_body, metadata, normalized_body FROM messages WHERE event_id = {ph1}"
    );
    let row: Option<DeriveRow> =
        fetch_optional_tailer!(pool, &row_sql, DeriveRow, [&message.event_id]);
    let Some((chat_id, text_body, metadata, _normalized)) = row else {
        return Ok(());
    };
    let full_text = text_body.unwrap_or_else(|| message.text.clone());
    let normalized_cfg = &config.normalization;
    let mut duplicate_of: Option<String> = None;
    if message.role == "tool" && full_text.chars().count() >= normalized_cfg.repeated_min_chars {
        let hash = tool_output_hash(&message.role, &message.kind, &full_text);
        let pattern = format!("%\"content_hash\":\"{hash}\"%");
        let ph2 = dialect.placeholder(2);
        let ph3 = dialect.placeholder(3);
        let ph4 = dialect.placeholder(4);
        let dup_sql = format!(
            "SELECT event_id FROM messages WHERE chat_id = {ph1} AND event_id <> {ph2} AND metadata LIKE {ph3} AND metadata NOT LIKE {ph4} ORDER BY origin_server_ts ASC, event_id ASC LIMIT 1"
        );
        let not_duplicate = "%\"duplicate_of\"%";
        let existing_dup: Option<(String,)> = fetch_optional_tailer!(
            pool,
            &dup_sql,
            (String,),
            [&chat_id, &message.event_id, &pattern, &not_duplicate]
        );
        duplicate_of = existing_dup.map(|row| row.0);
    }
    let normalized = normalize_message(
        &message.role,
        &message.kind,
        &full_text,
        normalized_cfg,
        duplicate_of.as_deref(),
    );
    let token_count = estimator.estimate(&normalized.text);
    let salience = salience_for(&message.role, &message.kind, duplicate_of.is_some());
    let metadata_value = derived_metadata(
        metadata.as_deref(),
        &message.role,
        &message.kind,
        &normalized,
        token_count,
        salience,
        estimator.metadata(),
    );
    let metadata_json = serde_json::to_string(&metadata_value).unwrap_or_else(|_| "{}".to_string());
    let ph1 = dialect.placeholder(1);
    let ph2 = dialect.placeholder(2);
    let ph3 = dialect.placeholder(3);
    let ph4 = dialect.placeholder(4);
    let ph5 = dialect.placeholder(5);
    let update_sql = format!(
        "UPDATE messages SET normalized_body = {ph1}, token_count = {ph2}, salience = {ph3}, metadata = {ph4} WHERE event_id = {ph5}"
    );
    // Use i64 for token_count across PG/MySQL/SQLite.
    let token_count_i64 = token_count as i64;
    execute_tailer!(
        pool,
        &update_sql,
        [
            Some(normalized.text.as_str()),
            Some(token_count_i64),
            Some(salience),
            Some(metadata_json.as_str()),
            &message.event_id
        ]
    );
    Ok(())
}

/// Deterministic fallback compaction record shared with the Claude bulk
/// importer (`tc_<sha256(session_id:record_key)>`, idempotent ON CONFLICT).
pub(crate) async fn record_fallback_compaction_for(
    pool: &DbPool,
    session: &AgentSession,
    marker: &CompactionRecord,
) -> Result<bool, TailerError> {
    let estimator = HeuristicTokenEstimator::new();
    let dialect = pool.dialect();
    let mut hasher = Sha256::new();
    hasher.update(session.session_id.as_bytes());
    hasher.update(b":");
    hasher.update(marker.record_key.as_bytes());
    let compaction_id = format!("tc_{}", hex::encode(hasher.finalize()));
    let ph1 = dialect.placeholder(1);
    let prev_compaction_sql = format!(
        "SELECT to_event_id FROM compaction_events WHERE session_id = {ph1} ORDER BY created_at DESC, compaction_id DESC LIMIT 1"
    );
    let prev_compaction: Option<(Option<String>,)> = fetch_optional_tailer!(
        pool,
        &prev_compaction_sql,
        (Option<String>,),
        [&session.session_id]
    );
    let prev_checkpoint_sql = format!(
        "SELECT covered_to_event_id FROM session_checkpoints WHERE session_id = {ph1} AND covered_to_event_id IS NOT NULL ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1"
    );
    let prev_checkpoint: Option<(String,)> =
        fetch_optional_tailer!(pool, &prev_checkpoint_sql, (String,), [&session.session_id]);
    let from_event_id = prev_compaction
        .and_then(|row| row.0)
        .or_else(|| prev_checkpoint.map(|row| row.0));
    let ph3 = dialect.placeholder(3);
    let ph4 = dialect.placeholder(4);
    let last_before_sql = format!(
        "SELECT event_id FROM messages WHERE chat_id = {ph3} AND origin_server_ts <= {ph4} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1"
    );
    let last_event_id: Option<(String,)> = fetch_optional_tailer!(
        pool,
        &last_before_sql,
        (String,),
        [&session.chat_id, marker.ts]
    );
    let last_event_id = match last_event_id {
        Some((id,)) => Some(id),
        None => {
            let fallback_sql = format!(
                "SELECT event_id FROM messages WHERE chat_id = {ph1} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1"
            );
            fetch_optional_tailer!(pool, &fallback_sql, (String,), [&session.chat_id])
                .map(|row: (String,)| row.0)
        }
    };
    let now = Utc::now().to_rfc3339();
    let summary_tokens = if marker.summary.trim().is_empty() {
        None
    } else {
        Some(estimator.estimate(&marker.summary) as i64)
    };
    let conflict = match dialect {
        Dialect::MySql => "ON DUPLICATE KEY UPDATE compaction_id = compaction_id",
        _ => "ON CONFLICT (compaction_id) DO NOTHING",
    };
    let insert_sql = format!(
        "INSERT INTO compaction_events (compaction_id, session_id, trigger_kind, from_event_id, to_event_id, summary_text, summary_tokens, pre_tokens, post_tokens, model, prompt_hash, created_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}) {conflict}",
        dialect.placeholder(1),
        dialect.placeholder(2),
        dialect.placeholder(3),
        dialect.placeholder(4),
        dialect.placeholder(5),
        dialect.placeholder(6),
        dialect.placeholder(7),
        dialect.placeholder(8),
        dialect.placeholder(9),
        dialect.placeholder(10),
        dialect.placeholder(11),
        dialect.placeholder(12)
    );
    let affected = execute_tailer!(
        pool,
        &insert_sql,
        [
            &compaction_id,
            &session.session_id,
            &marker.trigger,
            from_event_id.as_deref(),
            last_event_id.as_deref(),
            &marker.summary,
            summary_tokens,
            marker.pre_tokens,
            Option::<i64>::None,
            Option::<String>::None,
            Option::<String>::None,
            &now
        ]
    );
    Ok(affected > 0)
}

fn expand_tilde(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed == "~" {
        return std::env::var_os("HOME").map(PathBuf::from);
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        let home = std::env::var_os("HOME")?;
        return Some(PathBuf::from(home).join(rest));
    }
    Some(PathBuf::from(trimmed))
}

#[cfg(unix)]
fn device_inode(metadata: &Metadata) -> (i64, i64) {
    use std::os::unix::fs::MetadataExt as _;
    (metadata.dev() as i64, metadata.ino() as i64)
}

#[cfg(not(unix))]
fn device_inode(_metadata: &Metadata) -> (i64, i64) {
    (0, 0)
}

fn collect_jsonl_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            if let Some(name) = path.file_name().and_then(|value| value.to_str())
                && matches!(name, "tool-results" | "file-history")
            {
                continue;
            }
            collect_jsonl_files(&path, out);
        } else if file_type.is_file() {
            let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            if name.starts_with(".orphaned-") || name.contains(".superseded-") {
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) == Some("jsonl") {
                out.push(path);
            }
        }
    }
}

/// Public helper for tests/tools: read a file cursor row from the core table.
pub async fn get_file_cursor(
    pool: &DbPool,
    source_id: &str,
    path: &str,
) -> Result<Option<FileCursor>, TailerError> {
    let dialect = pool.dialect();
    let ph1 = dialect.placeholder(1);
    let ph2 = dialect.placeholder(2);
    let sql = format!(
        "SELECT source_id, path, device, inode, byte_offset, last_uuid FROM core_file_cursors WHERE source_id = {ph1} AND path = {ph2}"
    );
    let row: Option<CursorFullRow> =
        fetch_optional_tailer!(pool, &sql, CursorFullRow, [source_id, path]);
    Ok(row.map(|row| FileCursor {
        source_id: row.0,
        path: row.1,
        device: row.2,
        inode: row.3,
        byte_offset: row.4,
        last_uuid: row.5,
    }))
}
