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

use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::config::TailerConfig;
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
    estimator: HeuristicTokenEstimator,
}

impl Tailer {
    pub fn new(pool: DbPool, config: TailerConfig) -> Self {
        Self {
            pool,
            config,
            estimator: HeuristicTokenEstimator::new(),
        }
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
            if !root.is_dir() {
                continue;
            }
            let mut files = Vec::new();
            collect_jsonl_files(&root, &mut files);
            files.sort();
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
        let metadata = std::fs::metadata(path)
            .map_err(|error| TailerError::Io(format!("stat {}: {error}", path.display())))?;
        if !metadata.is_file() {
            return Ok(report);
        }
        let len = metadata.len() as i64;
        let (device, inode) = device_inode(&metadata);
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
        let mut offset = existing.as_ref().map(|row| row.2.max(0)).unwrap_or(0);
        let reset = match &existing {
            Some((old_device, old_inode, _, _)) => {
                old_device.is_some_and(|old| old != device)
                    || old_inode.is_some_and(|old| old != inode)
                    || len < offset
            }
            None => false,
        };
        if reset {
            offset = 0;
        }
        let cursor_exists = existing.is_some();
        if cursor_exists && !reset && len == offset {
            return Ok(report);
        }
        if len == 0 {
            if reset {
                self.save_cursor(
                    &source_id,
                    &path_string,
                    device,
                    inode,
                    0,
                    existing.as_ref().and_then(|row| row.3.clone()),
                )
                .await?;
            }
            return Ok(report);
        }

        // Prime Codex metadata from the beginning of the file so a restart
        // starting at a non-zero offset still knows session/parent ids.
        let mut parser = TranscriptParser::new(harness, Some(path));
        if harness == HARNESS_CODEX {
            let mut prefix = Vec::new();
            if let Ok(mut file) = File::open(path) {
                let mut buffer = [0u8; 8192];
                let mut total = 0usize;
                while total < 65_536 {
                    match file.read(&mut buffer) {
                        Ok(0) | Err(_) => break,
                        Ok(read) => {
                            prefix.extend_from_slice(&buffer[..read]);
                            total += read;
                            if read < buffer.len() {
                                break;
                            }
                        }
                    }
                }
            }
            parser.prime_from_prefix(&prefix);
        }

        let mut file = File::open(path)
            .map_err(|error| TailerError::Io(format!("open {}: {error}", path.display())))?;
        file.seek(SeekFrom::Start(offset as u64))
            .map_err(|error| TailerError::Io(format!("seek {}: {error}", path.display())))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| TailerError::Io(format!("read {}: {error}", path.display())))?;
        if bytes.is_empty() {
            return Ok(report);
        }

        let mut consumed = 0usize;
        let mut parsed_items: Vec<ParsedItem> = Vec::new();
        let mut last_key: Option<String> = None;
        for line_slice in bytes.split_inclusive(|byte| *byte == b'\n') {
            if !line_slice.ends_with(b"\n") {
                // Incomplete last line: leave it unread (offset stays before it).
                break;
            }
            let line_len = line_slice.len();
            if line_len > self.config.max_line_bytes {
                tracing::warn!(
                    plugin = "core",
                    module = "tailer",
                    path = %path.display(),
                    bytes = line_len,
                    "skipping oversized transcript line"
                );
                consumed += line_len;
                continue;
            }
            consumed += line_len;
            let mut line_bytes = &line_slice[..line_len - 1];
            if line_bytes.ends_with(b"\r") {
                line_bytes = &line_bytes[..line_bytes.len() - 1];
            }
            let line = match std::str::from_utf8(line_bytes) {
                Ok(text) => text,
                Err(error) => {
                    tracing::warn!(
                        plugin = "core",
                        module = "tailer",
                        path = %path.display(),
                        error = %error,
                        "skipping non-UTF8 transcript line"
                    );
                    report.errors += 1;
                    continue;
                }
            };
            if line.trim().is_empty() {
                continue;
            }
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
                    tracing::warn!(
                        plugin = "core",
                        module = "tailer",
                        path = %path.display(),
                        error = %error,
                        "skipping malformed transcript line"
                    );
                    report.errors += 1;
                }
            }
        }

        let mut sessions_by_external: HashMap<String, AgentSession> = HashMap::new();
        let mut normalized_events = Vec::new();
        let mut derived_messages: Vec<TranscriptMessage> = Vec::new();
        let mut fallback_compactions: Vec<(AgentSession, CompactionRecord)> = Vec::new();

        for item in &parsed_items {
            match item {
                ParsedItem::Message(message) => {
                    let session = self
                        .ensure_session(message, &mut sessions_by_external)
                        .await?;
                    let event = message.to_normalized_event(&message.session_id);
                    // `event.chat` is the external session id; ingest resolves
                    // it via (source `sessions:<harness>`, chats.external_id).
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
                self.derive_message(message).await?;
                report.messages_processed += 1;
            }
            for (session, marker) in &fallback_compactions {
                if self.record_fallback_compaction(session, marker).await? {
                    report.compactions_detected += 1;
                }
            }
        }

        if consumed > 0 || reset {
            let new_offset = offset + consumed as i64;
            self.save_cursor(
                &source_id,
                &path_string,
                device,
                inode,
                new_offset,
                last_key.or_else(|| existing.as_ref().and_then(|row| row.3.clone())),
            )
            .await?;
            report.bytes_processed += consumed as u64;
        }
        if !parsed_items.is_empty() {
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
        let dialect = self.pool.dialect();
        let ph1 = dialect.placeholder(1);
        let row_sql = format!(
            "SELECT chat_id, text_body, metadata, normalized_body FROM messages WHERE event_id = {ph1}"
        );
        let row: Option<DeriveRow> =
            fetch_optional_tailer!(&self.pool, &row_sql, DeriveRow, [&message.event_id]);
        let Some((chat_id, text_body, metadata, _normalized)) = row else {
            return Ok(());
        };
        let full_text = text_body.unwrap_or_else(|| message.text.clone());
        let normalized_cfg = &self.config.normalization;
        let mut duplicate_of: Option<String> = None;
        if message.role == "tool" && full_text.chars().count() >= normalized_cfg.repeated_min_chars
        {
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
                &self.pool,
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
        let token_count = self.estimator.estimate(&normalized.text);
        let salience = salience_for(&message.role, &message.kind, duplicate_of.is_some());
        let metadata_value = derived_metadata(
            metadata.as_deref(),
            &message.role,
            &message.kind,
            &normalized,
            token_count,
            salience,
            self.estimator.metadata(),
        );
        let metadata_json =
            serde_json::to_string(&metadata_value).unwrap_or_else(|_| "{}".to_string());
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
            &self.pool,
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

    async fn record_fallback_compaction(
        &self,
        session: &AgentSession,
        marker: &CompactionRecord,
    ) -> Result<bool, TailerError> {
        let dialect = self.pool.dialect();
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
            &self.pool,
            &prev_compaction_sql,
            (Option<String>,),
            [&session.session_id]
        );
        let prev_checkpoint_sql = format!(
            "SELECT covered_to_event_id FROM session_checkpoints WHERE session_id = {ph1} AND covered_to_event_id IS NOT NULL ORDER BY created_at DESC, checkpoint_id DESC LIMIT 1"
        );
        let prev_checkpoint: Option<(String,)> = fetch_optional_tailer!(
            &self.pool,
            &prev_checkpoint_sql,
            (String,),
            [&session.session_id]
        );
        let from_event_id = prev_compaction
            .and_then(|row| row.0)
            .or_else(|| prev_checkpoint.map(|row| row.0));
        let ph3 = dialect.placeholder(3);
        let ph4 = dialect.placeholder(4);
        let last_before_sql = format!(
            "SELECT event_id FROM messages WHERE chat_id = {ph3} AND origin_server_ts <= {ph4} ORDER BY origin_server_ts DESC, event_id DESC LIMIT 1"
        );
        let last_event_id: Option<(String,)> = fetch_optional_tailer!(
            &self.pool,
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
                fetch_optional_tailer!(&self.pool, &fallback_sql, (String,), [&session.chat_id])
                    .map(|row: (String,)| row.0)
            }
        };
        let now = Utc::now().to_rfc3339();
        let summary_tokens = if marker.summary.trim().is_empty() {
            None
        } else {
            Some(self.estimator.estimate(&marker.summary) as i64)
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
            &self.pool,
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
