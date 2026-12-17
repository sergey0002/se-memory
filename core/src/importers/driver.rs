//! Importer connector driver for the task-21 backfill API (FR-2.2, spec
//! §12.2). Reads the configured local export, filters by the requested period
//! and chat, and writes resumable batches through the shared
//! `BackfillBatchSink` (which persists `job_cursor` and job `stats`).

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::backfill::driver::{
    BackfillBatchSink, BackfillRange, ConnectorDriver, DriverError, DriverMode, DriverStatus,
};
use crate::config::{AppConfig, ImporterConfig, TailerConfig};
use crate::db::DbPool;
use crate::ingest::NormalizedEvent;
use async_trait::async_trait;

use super::common::{
    IMPORT_PROVENANCE, ImportError, ImportFilter, ImportKind, ImportOptions, ParsedExport,
    PreparedEvent, prepare_import, resolve_chat_aliases,
};

#[derive(Debug, thiserror::Error)]
pub enum ImportDriverError {
    #[error("invalid importer config: {0}")]
    Config(String),
    #[error("importer driver I/O error: {0}")]
    Io(String),
    #[error(transparent)]
    Import(#[from] ImportError),
}

/// Connector driver that imports a local export through the backfill job
/// queue. `provenance` is reported as `import` (task 22) while the task-21
/// fixture/mautrix drivers keep the default `backfill` provenance.
pub struct ImporterBackfillDriver {
    pool: DbPool,
    source_id: String,
    kind: ImportKind,
    path: PathBuf,
    files_dir: PathBuf,
    server_name: String,
    project_id: Option<String>,
    chat_filter: Option<String>,
    batch_size: usize,
    tailer_config: TailerConfig,
    started: AtomicBool,
}

impl ImporterBackfillDriver {
    pub fn new(
        pool: DbPool,
        source_id: impl Into<String>,
        kind: ImportKind,
        path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            pool,
            source_id: source_id.into(),
            kind,
            path: path.into(),
            files_dir: PathBuf::from("data/files"),
            server_name: "localhost".to_string(),
            project_id: None,
            chat_filter: None,
            batch_size: 100,
            tailer_config: TailerConfig::default(),
            started: AtomicBool::new(false),
        }
    }

    pub fn from_config_entry(
        pool: DbPool,
        config: &AppConfig,
        entry: &ImporterConfig,
    ) -> Result<Self, ImportDriverError> {
        let source_id = entry.source_id.trim();
        if source_id.is_empty() {
            return Err(ImportDriverError::Config(
                "importers[].source_id must not be empty".to_string(),
            ));
        }
        let kind = ImportKind::parse(&entry.kind).ok_or_else(|| {
            ImportDriverError::Config(format!(
                "importers[].kind '{}' is not telegram-desktop|discord-chat-exporter|claude-jsonl",
                entry.kind
            ))
        })?;
        let path = entry.path.trim();
        if path.is_empty() {
            return Err(ImportDriverError::Config(
                "importers[].path must not be empty".to_string(),
            ));
        }
        let mut driver = Self::new(pool, source_id, kind, PathBuf::from(path))
            .with_files_dir(&config.files_dir)
            .with_server_name(&config.server.server_name)
            .with_tailer_config(config.tailer.clone());
        driver.project_id = entry.project.clone();
        driver.chat_filter = entry.chat.clone();
        if let Some(batch_size) = entry.batch_size {
            driver.batch_size = batch_size.max(1);
        }
        Ok(driver)
    }

    pub fn with_files_dir(mut self, files_dir: impl Into<PathBuf>) -> Self {
        self.files_dir = files_dir.into();
        self
    }

    pub fn with_server_name(mut self, server_name: impl Into<String>) -> Self {
        self.server_name = server_name.into();
        self
    }

    pub fn with_project(mut self, project_id: Option<String>) -> Self {
        self.project_id = project_id;
        self
    }

    pub fn with_chat_filter(mut self, chat_filter: Option<String>) -> Self {
        self.chat_filter = chat_filter;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_tailer_config(mut self, tailer_config: TailerConfig) -> Self {
        self.tailer_config = tailer_config;
        self
    }

    pub fn kind(&self) -> ImportKind {
        self.kind
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn options(&self) -> ImportOptions {
        let mut options = ImportOptions::new(self.source_id.clone(), self.path.clone())
            .with_files_dir(self.files_dir.clone())
            .with_server_name(self.server_name.clone())
            .with_project(self.project_id.clone())
            .with_chat_filter(self.chat_filter.clone())
            .with_batch_size(self.batch_size)
            .with_tailer_config(self.tailer_config.clone());
        options.batch_size = self.batch_size;
        options
    }
}

fn parse_cursor(cursor: &str) -> Result<usize, DriverError> {
    let value = cursor
        .strip_prefix("batch:")
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or_else(|| DriverError::InvalidCursor(cursor.to_string()))?;
    Ok(value)
}

/// Convert a prepared-event slice into plain `NormalizedEvent`s for the sink.
fn batch_events(events: &[PreparedEvent]) -> Vec<NormalizedEvent> {
    events.iter().map(|item| item.event.clone()).collect()
}

fn filter_for_range(kind: ImportKind, aliases: Vec<String>, range: &BackfillRange) -> ImportFilter {
    let _ = kind;
    ImportFilter {
        from_ts: Some(range.from_ts),
        to_ts: Some(range.to_ts),
        chat_aliases: aliases,
    }
}

#[allow(clippy::too_many_arguments)]
fn log_driver_report(
    kind: ImportKind,
    source_id: &str,
    parsed: &ParsedExport,
    selected_events: usize,
    inserted: usize,
    skipped: usize,
    errors: usize,
    last_error: Option<&str>,
) {
    tracing::info!(
        plugin = "importers",
        driver = "backfill",
        kind = kind.as_str(),
        source_id = source_id,
        sources = parsed.files,
        events = selected_events,
        inserted = inserted,
        skipped = skipped,
        errors = errors,
        last_error = last_error.unwrap_or(""),
        "backfill importer completed"
    );
}

#[async_trait]
impl ConnectorDriver for ImporterBackfillDriver {
    fn source_id(&self) -> &str {
        &self.source_id
    }

    fn mode(&self) -> DriverMode {
        DriverMode::Command
    }

    fn local_exports_dir(&self) -> Option<PathBuf> {
        Some(self.path.clone())
    }

    fn backfill_provenance(&self) -> &'static str {
        IMPORT_PROVENANCE
    }

    fn ingest_source_id(&self) -> Option<String> {
        Some(self.kind.db_source_id(&self.source_id))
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
        let aliases = resolve_chat_aliases(
            &self.pool,
            self.kind,
            range.chat_id.as_deref().or(self.chat_filter.as_deref()),
        )
        .await
        .map_err(|error| DriverError::InvalidFixture(error.to_string()))?;
        let options = self.options();
        let filter = filter_for_range(self.kind, aliases, &range);
        let prepared = prepare_import(&self.pool, self.kind, &options, &filter)
            .await
            .map_err(|error| match error {
                ImportError::InvalidPath(_) | ImportError::Io(_) => {
                    DriverError::Io(error.to_string())
                }
                other => DriverError::InvalidFixture(other.to_string()),
            })?;
        let report = prepared.report.clone();
        sink.record_import_summary(report.sources_imported as u64, report.chats as u64)
            .await;
        let mut errors = report.errors;
        let mut last_error = report.last_error.clone();
        let error_message = last_error
            .clone()
            .unwrap_or_else(|| "import record error".to_string());
        for _ in 0..report.errors {
            sink.record_error(&error_message).await;
        }

        let total = prepared.events.len();
        let start_offset = match range.cursor.as_deref() {
            None => 0usize,
            Some(saved) => {
                let batch_no = parse_cursor(saved)?;
                let offset = batch_no.saturating_mul(self.batch_size.max(1));
                if offset > total {
                    return Err(DriverError::InvalidCursor(saved.to_string()));
                }
                offset
            }
        };
        let mut inserted = 0usize;
        let mut skipped = 0usize;
        if prepared.events.is_empty() {
            sink.write_batch(Vec::new(), Some("batch:0".to_string()))
                .await?;
        } else {
            let mut cursor_offset = start_offset;
            let mut batch_number = if start_offset == 0 {
                0usize
            } else {
                start_offset / self.batch_size.max(1)
            };
            while cursor_offset < total {
                let end = (cursor_offset + self.batch_size.max(1)).min(total);
                let batch = &prepared.events[cursor_offset..end];
                batch_number += 1;
                let next_cursor = format!("batch:{batch_number}");
                sink.progress(&format!(
                    "import {} source_id={} batch={} events={}",
                    self.kind.as_str(),
                    self.source_id,
                    batch_number,
                    batch.len()
                ))
                .await;
                let insertion = sink
                    .write_batch(batch_events(batch), Some(next_cursor))
                    .await?;
                inserted += insertion.inserted;
                skipped += insertion.skipped;
                let post_errors = super::common::post_commit_for_events(
                    &self.pool,
                    &self.tailer_config,
                    &prepared.sessions,
                    batch,
                )
                .await;
                if post_errors > 0 {
                    errors += post_errors;
                    let message = "post-commit transcript processing failed";
                    last_error = Some(message.to_string());
                    for _ in 0..post_errors {
                        sink.record_error(message).await;
                    }
                }
                cursor_offset = end;
            }
        }
        let parsed_for_log = ParsedExport {
            files: report.sources_imported,
            ..ParsedExport::default()
        };
        log_driver_report(
            self.kind,
            &self.source_id,
            &parsed_for_log,
            total,
            inserted,
            skipped,
            errors,
            last_error.as_deref(),
        );
        Ok(())
    }

    async fn status(&self) -> Result<DriverStatus, DriverError> {
        Ok(DriverStatus {
            source_id: self.source_id.clone(),
            mode: self.mode(),
            running: self.started.load(Ordering::SeqCst),
            detail: Some(format!(
                "import driver kind={} path_present={} local_exports=true",
                self.kind.as_str(),
                self.path.exists()
            )),
        })
    }

    async fn stop(&self) -> Result<(), DriverError> {
        self.started.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// Load all configured importers from `AppConfig.importers`.
pub fn load_configured_importers(
    pool: DbPool,
    config: &AppConfig,
) -> Result<Vec<std::sync::Arc<dyn ConnectorDriver>>, ImportDriverError> {
    let mut drivers: Vec<std::sync::Arc<dyn ConnectorDriver>> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for entry in &config.importers {
        let source_id = entry.source_id.trim();
        if !seen.insert(source_id.to_string()) {
            return Err(ImportDriverError::Config(format!(
                "duplicate importer source_id '{source_id}'"
            )));
        }
        let driver = ImporterBackfillDriver::from_config_entry(pool.clone(), config, entry)?;
        drivers.push(std::sync::Arc::new(driver));
    }
    Ok(drivers)
}
