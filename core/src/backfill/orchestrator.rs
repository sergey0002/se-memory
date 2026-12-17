//! Backfill orchestration: persistent job queue, per-batch checkpoints,
//! pacing (`batch_pause_ms`), permanent per-chat watermarks, and cron
//! gap-fill planning (task 21, spec §12.2, audit X-S7).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Notify, watch};

use crate::config::BackfillConfig;
use crate::db::DbPool;
use crate::ingest::{Ingestor, NormalizedEvent};
use crate::repo::RepoError;

use super::driver::{
    BackfillBatchSink, BackfillRange, BatchInsertion, ConnectorDriver, DriverError, DriverStatus,
};
use super::store::{self, BackfillJobRecord, BackfillStats};

const STATUS_DONE: &str = "done";
const STATUS_FAILED: &str = "failed";

#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("invalid backfill request: {0}")]
    InvalidRequest(String),
    #[error("backfill job not found: {0}")]
    JobNotFound(String),
    #[error("no connector driver registered for source '{0}'")]
    NoDriver(String),
    #[error(transparent)]
    Driver(#[from] DriverError),
    #[error(transparent)]
    Repo(#[from] RepoError),
}

/// API/orchestrator request body fields (FR-2.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillRequest {
    pub source_id: String,
    pub chat_id: Option<String>,
    pub from_ts: i64,
    pub to_ts: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GapFillReport {
    pub source_ids: Vec<String>,
    pub created_jobs: Vec<String>,
    pub skipped_duplicates: usize,
}

/// Persistent orchestrator. All state that must survive a restart lives in
/// `core_backfill_jobs`/`chats` (SQL); this struct only holds the in-process
/// driver registry and a wake-up notification for the queue worker.
pub struct BackfillOrchestrator {
    pool: DbPool,
    drivers: RwLock<HashMap<String, Arc<dyn ConnectorDriver>>>,
    config: BackfillConfig,
    notify: Notify,
}

impl BackfillOrchestrator {
    pub fn new(pool: DbPool, config: BackfillConfig) -> Self {
        Self {
            pool,
            drivers: RwLock::new(HashMap::new()),
            config,
            notify: Notify::new(),
        }
    }

    pub fn pool(&self) -> &DbPool {
        &self.pool
    }

    pub fn config(&self) -> &BackfillConfig {
        &self.config
    }

    pub fn register_driver(&self, driver: Arc<dyn ConnectorDriver>) {
        self.drivers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(driver.source_id().to_string(), driver);
    }

    pub fn driver(&self, source_id: &str) -> Option<Arc<dyn ConnectorDriver>> {
        self.drivers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(source_id)
            .cloned()
    }

    pub fn drivers(&self) -> Vec<Arc<dyn ConnectorDriver>> {
        self.drivers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub async fn start_drivers(&self) -> Result<Vec<DriverStatus>, BackfillError> {
        let mut statuses = Vec::new();
        for driver in self.drivers() {
            statuses.push(driver.start().await?);
        }
        Ok(statuses)
    }

    pub async fn stop_drivers(&self) {
        for driver in self.drivers() {
            if let Err(error) = driver.stop().await {
                tracing::warn!(
                    plugin = "backfill",
                    source_id = %driver.source_id(),
                    error = %error,
                    "failed to stop connector driver"
                );
            }
        }
    }

    /// Restart recovery: jobs left `running` by a killed process go back to
    /// `queued` with their persisted `job_cursor` intact, so the worker
    /// resumes them from the last committed batch.
    pub async fn recover_on_start(&self) -> Result<usize, BackfillError> {
        Ok(store::recover_running_jobs(&self.pool).await?)
    }

    /// Validate and enqueue a new job (`queued`), then wake the worker.
    pub async fn submit_job(
        &self,
        request: BackfillRequest,
    ) -> Result<BackfillJobRecord, BackfillError> {
        let source_id = request.source_id.trim().to_string();
        if source_id.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "source_id must not be empty".to_string(),
            ));
        }
        let chat_id = match request.chat_id.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(BackfillError::InvalidRequest(
                        "chat_id must not be empty when provided".to_string(),
                    ));
                }
                Some(trimmed.to_string())
            }
            None => None,
        };
        if request.from_ts < 0 || request.to_ts < 0 {
            return Err(BackfillError::InvalidRequest(
                "from_ts and to_ts must be non-negative epoch milliseconds".to_string(),
            ));
        }
        if request.from_ts > request.to_ts {
            return Err(BackfillError::InvalidRequest(
                "from_ts must be less than or equal to to_ts".to_string(),
            ));
        }
        let job = store::insert_job(
            &self.pool,
            &source_id,
            chat_id.as_deref(),
            Some(request.from_ts),
            Some(request.to_ts),
        )
        .await?;
        self.notify.notify_one();
        Ok(job)
    }

    pub async fn notify_worker(&self) {
        self.notify.notify_one();
    }

    async fn enqueue_dedup(
        &self,
        source_id: &str,
        chat_id: Option<&str>,
        from_ts: Option<i64>,
        to_ts: Option<i64>,
    ) -> Result<Option<BackfillJobRecord>, BackfillError> {
        if store::find_duplicate_job(&self.pool, source_id, chat_id, from_ts, to_ts)
            .await?
            .is_some()
        {
            return Ok(None);
        }
        Ok(Some(
            store::insert_job(&self.pool, source_id, chat_id, from_ts, to_ts).await?,
        ))
    }

    /// Execute one concrete job from its current persisted cursor. Used by
    /// the queue worker and by recovery/acceptance tests.
    pub async fn process_job(&self, job_id: &str) -> Result<BackfillJobRecord, BackfillError> {
        let job = store::get_job(&self.pool, job_id)
            .await?
            .ok_or_else(|| BackfillError::JobNotFound(job_id.to_string()))?;
        if job.status == STATUS_DONE {
            return Ok(job);
        }
        let claimed = store::mark_running(&self.pool, job_id)
            .await?
            .ok_or_else(|| BackfillError::JobNotFound(job_id.to_string()))?;
        self.execute_claimed(claimed, None).await
    }

    /// Claim and execute the oldest queued job, if any.
    pub async fn process_next_queued(&self) -> Result<Option<BackfillJobRecord>, BackfillError> {
        self.process_next_queued_with_shutdown(None).await
    }

    /// Claim and execute the oldest queued job, cancelling it between batches
    /// (or at the next await point) when `shutdown` flips to `true`. The job
    /// is then returned to `queued` with its persisted cursor/stats intact.
    pub async fn process_next_queued_with_shutdown(
        &self,
        shutdown: Option<watch::Receiver<bool>>,
    ) -> Result<Option<BackfillJobRecord>, BackfillError> {
        let Some(job) = store::claim_next_queued(&self.pool).await? else {
            return Ok(None);
        };
        let job_id = job.job_id.clone();
        match self.execute_claimed(job, shutdown).await {
            Ok(record) => Ok(Some(record)),
            Err(error) => {
                tracing::warn!(
                    plugin = "backfill",
                    job_id = %job_id,
                    error = %error,
                    "backfill job did not complete"
                );
                let record = store::get_job(&self.pool, &job_id).await?;
                Ok(record)
            }
        }
    }

    /// Drain the queued jobs synchronously (handy in tests and CLI-like
    /// one-shot flows). Returns the number of jobs processed.
    pub async fn process_all_queued(&self) -> Result<usize, BackfillError> {
        let mut processed = 0usize;
        while self.process_next_queued().await?.is_some() {
            processed += 1;
        }
        Ok(processed)
    }

    async fn execute_claimed(
        &self,
        job: BackfillJobRecord,
        shutdown: Option<watch::Receiver<bool>>,
    ) -> Result<BackfillJobRecord, BackfillError> {
        let Some(driver) = self.driver(&job.source_id) else {
            let mut stats = job.parsed_stats();
            stats.errors += 1;
            stats.last_error = Some(format!(
                "no connector driver registered for source '{}'",
                job.source_id
            ));
            store::set_job_status(
                &self.pool,
                &job.job_id,
                STATUS_FAILED,
                job.cursor.as_deref(),
                &stats,
            )
            .await?;
            return Err(BackfillError::NoDriver(job.source_id.clone()));
        };

        if let Err(error) = driver.start().await {
            let mut stats = job.parsed_stats();
            stats.errors += 1;
            stats.last_error = Some(error.to_string());
            store::set_job_status(
                &self.pool,
                &job.job_id,
                STATUS_FAILED,
                job.cursor.as_deref(),
                &stats,
            )
            .await?;
            return Err(BackfillError::Driver(error));
        }

        let range = BackfillRange {
            job_id: job.job_id.clone(),
            source_id: job.source_id.clone(),
            chat_id: job.chat_id.clone(),
            from_ts: job.from_ts.unwrap_or(0),
            to_ts: job.to_ts.unwrap_or(i64::MAX),
            cursor: job.cursor.clone(),
        };
        let sink = JobBatchSink::new(
            self.pool.clone(),
            job.clone(),
            self.config.batch_pause_ms,
            driver.backfill_provenance(),
            driver
                .ingest_source_id()
                .unwrap_or_else(|| job.source_id.clone()),
            shutdown.clone(),
        );
        let result = match shutdown {
            Some(rx) => {
                let mut shutdown_select = rx;
                tokio::select! {
                    result = driver.backfill(range, &sink) => result,
                    _ = wait_for_shutdown(&mut shutdown_select) => Err(DriverError::Shutdown),
                }
            }
            None => driver.backfill(range, &sink).await,
        };
        match result {
            Ok(()) => {
                let stats = sink.snapshot_stats();
                let cursor = sink.snapshot_cursor();
                // Advance the permanent watermark BEFORE exposing status=done,
                // so a reader that sees `done` never observes a stale cursor
                // (watermark updates are idempotent if a crash interrupts the
                // subsequent status update and the job is resumed).
                self.advance_watermarks(&job).await?;
                store::set_job_status(
                    &self.pool,
                    &job.job_id,
                    STATUS_DONE,
                    cursor.as_deref(),
                    &stats,
                )
                .await?
                .ok_or_else(|| BackfillError::JobNotFound(job.job_id.clone()))
            }
            Err(DriverError::Shutdown) => {
                let stats = sink.snapshot_stats();
                let cursor = sink.snapshot_cursor();
                let record = store::set_job_status(
                    &self.pool,
                    &job.job_id,
                    "queued",
                    cursor.as_deref(),
                    &stats,
                )
                .await?
                .ok_or_else(|| BackfillError::JobNotFound(job.job_id.clone()))?;
                tracing::info!(
                    plugin = "backfill",
                    job_id = %job.job_id,
                    cursor = ?cursor,
                    "backfill job requeued on shutdown"
                );
                Ok(record)
            }
            Err(DriverError::Interrupted(message)) => {
                // A killed process never runs cleanup. Simulate that by
                // leaving the job `running` with the last persisted cursor;
                // recover_on_start() re-queues it for resume.
                let stats = sink.snapshot_stats();
                let cursor = sink.snapshot_cursor();
                store::update_job_progress(&self.pool, &job.job_id, cursor.as_deref(), &stats)
                    .await?;
                tracing::warn!(
                    plugin = "backfill",
                    job_id = %job.job_id,
                    message = %message,
                    "backfill job interrupted; cursor kept for resume"
                );
                Err(BackfillError::Driver(DriverError::Interrupted(message)))
            }
            Err(error) => {
                let mut stats = sink.snapshot_stats();
                stats.errors += 1;
                stats.last_error = Some(error.to_string());
                let cursor = sink.snapshot_cursor();
                store::set_job_status(
                    &self.pool,
                    &job.job_id,
                    STATUS_FAILED,
                    cursor.as_deref(),
                    &stats,
                )
                .await?;
                Err(BackfillError::Driver(error))
            }
        }
    }

    /// Move `chats.backfill_cursor` only after a completed job. The store
    /// enforces the contiguous-range rule; partial/failed jobs never reach
    /// this function.
    async fn advance_watermarks(&self, job: &BackfillJobRecord) -> Result<(), BackfillError> {
        let (Some(from_ts), Some(to_ts)) = (job.from_ts, job.to_ts) else {
            return Ok(());
        };
        if let Some(chat_id) = job.chat_id.as_deref() {
            store::advance_chat_watermark(&self.pool, chat_id, from_ts, to_ts).await?;
        } else {
            // A source-wide completed range covers every chat of that source
            // for the requested interval; advance only contiguous chats.
            for (chat_id, _, _) in store::list_activity_chats(&self.pool, &job.source_id).await? {
                store::advance_chat_watermark(&self.pool, &chat_id, from_ts, to_ts).await?;
            }
        }
        Ok(())
    }

    /// One queue-worker iteration loop; exits cleanly when `shutdown_rx` is
    /// signaled. `submit_job`/cron wake it through `Notify`.
    pub async fn run_worker(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            match self
                .process_next_queued_with_shutdown(Some(shutdown_rx.clone()))
                .await
            {
                Ok(Some(_)) => continue,
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        plugin = "backfill",
                        error = %error,
                        "backfill worker queue error"
                    );
                }
            }
            tokio::select! {
                _ = self.notify.notified() => {}
                _ = wait_for_shutdown(&mut shutdown_rx) => break,
            }
        }
    }

    /// Cron gap-filling pass (v1 algorithm, audit):
    /// 1. Queue yesterday's importer job for every source with local exports.
    /// 2. Compare each chat's `last_activity_ts` with its permanent
    ///    `backfill_cursor`; lagging chats get a follow-up job up to
    ///    `last_activity_ts` (from watermark+1, or from 0 if no watermark).
    ///
    /// Jobs go through the same persistent queue; exact duplicate ranges that
    /// are active or done are skipped so a restart or repeated tick doesn't
    /// duplicate work.
    pub async fn run_gap_fill_once(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<GapFillReport, BackfillError> {
        let today_start = now
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .expect("midnight is valid")
            .and_utc()
            .timestamp_millis();
        let yesterday_start = today_start - 86_400_000;
        let yesterday_end = today_start - 1;

        let mut drivers = self.drivers();
        drivers.sort_by_key(|driver| driver.source_id().to_string());

        let mut report = GapFillReport::default();
        for driver in drivers {
            let source_id = driver.source_id().to_string();
            report.source_ids.push(source_id.clone());

            // Yesterday's importer job is only for sources with local exports.
            if driver.local_exports_dir().is_some() {
                if let Some(job) = self
                    .enqueue_dedup(&source_id, None, Some(yesterday_start), Some(yesterday_end))
                    .await?
                {
                    report.created_jobs.push(job.job_id);
                } else {
                    report.skipped_duplicates += 1;
                }
            }

            // Per-chat gap follow-up applies to every registered driver
            // (importer, admin_api, command): the chat cursor lags its last
            // activity, so queue a catch-up range into the same queue.
            for (chat_id, cursor, last_activity) in
                store::list_activity_chats(&self.pool, &source_id).await?
            {
                let Some(last_ts) = last_activity else {
                    continue;
                };
                let cursor_ts = cursor
                    .as_deref()
                    .and_then(|raw| raw.trim().parse::<i64>().ok());
                let lags = match cursor_ts {
                    Some(current) => current < last_ts,
                    None => true,
                };
                if !lags {
                    continue;
                }
                let from_ts = cursor_ts
                    .map(|current| current.saturating_add(1))
                    .unwrap_or(0);
                if from_ts > last_ts {
                    continue;
                }
                if let Some(job) = self
                    .enqueue_dedup(&source_id, Some(&chat_id), Some(from_ts), Some(last_ts))
                    .await?
                {
                    report.created_jobs.push(job.job_id);
                } else {
                    report.skipped_duplicates += 1;
                }
            }
        }
        if !report.created_jobs.is_empty() {
            self.notify.notify_one();
        }
        Ok(report)
    }
}

fn sanitize_job_error(message: &str) -> String {
    let collapsed = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > 400 {
        let mut truncated: String = collapsed.chars().take(400).collect();
        truncated.push_str("...(truncated)");
        truncated
    } else {
        collapsed
    }
}

/// Wait until the watch channel flips to `true`. Cancel-safe for `select!`.
pub(crate) async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

struct SinkState {
    stats: BackfillStats,
    cursor: Option<String>,
}

/// Batch sink for one job: ingests with `provenance = "backfill"`, applies
/// `batch_pause_ms` between batches, and persists the job cursor/stats after
/// every batch so a crash loses at most the in-flight batch (which is safe
/// because `ingest` is idempotent by `event_id`).
struct JobBatchSink {
    pool: DbPool,
    job_id: String,
    source_id: String,
    pause_ms: u64,
    provenance: &'static str,
    ingest_source_id: String,
    batch_index: AtomicU64,
    shutdown: Option<watch::Receiver<bool>>,
    state: Mutex<SinkState>,
}

impl JobBatchSink {
    fn new(
        pool: DbPool,
        job: BackfillJobRecord,
        pause_ms: u64,
        provenance: &'static str,
        ingest_source_id: String,
        shutdown: Option<watch::Receiver<bool>>,
    ) -> Self {
        let stats = job.parsed_stats();
        let cursor = job.cursor.clone();
        Self {
            pool,
            job_id: job.job_id,
            source_id: job.source_id,
            pause_ms,
            provenance,
            ingest_source_id,
            batch_index: AtomicU64::new(0),
            shutdown,
            state: Mutex::new(SinkState { stats, cursor }),
        }
    }

    fn is_shutdown(&self) -> bool {
        self.shutdown.as_ref().is_some_and(|rx| *rx.borrow())
    }

    async fn wait_pause_or_shutdown(&self) -> Result<(), DriverError> {
        if self.pause_ms == 0 {
            return Ok(());
        }
        let sleep = Duration::from_millis(self.pause_ms);
        if let Some(mut rx) = self.shutdown.clone() {
            if *rx.borrow() {
                return Err(DriverError::Shutdown);
            }
            tokio::select! {
                _ = tokio::time::sleep(sleep) => Ok(()),
                _ = wait_for_shutdown(&mut rx) => Err(DriverError::Shutdown),
            }
        } else {
            tokio::time::sleep(sleep).await;
            Ok(())
        }
    }

    fn snapshot_stats(&self) -> BackfillStats {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .stats
            .clone()
    }

    fn snapshot_cursor(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .cursor
            .clone()
    }

    async fn persist_progress(
        &self,
        stats: &BackfillStats,
        cursor: Option<&str>,
    ) -> Result<(), DriverError> {
        store::update_job_progress(&self.pool, &self.job_id, cursor, stats)
            .await
            .map_err(|error| DriverError::Ingest(format!("failed to persist job cursor: {error}")))
    }
}

#[async_trait]
impl BackfillBatchSink for JobBatchSink {
    async fn write_batch(
        &self,
        events: Vec<NormalizedEvent>,
        next_cursor: Option<String>,
    ) -> Result<BatchInsertion, DriverError> {
        let batch_no = self.batch_index.fetch_add(1, Ordering::SeqCst);
        if self.is_shutdown() {
            return Err(DriverError::Shutdown);
        }
        if batch_no > 0 {
            self.wait_pause_or_shutdown().await?;
        }
        if self.is_shutdown() {
            return Err(DriverError::Shutdown);
        }
        if events.is_empty() {
            let (stats, cursor) = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if next_cursor.is_some() {
                    state.cursor = next_cursor;
                }
                (state.stats.clone(), state.cursor.clone())
            };
            self.persist_progress(&stats, cursor.as_deref()).await?;
            if self.is_shutdown() {
                return Err(DriverError::Shutdown);
            }
            return Ok(BatchInsertion::default());
        }
        let received = events.len();
        let report = Ingestor::new(&self.pool)
            .ingest(&self.ingest_source_id, self.provenance, &events)
            .await
            .map_err(|error| DriverError::Ingest(error.to_string()))?;
        let skipped = received.saturating_sub(report.inserted_events);
        let (stats, cursor) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.stats.downloaded += received as u64;
            state.stats.skipped += skipped as u64;
            if next_cursor.is_some() {
                state.cursor = next_cursor;
            }
            (state.stats.clone(), state.cursor.clone())
        };
        self.persist_progress(&stats, cursor.as_deref()).await?;
        if self.is_shutdown() {
            return Err(DriverError::Shutdown);
        }
        Ok(BatchInsertion {
            inserted: report.inserted_events,
            skipped,
        })
    }

    async fn record_import_summary(&self, sources: u64, chats: u64) {
        let (stats, cursor) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.stats.sources = sources;
            state.stats.chats = chats;
            (state.stats.clone(), state.cursor.clone())
        };
        if let Err(error) = self.persist_progress(&stats, cursor.as_deref()).await {
            tracing::warn!(
                plugin = "backfill",
                job_id = %self.job_id,
                error = %error,
                "failed to persist importer summary stats"
            );
        }
    }

    async fn record_error(&self, message: &str) {
        let sanitized = sanitize_job_error(message);
        let (stats, cursor) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.stats.errors += 1;
            state.stats.last_error = Some(sanitized.clone());
            (state.stats.clone(), state.cursor.clone())
        };
        tracing::warn!(
            plugin = "backfill",
            job_id = %self.job_id,
            source_id = %self.source_id,
            error = %sanitized,
            "importer record error"
        );
        if let Err(error) = self.persist_progress(&stats, cursor.as_deref()).await {
            tracing::warn!(
                plugin = "backfill",
                job_id = %self.job_id,
                error = %error,
                "failed to persist importer error stats"
            );
        }
    }

    async fn progress(&self, message: &str) {
        tracing::info!(
            plugin = "backfill",
            job_id = %self.job_id,
            source_id = %self.source_id,
            message = %message,
            "backfill driver progress"
        );
    }

    async fn backoff(&self, message: &str) {
        tracing::info!(
            plugin = "backfill",
            job_id = %self.job_id,
            source_id = %self.source_id,
            backoff = %message,
            "backfill driver backoff"
        );
    }
}
