//! Persistent storage for backfill jobs, checkpoints and per-chat watermarks
//! (task 21, spec §12.2, audit X-S7).
//!
//! Two distinct cursors live here and must not be conflated:
//! - `core_backfill_jobs.job_cursor` — a resume position for one concrete job;
//!   it lives and dies with that job and is opaque to the core.
//! - `chats.backfill_cursor` — the permanent connector watermark ("what has
//!   been exported for this chat forever"). It survives job cleanup and moves
//!   only when a job finishes a contiguous, complete range.

use crate::db::{DbPool, Dialect};
use crate::repo::RepoError;

macro_rules! fetch_optional_row {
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

macro_rules! fetch_all_rows {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
        }
    }};
}

macro_rules! execute_rows {
    ($pool:expr, $sql:expr, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
            DbPool::Postgres(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
            DbPool::MySql(pool) => sqlx::query($sql)
                $(.bind($bind))*
                .execute(pool)
                .await
                .map(|result| result.rows_affected())?,
        }
    }};
}

/// Counters stored in `core_backfill_jobs.stats` as JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BackfillStats {
    /// Events received from the driver and passed to `ingest` (provenance=backfill).
    #[serde(default)]
    pub downloaded: u64,
    /// Events already present in the store (idempotent skips).
    #[serde(default)]
    pub skipped: u64,
    /// Number of failed batches / job-level failures.
    #[serde(default)]
    pub errors: u64,
    /// Last error message, if any (informational; no secrets).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Importer driver: parsed input files/exports (omitted when zero).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub sources: u64,
    /// Importer driver: chats/sessions touched (omitted when zero).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub chats: u64,
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

impl BackfillStats {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BackfillStats serialization cannot fail")
    }

    pub fn from_json(raw: Option<&str>) -> Self {
        raw.and_then(|text| serde_json::from_str(text).ok())
            .unwrap_or_default()
    }
}

/// One row of `core_backfill_jobs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillJobRecord {
    pub job_id: String,
    pub source_id: String,
    pub chat_id: Option<String>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    /// `job_cursor`: per-job resume checkpoint (opaque driver cursor).
    pub cursor: Option<String>,
    pub status: String,
    pub stats: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl BackfillJobRecord {
    pub fn parsed_stats(&self) -> BackfillStats {
        BackfillStats::from_json(self.stats.as_deref())
    }
}

type JobRow = (
    String,
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<String>,
    String,
    Option<String>,
    String,
    String,
);

const JOB_COLUMNS: &str =
    "job_id, source_id, chat_id, from_ts, to_ts, job_cursor, status, stats, created_at, updated_at";

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn job_from_tuple(row: JobRow) -> BackfillJobRecord {
    BackfillJobRecord {
        job_id: row.0,
        source_id: row.1,
        chat_id: row.2,
        from_ts: row.3,
        to_ts: row.4,
        cursor: row.5,
        status: row.6,
        stats: row.7,
        created_at: row.8,
        updated_at: row.9,
    }
}

/// Insert a new queued job.
pub async fn insert_job(
    pool: &DbPool,
    source_id: &str,
    chat_id: Option<&str>,
    from_ts: Option<i64>,
    to_ts: Option<i64>,
) -> Result<BackfillJobRecord, RepoError> {
    let d: Dialect = pool.dialect();
    let job_id = crate::new_ulid();
    let now = now_iso();
    let stats = BackfillStats::default().to_json();
    let sql = format!(
        "INSERT INTO core_backfill_jobs (job_id, source_id, chat_id, from_ts, to_ts, job_cursor, status, stats, created_at, updated_at) VALUES ({})",
        (1..=10)
            .map(|index| d.placeholder(index))
            .collect::<Vec<_>>()
            .join(", ")
    );
    execute_rows!(
        pool,
        &sql,
        [
            &job_id,
            source_id,
            chat_id,
            from_ts,
            to_ts,
            Option::<String>::None,
            "queued",
            Some(stats.clone()),
            &now,
            &now
        ]
    );
    Ok(BackfillJobRecord {
        job_id,
        source_id: source_id.to_owned(),
        chat_id: chat_id.map(str::to_owned),
        from_ts,
        to_ts,
        cursor: None,
        status: "queued".to_string(),
        stats: Some(stats),
        created_at: now.clone(),
        updated_at: now,
    })
}

pub async fn get_job(pool: &DbPool, job_id: &str) -> Result<Option<BackfillJobRecord>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {JOB_COLUMNS} FROM core_backfill_jobs WHERE job_id = {}",
        d.placeholder(1)
    );
    let row: Option<JobRow> = fetch_optional_row!(pool, &sql, JobRow, [job_id]);
    Ok(row.map(job_from_tuple))
}

/// List jobs with optional filters, ordered by creation time.
pub async fn list_jobs(
    pool: &DbPool,
    source_id: Option<&str>,
    chat_id: Option<&str>,
    status: Option<&str>,
) -> Result<Vec<BackfillJobRecord>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {JOB_COLUMNS} FROM core_backfill_jobs \
         WHERE ({} IS NULL OR source_id = {}) \
           AND ({} IS NULL OR chat_id = {}) \
           AND ({} IS NULL OR status = {}) \
         ORDER BY created_at, job_id",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3),
        d.placeholder(4),
        d.placeholder(5),
        d.placeholder(6)
    );
    let rows: Vec<JobRow> = fetch_all_rows!(
        pool,
        &sql,
        JobRow,
        [source_id, source_id, chat_id, chat_id, status, status]
    );
    Ok(rows.into_iter().map(job_from_tuple).collect())
}

/// Persist driver progress after a batch: job cursor + stats counters.
pub async fn update_job_progress(
    pool: &DbPool,
    job_id: &str,
    cursor: Option<&str>,
    stats: &BackfillStats,
) -> Result<(), RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "UPDATE core_backfill_jobs SET job_cursor = {}, stats = {}, updated_at = {} WHERE job_id = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3),
        d.placeholder(4)
    );
    let stats_json = stats.to_json();
    let now = now_iso();
    execute_rows!(
        pool,
        &sql,
        [cursor, Some(stats_json.as_str()), &now, job_id]
    );
    Ok(())
}

/// Persist a terminal status (done/failed) together with cursor and stats.
pub async fn set_job_status(
    pool: &DbPool,
    job_id: &str,
    status: &str,
    cursor: Option<&str>,
    stats: &BackfillStats,
) -> Result<Option<BackfillJobRecord>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "UPDATE core_backfill_jobs SET status = {}, job_cursor = {}, stats = {}, updated_at = {} WHERE job_id = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3),
        d.placeholder(4),
        d.placeholder(5)
    );
    let stats_json = stats.to_json();
    let now = now_iso();
    execute_rows!(
        pool,
        &sql,
        [status, cursor, Some(stats_json.as_str()), &now, job_id]
    );
    get_job(pool, job_id).await
}

/// Mark a queued/running job as running (used by direct execution and tests).
pub async fn mark_running(
    pool: &DbPool,
    job_id: &str,
) -> Result<Option<BackfillJobRecord>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "UPDATE core_backfill_jobs SET status = {}, updated_at = {} WHERE job_id = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3)
    );
    let now = now_iso();
    execute_rows!(pool, &sql, ["running", &now, job_id]);
    get_job(pool, job_id).await
}

/// Restart recovery: a process killed mid-job leaves status `running` with a
/// persisted `job_cursor`. On the next boot we put those jobs back into the
/// queue so they resume from that cursor. Paused jobs stay paused.
pub async fn recover_running_jobs(pool: &DbPool) -> Result<usize, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "UPDATE core_backfill_jobs SET status = {}, updated_at = {} WHERE status = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3)
    );
    let now = now_iso();
    Ok(execute_rows!(pool, &sql, ["queued", &now, "running"]) as usize)
}

/// Atomically claim the oldest queued job: transition queued -> running.
pub async fn claim_next_queued(pool: &DbPool) -> Result<Option<BackfillJobRecord>, RepoError> {
    let d = pool.dialect();
    for _ in 0..16 {
        let select_sql = format!(
            "SELECT {JOB_COLUMNS} FROM core_backfill_jobs WHERE status = {} ORDER BY created_at, job_id LIMIT 1",
            d.placeholder(1)
        );
        let row: Option<JobRow> = fetch_optional_row!(pool, &select_sql, JobRow, ["queued"]);
        let Some(row) = row else {
            return Ok(None);
        };
        let job = job_from_tuple(row);
        let update_sql = format!(
            "UPDATE core_backfill_jobs SET status = {}, updated_at = {} WHERE job_id = {} AND status = {}",
            d.placeholder(1),
            d.placeholder(2),
            d.placeholder(3),
            d.placeholder(4)
        );
        let now = now_iso();
        let affected = execute_rows!(pool, &update_sql, ["running", &now, &job.job_id, "queued"]);
        if affected == 1 {
            let mut updated = job;
            updated.status = "running".to_string();
            updated.updated_at = now;
            return Ok(Some(updated));
        }
    }
    Ok(None)
}

/// Dedup helper for cron gap-filling: find an existing job with the same
/// source/chat/exact range that is active or already completed.
pub async fn find_duplicate_job(
    pool: &DbPool,
    source_id: &str,
    chat_id: Option<&str>,
    from_ts: Option<i64>,
    to_ts: Option<i64>,
) -> Result<Option<BackfillJobRecord>, RepoError> {
    let jobs = list_jobs(pool, Some(source_id), None, None).await?;
    Ok(jobs.into_iter().find(|job| {
        job.chat_id.as_deref() == chat_id
            && job.from_ts == from_ts
            && job.to_ts == to_ts
            && matches!(
                job.status.as_str(),
                "queued" | "running" | "paused" | "done"
            )
    }))
}

/// Chats of a source that have observed activity (candidate for gap detection).
pub async fn list_activity_chats(
    pool: &DbPool,
    source_id: &str,
) -> Result<Vec<(String, Option<String>, Option<i64>)>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT chat_id, backfill_cursor, last_activity_ts FROM chats \
         WHERE source_id = {} AND last_activity_ts IS NOT NULL ORDER BY chat_id",
        d.placeholder(1)
    );
    let rows: Vec<(String, Option<String>, Option<i64>)> = fetch_all_rows!(
        pool,
        &sql,
        (String, Option<String>, Option<i64>),
        [source_id]
    );
    Ok(rows)
}

/// Advance `chats.backfill_cursor` only for a contiguous completed range.
///
/// Rules (audit X-S7):
/// - never move backwards (`to_ts` must be greater than the current watermark);
/// - if a numeric watermark exists, the completed job must start at or before
///   `watermark + 1` (no gap between what was exported and this job);
/// - if no numeric watermark exists (`NULL`/empty), the first completed range
///   advances the watermark only when it starts at the beginning (`from_ts == 0`);
///   a completed later range leaves the cursor unset so the earlier gap stays
///   visible to cron gap-filling instead of being hidden forever;
/// - an opaque/non-numeric existing cursor is never overwritten silently —
///   it belongs to the connector and is left untouched with a warning.
///
/// Returns `true` when the watermark was updated.
pub async fn advance_chat_watermark(
    pool: &DbPool,
    chat_id: &str,
    from_ts: i64,
    to_ts: i64,
) -> Result<bool, RepoError> {
    if from_ts < 0 || to_ts < from_ts {
        return Ok(false);
    }
    let d: Dialect = pool.dialect();
    let select_sql = format!(
        "SELECT backfill_cursor FROM chats WHERE chat_id = {}",
        d.placeholder(1)
    );
    let row: Option<(Option<String>,)> =
        fetch_optional_row!(pool, &select_sql, (Option<String>,), [chat_id]);
    let Some((current,)) = row else {
        return Ok(false);
    };
    let current_text = current
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty());
    let should_advance = match current_text.and_then(|raw| raw.parse::<i64>().ok()) {
        Some(current_ts) => from_ts <= current_ts.saturating_add(1) && to_ts > current_ts,
        None => {
            if current_text.is_some() {
                tracing::warn!(
                    plugin = "backfill",
                    chat_id = %chat_id,
                    "existing chats.backfill_cursor is opaque; leaving it untouched"
                );
                false
            } else {
                // No known watermark yet: only a range starting at the
                // beginning establishes a valid contiguous watermark.
                from_ts == 0
            }
        }
    };
    if !should_advance {
        return Ok(false);
    }
    let watermark = to_ts.to_string();
    let now = now_iso();
    let update_sql = format!(
        "UPDATE chats SET backfill_cursor = {}, updated_at = {} WHERE chat_id = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3)
    );
    execute_rows!(pool, &update_sql, [Some(watermark.as_str()), &now, chat_id]);
    Ok(true)
}

/// Explicitly set a chat watermark (used by fixture setup and recovery tests
/// that need a deterministic pre-existing cursor). Normal code uses
/// [`advance_chat_watermark`].
pub async fn set_chat_watermark(
    pool: &DbPool,
    chat_id: &str,
    cursor: Option<&str>,
) -> Result<(), RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "UPDATE chats SET backfill_cursor = {}, updated_at = {} WHERE chat_id = {}",
        d.placeholder(1),
        d.placeholder(2),
        d.placeholder(3)
    );
    let now = now_iso();
    execute_rows!(pool, &sql, [cursor, &now, chat_id]);
    Ok(())
}
