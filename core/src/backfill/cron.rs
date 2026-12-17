//! Minimal persistent-friendly cron scheduler for `backfill.cron` (§17).
//!
//! Deviation from the literal plan (`tokio-cron-scheduler`): that crate is not
//! present in the offline dependency cache, so v1 uses a small in-tree
//! 5-field cron parser (minute hour day-of-month month day-of-week) plus an
//! optional 6-field extension with seconds first — used by tests and for
//! short intervals. Scheduling itself is a plain async loop with graceful
//! shutdown; durability comes from the persisted jobs in `core_backfill_jobs`,
//! exact-range dedup and restart recovery of `running` jobs, so restarting the
//! process neither loses nor duplicates queued work.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Datelike, Timelike, Utc};
use tokio::sync::watch;

use super::orchestrator::{BackfillOrchestrator, wait_for_shutdown};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CronError {
    #[error("cron expression must have 5 fields (or 6 with seconds): {0}")]
    FieldCount(String),
    #[error("invalid cron field '{field}': {reason}")]
    InvalidField { field: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FieldSet {
    values: Vec<u32>,
    wildcard: bool,
}

impl FieldSet {
    fn parse(spec: &str, min: u32, max: u32, wrap_sunday: bool) -> Result<Self, CronError> {
        let spec = spec.trim();
        if spec.is_empty() {
            return Err(CronError::InvalidField {
                field: spec.to_string(),
                reason: "empty field".to_string(),
            });
        }
        let wildcard = spec == "*";
        let mut values = Vec::new();
        for part in spec.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return Err(CronError::InvalidField {
                    field: spec.to_string(),
                    reason: "empty list item".to_string(),
                });
            }
            let (base, step_raw) = match part.split_once('/') {
                Some((base, step)) => (base, Some(step)),
                None => (part, None),
            };
            let step = match step_raw {
                Some(step) => step
                    .parse::<u32>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| CronError::InvalidField {
                        field: spec.to_string(),
                        reason: format!("invalid step '{step}'"),
                    })?,
                None => 1,
            };
            let parse_value = |raw: &str| -> Result<u32, CronError> {
                raw.parse::<u32>().map_err(|_| CronError::InvalidField {
                    field: spec.to_string(),
                    reason: format!("invalid value '{raw}'"),
                })
            };
            let (start, end) = if base == "*" {
                (min, max)
            } else if let Some((left, right)) = base.split_once('-') {
                let start = parse_value(left)?;
                let end = parse_value(right)?;
                (start, end)
            } else {
                let value = parse_value(base)?;
                if step_raw.is_some() {
                    (value, max)
                } else {
                    (value, value)
                }
            };
            if start < min || end > max || start > end {
                return Err(CronError::InvalidField {
                    field: spec.to_string(),
                    reason: format!("range {start}-{end} outside {min}-{max}"),
                });
            }
            let mut value = start;
            while value <= end {
                let normalized = if wrap_sunday && value == 7 { 0 } else { value };
                if !values.contains(&normalized) {
                    values.push(normalized);
                }
                value += step;
            }
        }
        values.sort_unstable();
        Ok(Self { values, wildcard })
    }

    fn contains(&self, value: u32) -> bool {
        self.values.binary_search(&value).is_ok()
    }
}

/// Parsed cron schedule. Supports `*`, lists (`a,b`), ranges (`a-b`) and
/// steps (`*/n`, `a-b/n`, `a/n`). Day-of-month and day-of-week follow the
/// usual cron OR rule when both are restricted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    seconds: FieldSet,
    minutes: FieldSet,
    hours: FieldSet,
    days: FieldSet,
    months: FieldSet,
    weekdays: FieldSet,
    has_seconds: bool,
}

impl CronSchedule {
    pub fn parse(expression: &str) -> Result<Self, CronError> {
        let fields: Vec<&str> = expression.split_whitespace().collect();
        let (seconds, minutes, hours, days, months, weekdays, has_seconds) = match fields.len() {
            5 => (
                FieldSet::parse("0", 0, 59, false)?,
                FieldSet::parse(fields[0], 0, 59, false)?,
                FieldSet::parse(fields[1], 0, 23, false)?,
                FieldSet::parse(fields[2], 1, 31, false)?,
                FieldSet::parse(fields[3], 1, 12, false)?,
                FieldSet::parse(fields[4], 0, 7, true)?,
                false,
            ),
            6 => (
                FieldSet::parse(fields[0], 0, 59, false)?,
                FieldSet::parse(fields[1], 0, 59, false)?,
                FieldSet::parse(fields[2], 0, 23, false)?,
                FieldSet::parse(fields[3], 1, 31, false)?,
                FieldSet::parse(fields[4], 1, 12, false)?,
                FieldSet::parse(fields[5], 0, 7, true)?,
                true,
            ),
            _ => return Err(CronError::FieldCount(expression.to_string())),
        };
        Ok(Self {
            seconds,
            minutes,
            hours,
            days,
            months,
            weekdays,
            has_seconds,
        })
    }

    fn matches(&self, time: &DateTime<Utc>) -> bool {
        if !self.seconds.contains(time.second())
            || !self.minutes.contains(time.minute())
            || !self.hours.contains(time.hour())
            || !self.months.contains(time.month())
        {
            return false;
        }
        let day_of_month = self.days.contains(time.day());
        let day_of_week = self
            .weekdays
            .contains(time.weekday().num_days_from_sunday());
        match (self.days.wildcard, self.weekdays.wildcard) {
            (true, true) => true,
            (true, false) => day_of_week,
            (false, true) => day_of_month,
            (false, false) => day_of_month || day_of_week,
        }
    }

    /// First scheduled instant strictly after `after`.
    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let (start, step, max_steps) = if self.has_seconds {
            (after.timestamp().checked_add(1)?, 1i64, 8 * 24 * 3600i64)
        } else {
            let current_minute = after.timestamp().div_euclid(60);
            (
                current_minute.checked_add(1)?.checked_mul(60)?,
                60i64,
                370 * 24 * 60,
            )
        };
        let mut ts = start;
        for _ in 0..max_steps {
            let candidate = DateTime::from_timestamp(ts, 0)?;
            if self.matches(&candidate) {
                return Some(candidate);
            }
            ts = ts.checked_add(step)?;
        }
        None
    }
}

/// Run the cron loop until shutdown. Each tick invokes
/// [`BackfillOrchestrator::run_gap_fill_once`]; the orchestration enqueues
/// persistent jobs and wakes the shared queue worker.
pub async fn run_cron_loop(
    orchestrator: Arc<BackfillOrchestrator>,
    schedule: CronSchedule,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let now = Utc::now();
        let Some(next) = schedule.next_after(now) else {
            tracing::error!(
                plugin = "backfill",
                "cron schedule has no next fire time; scheduler stopped"
            );
            break;
        };
        let delay = (next - now).to_std().unwrap_or(Duration::ZERO);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {
                match orchestrator.run_gap_fill_once(Utc::now()).await {
                    Ok(report) => {
                        tracing::info!(
                            plugin = "backfill",
                            sources = report.source_ids.len(),
                            created_jobs = report.created_jobs.len(),
                            skipped_duplicates = report.skipped_duplicates,
                            "backfill cron gap-fill pass complete"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(
                            plugin = "backfill",
                            error = %error,
                            "backfill cron gap-fill pass failed"
                        );
                    }
                }
            }
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
        }
    }
}
