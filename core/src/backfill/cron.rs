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
        // Standard cron wildcard semantics: `*` and `*/step` (any comma item
        // starting with `*`) are treated as wildcard for the DOM/DOW OR rule.
        let wildcard = spec.split(',').all(|part| part.trim().starts_with('*'));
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
/// Vixie cron rule: if either field starts with `*` (including `*/n`), both
/// fields must match (AND, wildcard-style); only when both are explicit
/// lists/ranges they are combined with OR. The next-fire search horizon is
/// ~8 years (2930 days), enough for leap-day schedules including skipped
/// leap years.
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

    fn date_matches(&self, date: &chrono::NaiveDate) -> bool {
        if !self.months.contains(date.month()) {
            return false;
        }
        let day_of_month = self.days.contains(date.day());
        let day_of_week = self
            .weekdays
            .contains(date.weekday().num_days_from_sunday());
        if self.days.wildcard || self.weekdays.wildcard {
            day_of_month && day_of_week
        } else {
            day_of_month || day_of_week
        }
    }

    /// First scheduled instant strictly after `after`.
    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        const HORIZON_DAYS: u64 = 366 * 8 + 2;
        let after_date = after.date_naive();
        let after_hms = (
            after.time().hour(),
            after.time().minute(),
            after.time().second(),
        );
        for day_offset in 0..HORIZON_DAYS {
            let date = after_date.checked_add_days(chrono::Days::new(day_offset))?;
            if !self.date_matches(&date) {
                continue;
            }
            for hour in &self.hours.values {
                for minute in &self.minutes.values {
                    for second in &self.seconds.values {
                        if day_offset == 0 && (*hour, *minute, *second) <= after_hms {
                            continue;
                        }
                        let time = date.and_hms_opt(*hour, *minute, *second)?;
                        return Some(DateTime::from_naive_utc_and_offset(time, Utc));
                    }
                }
            }
        }
        None
    }

    /// True when the schedule uses an explicit seconds field (6 fields).
    pub fn has_seconds(&self) -> bool {
        self.has_seconds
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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Weekday};

    fn utc(year: i32, month: u32, day: u32, hour: u32, min: u32, sec: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, hour, min, sec)
            .single()
            .expect("valid UTC instant")
    }

    #[test]
    fn parses_lists_ranges_and_steps() {
        let schedule = CronSchedule::parse("0,15,30-32 1-3 5,10 * *").unwrap();
        assert_eq!(schedule.minutes.values, vec![0, 15, 30, 31, 32]);
        assert_eq!(schedule.hours.values, vec![1, 2, 3]);
        assert_eq!(schedule.days.values, vec![5, 10]);
        let steps = CronSchedule::parse("*/15 5/10 * * *").unwrap();
        assert_eq!(steps.minutes.values, vec![0, 15, 30, 45]);
        assert_eq!(steps.hours.values, vec![5, 15]);
    }

    #[test]
    fn daily_and_six_field_seconds_next_fire() {
        let daily = CronSchedule::parse("0 4 * * *").unwrap();
        assert!(!daily.has_seconds());
        assert_eq!(
            daily.next_after(utc(2026, 12, 17, 3, 59, 0)),
            Some(utc(2026, 12, 17, 4, 0, 0))
        );
        assert_eq!(
            daily.next_after(utc(2026, 12, 17, 4, 0, 0)),
            Some(utc(2026, 12, 18, 4, 0, 0))
        );
        let every_second = CronSchedule::parse("* * * * * *").unwrap();
        assert!(every_second.has_seconds());
        assert_eq!(
            every_second.next_after(utc(2026, 12, 17, 12, 0, 0)),
            Some(utc(2026, 12, 17, 12, 0, 1))
        );
    }

    #[test]
    fn sunday_zero_and_seven_are_equivalent_and_or_rule_uses_wildcard() {
        let sunday_zero = CronSchedule::parse("0 0 * * 0").unwrap();
        let sunday_seven = CronSchedule::parse("0 0 * * 7").unwrap();
        let next_zero = sunday_zero.next_after(utc(2026, 12, 17, 12, 0, 0)).unwrap();
        let next_seven = sunday_seven
            .next_after(utc(2026, 12, 17, 12, 0, 0))
            .unwrap();
        assert_eq!(next_zero, next_seven);
        assert_eq!(next_zero.weekday(), Weekday::Sun);

        // `*/2` has wildcard-style AND semantics with DOW `*`: odd days only.
        let step_dom = CronSchedule::parse("0 0 */2 * *").unwrap();
        assert!(step_dom.days.wildcard);
        assert_eq!(
            step_dom.days.values,
            (1..=31u32).filter(|day| day % 2 == 1).collect::<Vec<u32>>()
        );
        let next = step_dom.next_after(utc(2026, 1, 1, 12, 0, 0)).unwrap();
        assert_eq!(next, utc(2026, 1, 3, 0, 0, 0));

        // Both DOM and DOW explicit -> OR (day 1 or Monday).
        let or_rule = CronSchedule::parse("0 0 1 * 1").unwrap();
        let next = or_rule.next_after(utc(2026, 12, 17, 12, 0, 0)).unwrap();
        assert!(next.day() == 1 || next.weekday() == Weekday::Mon);
    }

    #[test]
    fn february_29_is_found_across_leap_years() {
        let leap = CronSchedule::parse("0 0 29 2 *").unwrap();
        assert_eq!(
            leap.next_after(utc(2025, 3, 1, 0, 0, 0)),
            Some(utc(2028, 2, 29, 0, 0, 0))
        );
        assert_eq!(
            leap.next_after(utc(2028, 3, 1, 0, 0, 0)),
            Some(utc(2032, 2, 29, 0, 0, 0))
        );
        let impossible = CronSchedule::parse("0 0 31 2 *").unwrap();
        assert_eq!(impossible.next_after(utc(2025, 1, 1, 0, 0, 0)), None);
    }

    #[test]
    fn rejects_invalid_cron_expressions() {
        for bad in [
            "",
            "0 4 * *",
            "* * * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "5/ * * * *",
            "1-0 * * * *",
            "1,,2 * * * *",
            "a * * * *",
        ] {
            assert!(
                CronSchedule::parse(bad).is_err(),
                "expression {bad:?} must be rejected"
            );
        }
    }
}
