//! Go schedule calculations from Microsoft durabletask-go/durabletaskscheduler/scheduled_tasks.go.
//! The caller supplies a clock and decides when to retire a schedule at its end time.

use super::ScheduleError;
use crate::scheduled_models::{format_span, parse_span};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize, Serializer};
use std::{fmt, str::FromStr, time::Duration};

/// Nonnegative .NET TimeSpan within Go's signed nanosecond range.
/// Zero and subsecond spans can occur on the wire. A recurring interval
/// must separately meet the one-second minimum.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct GoTimeSpan(Duration);

impl GoTimeSpan {
    /// Return the exact elapsed time, including the seventh fractional digit.
    #[must_use]
    pub fn duration(self) -> Duration {
        self.0
    }

    // Construction already limits the value to a signed nanosecond count.
    pub(crate) fn nanos(self) -> i64 {
        i64::try_from(self.0.as_nanos()).unwrap_or(i64::MAX)
    }
}

impl TryFrom<TimeDelta> for GoTimeSpan {
    type Error = ScheduleError;
    fn try_from(value: TimeDelta) -> Result<Self, Self::Error> {
        Self::try_from(
            value
                .to_std()
                .map_err(|_| ScheduleError::Validation("negative interval".into()))?,
        )
    }
}

impl TryFrom<Duration> for GoTimeSpan {
    type Error = ScheduleError;
    fn try_from(value: Duration) -> Result<Self, Self::Error> {
        if value.as_nanos() > i64::MAX as u128 || !value.subsec_nanos().is_multiple_of(100) {
            return Err(ScheduleError::Validation(
                "Go TimeSpan requires 100 ns ticks within the signed nanosecond range".into(),
            ));
        }
        Ok(Self(value))
    }
}

impl FromStr for GoTimeSpan {
    type Err = ScheduleError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let span = parse_span(text, true).map_err(|e| ScheduleError::Validation(e.to_string()))?;
        Self::try_from(span)
    }
}

impl TryFrom<String> for GoTimeSpan {
    type Error = ScheduleError;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl fmt::Display for GoTimeSpan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_span(self.0, f)
    }
}

impl Serialize for GoTimeSpan {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// The fields used to select one durable run time. A Go zero time (midnight
/// UTC on 1 January of year 1) counts as absent.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunTiming {
    /// Explicit anchor of the recurrence.
    pub start_at: Option<DateTime<Utc>>,
    /// Creation instant used if the start is absent.
    pub created_at: Option<DateTime<Utc>>,
    /// A prior execution suppresses immediate first-run behavior.
    pub last_run_at: Option<DateTime<Utc>>,
    /// Previously scheduled time, including overdue deliveries.
    pub next_run_at: Option<DateTime<Utc>>,
    /// Recurrence period, measured in elapsed time.
    pub interval: Duration,
    /// Run immediately when the first delivery reaches or passes the start.
    pub start_immediately_if_late: bool,
}

const ZERO: DateTime<Utc> = DateTime::from_timestamp(-62_135_596_800, 0).expect("Go zero time");
const MAX: DateTime<Utc> =
    DateTime::from_timestamp(253_402_300_799, 999_999_900).expect("last .NET tick");

pub(super) fn checked(time: DateTime<Utc>) -> Result<DateTime<Utc>, ScheduleError> {
    if !(ZERO..=MAX).contains(&time) || time.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err(ScheduleError::Validation(
            "unsupported schedule timestamp".into(),
        ));
    }
    Ok(time)
}

pub(super) fn present(time: Option<DateTime<Utc>>) -> Result<Option<DateTime<Utc>>, ScheduleError> {
    time.filter(|t| *t != ZERO).map(checked).transpose()
}

/// Return elapsed nanoseconds modulo a signed period. Reversed windows
/// and nonpositive periods have no elapsed remainder.
pub fn interval_remainder(start: DateTime<Utc>, now: DateTime<Utc>, interval_ns: i64) -> i128 {
    if interval_ns <= 0 || now <= start {
        return 0;
    }
    let nanos = |t: DateTime<Utc>| {
        i128::from(t.timestamp()) * 1_000_000_000 + i128::from(t.timestamp_subsec_nanos())
    };
    (nanos(now) - nanos(start)) % i128::from(interval_ns)
}

impl RunTiming {
    /// Select the stored deadline, the first eligible instant, or the next
    /// strict interval boundary. After starting a due run, set `last_run_at`
    /// to that instant and clear `next_run_at` before calculating its successor.
    ///
    /// # Errors
    /// Rejects unsupported timestamps and intervals outside the Go schedule
    /// range when calculating a boundary.
    pub fn next_run(&self, now: DateTime<Utc>) -> Result<DateTime<Utc>, ScheduleError> {
        if let Some(next) = present(self.next_run_at)? {
            return Ok(next);
        }
        let now = checked(now)?;
        let start = match present(self.start_at)? {
            Some(start) => start,
            None => present(self.created_at)?.unwrap_or(now),
        };
        if now < start {
            return Ok(start);
        }
        if self.start_immediately_if_late && present(self.last_run_at)?.is_none() {
            return Ok(now);
        }
        let interval = i64::try_from(self.interval.as_nanos())
            .map_err(|_| ScheduleError::Validation("interval exceeds Go duration".into()))?;
        if interval < 1_000_000_000 {
            return Err(ScheduleError::Validation(
                "interval must be at least one second".into(),
            ));
        }
        // Elapsed nanoseconds across the .NET calendar exceed i64. Only
        // the remaining delay needs to fit into a Go duration.
        let remainder = interval_remainder(start, now, interval);
        let delay = i64::try_from(i128::from(interval) - remainder)
            .map_err(|_| ScheduleError::Validation("schedule delay overflow".into()))?;
        checked(now + TimeDelta::nanoseconds(delay))
    }
}
