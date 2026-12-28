//! Schedule request models and dashboard JSON from durabletask-python's scheduled/models.py.
//! Creating or refreshing a state token belongs outside deterministic orchestration replay.

use crate::{
    retry_policy::RetryPolicy,
    schedules::{ScheduleError, timing::GoTimeSpan},
};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, FixedOffset, NaiveDateTime, SubsecRound, Timelike};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer, de::Error as _, ser::SerializeStruct,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr,
    time::Duration,
};
use uuid::Uuid;

/// An ISO time retaining the original offset or absence of an offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub enum ScheduleTime {
    /// Local calendar value without a timezone.
    Naive(NaiveDateTime),
    /// An instant with its source offset.
    Aware(DateTime<FixedOffset>),
}

impl FromStr for ScheduleTime {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        if let Ok(time) = DateTime::parse_from_rfc3339(text) {
            ensure!(time.nanosecond() < 1_000_000_000, "unsupported leap second");
            return Ok(Self::Aware(time.trunc_subsecs(6)));
        }
        let time: NaiveDateTime = text.parse().context("invalid schedule timestamp")?;
        ensure!(time.nanosecond() < 1_000_000_000, "unsupported leap second");
        Ok(Self::Naive(time.trunc_subsecs(6)))
    }
}

impl TryFrom<String> for ScheduleTime {
    type Error = anyhow::Error;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl fmt::Display for ScheduleTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const CLOCK: &str = "%Y-%m-%dT%H:%M:%S";
        let (clock, nanos) = match self {
            Self::Naive(time) => (time.format(CLOCK), time.nanosecond()),
            Self::Aware(time) => (time.format(CLOCK), time.nanosecond()),
        };
        write!(f, "{clock}")?;
        let micros = nanos / 1000;
        if micros != 0 {
            write!(f, ".{micros:06}")?;
        }
        if let Self::Aware(time) = self {
            write!(f, "{}", time.offset())?;
        }
        Ok(())
    }
}

impl Serialize for ScheduleTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// A schedule interval of at least one second, with microsecond precision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct ScheduleInterval(Duration);

impl ScheduleInterval {
    // A .NET TimeSpan stores at most i64::MAX ticks of 100 nanoseconds.
    const MAX_MICROS: u128 = i64::MAX as u128 / 10;

    /// Return the validated elapsed time.
    #[must_use]
    pub fn duration(self) -> Duration {
        self.0
    }

    fn from_duration(value: Duration) -> Result<Self> {
        // Python timedelta rounds fractional microseconds to the nearest even value.
        let micros = value.as_micros();
        let remainder = value.subsec_nanos() % 1000;
        let up = remainder > 500 || (remainder == 500 && !micros.is_multiple_of(2));
        Self::from_micros(micros + u128::from(up))
    }

    fn from_micros(micros: u128) -> Result<Self> {
        ensure!(micros >= 1_000_000, "interval must be at least one second");
        ensure!(micros <= Self::MAX_MICROS, "interval exceeds .NET TimeSpan");
        Ok(Self(Duration::from_micros(u64::try_from(micros)?)))
    }
}

impl TryFrom<f64> for ScheduleInterval {
    type Error = anyhow::Error;

    fn try_from(seconds: f64) -> Result<Self> {
        ensure!(
            seconds.is_finite() && seconds >= 0.0,
            "invalid interval seconds"
        );
        // The whole-second limit fits exactly in f64. Only scale the fraction:
        // timedelta rounds it directly to microseconds, including a possible carry.
        let whole = seconds.trunc();
        ensure!(
            whole <= (Self::MAX_MICROS / 1_000_000) as f64,
            "interval exceeds .NET TimeSpan"
        );
        let fraction = (seconds.fract() * 1_000_000.0).round_ties_even();
        Self::from_micros((whole as u128) * 1_000_000 + fraction as u128)
    }
}

impl From<ScheduleInterval> for f64 {
    fn from(interval: ScheduleInterval) -> Self {
        interval.0.as_secs_f64()
    }
}

impl fmt::Display for ScheduleInterval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_span(self.0, f)
    }
}

pub(crate) fn format_span(duration: Duration, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let seconds = duration.as_secs();
    if seconds >= 86_400 {
        write!(f, "{}.", seconds / 86_400)?;
    }
    write!(
        f,
        "{:02}:{:02}:{:02}",
        seconds / 3600 % 24,
        seconds / 60 % 60,
        seconds % 60
    )?;
    let ticks = duration.subsec_nanos() / 100;
    if ticks != 0 {
        write!(f, ".{ticks:07}")?;
    }
    Ok(())
}

impl FromStr for ScheduleInterval {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        Self::from_duration(parse_span(text.trim(), false)?)
    }
}

// Go also accepts elapsed hours without a day component. Python's stored
// dashboard clock requires the hour field to stay below 24.
pub(crate) fn parse_span(text: &str, elapsed_hours: bool) -> Result<Duration> {
    let mut clock = text.split(':');
    let first = clock.next().context("missing hours")?;
    let (days, hours) = first.split_once('.').unwrap_or(("0", first));
    let days: u64 = days.parse()?;
    let hours: u64 = hours.parse()?;
    let minutes: u64 = clock.next().context("missing minutes")?.parse()?;
    let last = clock.next().context("missing seconds")?;
    let (seconds, nanos) = if let Some((whole, fraction)) = last.split_once('.') {
        ensure!(
            (1..=7).contains(&fraction.len()) && fraction.bytes().all(|c| c.is_ascii_digit()),
            "invalid TimeSpan fraction"
        );
        let digits = u32::try_from(fraction.len())?;
        (whole, fraction.parse::<u32>()? * 10_u32.pow(9 - digits))
    } else {
        (last, 0)
    };
    let seconds: u64 = seconds.parse()?;
    ensure!(
        clock.next().is_none()
            && (hours < 24 || (elapsed_hours && days == 0))
            && minutes < 60
            && seconds < 60,
        "invalid TimeSpan clock"
    );
    let total = days
        .checked_mul(86_400)
        .and_then(|base| base.checked_add(hours.checked_mul(3600)?))
        .and_then(|base| base.checked_add(minutes * 60 + seconds))
        .context("TimeSpan overflow")?;
    Ok(Duration::new(total, nanos))
}

fn required_name(name: String) -> Result<String> {
    ensure!(
        !name.is_empty(),
        "schedule ID and orchestration name must be nonempty"
    );
    Ok(name)
}

fn read_name<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    required_name(String::deserialize(d)?).map_err(D::Error::custom)
}

// .NET writes an unset dictionary as null.
pub(crate) fn null_as_empty<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    Ok(Option::<BTreeMap<_, _>>::deserialize(d)?.unwrap_or_default())
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields, default)]
struct RetryFields {
    max_attempts: i64,
    initial_retry_interval: GoTimeSpan,
    backoff_coefficient: f64,
    max_retry_interval: GoTimeSpan,
    retry_timeout: GoTimeSpan,
}

/// Stored retry settings for a scheduled target, with the Go defaults applied.
///
/// The JSON form uses the .NET field names and 100 ns TimeSpan values.
///
/// # Examples
///
/// ```
/// use durabletask::{retry_policy::RetryPolicy, scheduled_models::ScheduleRetryPolicy};
///
/// let retry = ScheduleRetryPolicy::try_from(&RetryPolicy {
///     max_attempts: 3,
///     initial_retry_interval_ns: 1_000_000_000,
///     ..Default::default()
/// })?;
/// assert_eq!(retry.policy().backoff_coefficient, 1.0);
/// # Ok::<(), durabletask::schedules::ScheduleError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RetryFields")]
pub struct ScheduleRetryPolicy(RetryFields);

impl ScheduleRetryPolicy {
    /// Return the settings for a durable task call. No predicate is stored.
    #[must_use]
    pub fn policy(&self) -> RetryPolicy {
        self.0.policy()
    }
}

impl RetryFields {
    fn policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.max_attempts,
            initial_retry_interval_ns: self.initial_retry_interval.nanos(),
            backoff_coefficient: self.backoff_coefficient,
            max_retry_interval_ns: self.max_retry_interval.nanos(),
            retry_timeout_ns: self.retry_timeout.nanos(),
            handle: None,
        }
    }
}

impl TryFrom<RetryFields> for ScheduleRetryPolicy {
    type Error = ScheduleError;

    fn try_from(fields: RetryFields) -> Result<Self, Self::Error> {
        Self::try_from(&fields.policy())
    }
}

impl TryFrom<&RetryPolicy> for ScheduleRetryPolicy {
    type Error = ScheduleError;

    /// Rejects settings that the stored JSON cannot represent.
    fn try_from(policy: &RetryPolicy) -> Result<Self, Self::Error> {
        if policy.handle.is_some() {
            return Err(ScheduleError::Validation(
                "a schedule cannot store a retry predicate".into(),
            ));
        }
        if !policy.backoff_coefficient.is_finite() {
            return Err(ScheduleError::Validation(
                "retry backoff coefficient must be finite".into(),
            ));
        }
        let normalized = policy
            .normalized()
            .map_err(|e| ScheduleError::Validation(e.to_string()))?;
        let policy = normalized.as_policy();
        // Go truncates its unlimited default to the last whole tick on the wire.
        let span = |ns: i64| {
            let ns = if ns == i64::MAX { ns - ns % 100 } else { ns };
            GoTimeSpan::try_from(Duration::from_nanos(ns.unsigned_abs()))
        };
        Ok(Self(RetryFields {
            max_attempts: policy.max_attempts,
            initial_retry_interval: span(policy.initial_retry_interval_ns)?,
            backoff_coefficient: policy.backoff_coefficient,
            max_retry_interval: span(policy.max_retry_interval_ns)?,
            retry_timeout: span(policy.retry_timeout_ns)?,
        }))
    }
}

/// Creation request with native JSON input and an interval in seconds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleCreationOptions {
    #[serde(deserialize_with = "read_name")]
    schedule_id: String,
    #[serde(deserialize_with = "read_name")]
    orchestration_name: String,
    #[serde(rename = "interval_seconds")]
    interval: ScheduleInterval,
    /// Input passed to the orchestration.
    pub orchestration_input: Option<Value>,
    /// Optional fixed instance ID.
    pub orchestration_instance_id: Option<String>,
    /// Earliest start time.
    pub start_at: Option<ScheduleTime>,
    /// End of the schedule window.
    pub end_at: Option<ScheduleTime>,
    /// Start immediately if the requested start time has passed.
    #[serde(default)]
    pub start_immediately_if_late: bool,
    /// User tags for each target. Requires a Go schedule worker.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    /// Context fields for each target. Requires a Go schedule worker.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub context_fields: BTreeMap<String, String>,
    /// Retries for a failed target, each with a new instance ID. Requires a Go
    /// schedule worker and excludes a fixed instance ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<ScheduleRetryPolicy>,
}

impl ScheduleCreationOptions {
    /// Create a request with no input or time bounds.
    ///
    /// # Errors
    /// Returns [`ScheduleError::Validation`] for empty identifiers and invalid
    /// or subsecond intervals.
    pub fn new(
        schedule_id: impl Into<String>,
        orchestration_name: impl Into<String>,
        interval_seconds: f64,
    ) -> Result<Self> {
        let invalid = |e: anyhow::Error| ScheduleError::Validation(e.to_string());
        Ok(Self {
            schedule_id: required_name(schedule_id.into()).map_err(invalid)?,
            orchestration_name: required_name(orchestration_name.into()).map_err(invalid)?,
            interval: interval_seconds.try_into().map_err(invalid)?,
            orchestration_input: None,
            orchestration_instance_id: None,
            start_at: None,
            end_at: None,
            start_immediately_if_late: false,
            tags: BTreeMap::new(),
            context_fields: BTreeMap::new(),
            retry_policy: None,
        })
    }

    /// Schedule identifier.
    #[must_use]
    pub fn schedule_id(&self) -> &str {
        &self.schedule_id
    }

    /// Target orchestration name.
    #[must_use]
    pub fn orchestration_name(&self) -> &str {
        &self.orchestration_name
    }

    /// Time between scheduled runs.
    #[must_use]
    pub fn interval(&self) -> Duration {
        self.interval.duration()
    }
}

/// Only supplied fields participate in an update.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScheduleUpdateOptions {
    /// New orchestration name.
    pub orchestration_name: Option<String>,
    /// New native JSON input.
    pub orchestration_input: Option<Value>,
    /// New orchestration instance ID.
    pub orchestration_instance_id: Option<String>,
    /// New start bound.
    pub start_at: Option<ScheduleTime>,
    /// New end bound.
    pub end_at: Option<ScheduleTime>,
    /// New repeat interval.
    #[serde(rename = "interval_seconds")]
    pub interval: Option<ScheduleInterval>,
    /// Whether a late start runs immediately.
    pub start_immediately_if_late: Option<bool>,
    /// Replacement user tags. An empty map clears them. Requires a Go schedule worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<BTreeMap<String, String>>,
    /// Replacement context fields. An empty map clears them. Requires a Go schedule worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_fields: Option<BTreeMap<String, String>>,
    /// Replacement retry settings. An update cannot remove them. Requires a Go schedule worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<ScheduleRetryPolicy>,
}

fn validate_window(start: Option<ScheduleTime>, end: Option<ScheduleTime>) -> Result<()> {
    use ScheduleTime::{Aware, Naive};
    let reversed = match (start, end) {
        (Some(Naive(a)), Some(Naive(b))) => a > b,
        (Some(Aware(a)), Some(Aware(b))) => a > b,
        (None, _) | (_, None) => false,
        _ => bail!("cannot compare naive and offset-aware schedule times"),
    };
    ensure!(!reversed, "start_at cannot be later than end_at");
    Ok(())
}

/// Persisted schedule settings in the .NET dashboard format.
#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleConfiguration(ScheduleCreationOptions);

impl TryFrom<ScheduleCreationOptions> for ScheduleConfiguration {
    type Error = anyhow::Error;

    fn try_from(options: ScheduleCreationOptions) -> Result<Self> {
        validate_window(options.start_at, options.end_at)?;
        Ok(Self(options))
    }
}

impl ScheduleConfiguration {
    /// Borrow the current settings.
    #[must_use]
    pub fn options(&self) -> &ScheduleCreationOptions {
        &self.0
    }

    /// Apply the supplied changes and return the changed Python field names.
    ///
    /// # Errors
    /// Rejects reversed or incomparable bounds before applying any changes.
    pub fn update(&mut self, patch: ScheduleUpdateOptions) -> Result<BTreeSet<&'static str>> {
        let c = &mut self.0;
        validate_window(patch.start_at.or(c.start_at), patch.end_at.or(c.end_at))?;
        let mut changed = BTreeSet::new();
        if let Some(name) = patch.orchestration_name
            && !name.is_empty()
            && name != c.orchestration_name
        {
            c.orchestration_name = name;
            changed.insert("orchestration_name");
        }
        if let Some(input) = patch.orchestration_input
            && !input.is_null()
            && c.orchestration_input.as_ref() != Some(&input)
        {
            c.orchestration_input = Some(input);
            changed.insert("orchestration_input");
        }
        if let Some(id) = patch.orchestration_instance_id
            && !id.is_empty()
            && c.orchestration_instance_id.as_ref() != Some(&id)
        {
            c.orchestration_instance_id = Some(id);
            changed.insert("orchestration_instance_id");
        }
        if patch.start_at.is_some() && patch.start_at != c.start_at {
            c.start_at = patch.start_at;
            changed.insert("start_at");
        }
        if patch.end_at.is_some() && patch.end_at != c.end_at {
            c.end_at = patch.end_at;
            changed.insert("end_at");
        }
        if let Some(interval) = patch.interval
            && interval != c.interval
        {
            c.interval = interval;
            changed.insert("interval");
        }
        if let Some(flag) = patch.start_immediately_if_late
            && flag != c.start_immediately_if_late
        {
            c.start_immediately_if_late = flag;
            changed.insert("start_immediately_if_late");
        }
        if let Some(tags) = patch.tags
            && tags != c.tags
        {
            c.tags = tags;
            changed.insert("tags");
        }
        if let Some(fields) = patch.context_fields
            && fields != c.context_fields
        {
            c.context_fields = fields;
            changed.insert("context_fields");
        }
        if patch.retry_policy.is_some() && patch.retry_policy != c.retry_policy {
            c.retry_policy = patch.retry_policy;
            changed.insert("retry_policy");
        }
        Ok(changed)
    }
}

impl Serialize for ScheduleConfiguration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let c = self.options();
        let input = c
            .orchestration_input
            .as_ref()
            .filter(|v| !v.is_null())
            .map(serde_json::to_string)
            .transpose()
            .map_err(serde::ser::Error::custom)?;
        let extra = usize::from(!c.tags.is_empty())
            + usize::from(!c.context_fields.is_empty())
            + usize::from(c.retry_policy.is_some());
        let mut out = serializer.serialize_struct("ScheduleConfiguration", 8 + extra)?;
        out.serialize_field("ScheduleId", &c.schedule_id)?;
        out.serialize_field("OrchestrationName", &c.orchestration_name)?;
        out.serialize_field("Interval", &c.interval.to_string())?;
        out.serialize_field("OrchestrationInput", &input)?;
        out.serialize_field("OrchestrationInstanceId", &c.orchestration_instance_id)?;
        out.serialize_field("StartAt", &c.start_at)?;
        out.serialize_field("EndAt", &c.end_at)?;
        out.serialize_field("StartImmediatelyIfLate", &c.start_immediately_if_late)?;
        if !c.tags.is_empty() {
            out.serialize_field("Tags", &c.tags)?;
        }
        if !c.context_fields.is_empty() {
            out.serialize_field("ContextFields", &c.context_fields)?;
        }
        if let Some(retry) = &c.retry_policy {
            out.serialize_field("RetryPolicy", retry)?;
        }
        out.end()
    }
}

// Distinguish a legacy raw string from a string containing a JSON document.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StoredConfiguration {
    #[serde(alias = "schedule_id", deserialize_with = "read_name")]
    schedule_id: String,
    #[serde(alias = "orchestration_name", deserialize_with = "read_name")]
    orchestration_name: String,
    #[serde(alias = "interval")]
    interval: Option<String>,
    #[serde(rename = "interval_seconds")]
    seconds: Option<ScheduleInterval>,
    orchestration_input: Option<Value>,
    #[serde(rename = "orchestration_input")]
    legacy_input: Option<Value>,
    #[serde(alias = "orchestration_instance_id")]
    orchestration_instance_id: Option<String>,
    #[serde(alias = "start_at")]
    start_at: Option<ScheduleTime>,
    #[serde(alias = "end_at")]
    end_at: Option<ScheduleTime>,
    #[serde(default, alias = "start_immediately_if_late")]
    start_immediately_if_late: bool,
    #[serde(default, deserialize_with = "null_as_empty")]
    tags: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_as_empty")]
    context_fields: BTreeMap<String, String>,
    retry_policy: Option<ScheduleRetryPolicy>,
}

impl<'de> Deserialize<'de> for ScheduleConfiguration {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let stored = StoredConfiguration::deserialize(d)?;
        let interval = match stored.interval {
            Some(text) => text.parse().map_err(D::Error::custom)?,
            None => stored
                .seconds
                .ok_or_else(|| D::Error::missing_field("Interval"))?,
        };
        let input = match stored.orchestration_input {
            Some(Value::String(raw)) => match serde_json::from_str::<Option<Value>>(&raw) {
                Ok(parsed) => parsed,
                Err(_) => Some(Value::String(raw)),
            },
            other => other.or(stored.legacy_input),
        };
        Ok(Self(ScheduleCreationOptions {
            schedule_id: stored.schedule_id,
            orchestration_name: stored.orchestration_name,
            interval,
            orchestration_input: input,
            orchestration_instance_id: stored.orchestration_instance_id,
            start_at: stored.start_at,
            end_at: stored.end_at,
            start_immediately_if_late: stored.start_immediately_if_late,
            tags: stored.tags,
            context_fields: stored.context_fields,
            retry_policy: stored.retry_policy,
        }))
    }
}

/// Runtime status with .NET wire ordinals and legacy string reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Value", into = "u8")]
#[non_exhaustive]
pub enum ScheduleStatus {
    /// No schedule exists yet.
    #[default]
    Uninitialized,
    /// The schedule is running.
    Active,
    /// The schedule is paused.
    Paused,
}

impl From<ScheduleStatus> for u8 {
    fn from(status: ScheduleStatus) -> Self {
        match status {
            ScheduleStatus::Uninitialized => 0,
            ScheduleStatus::Active => 1,
            ScheduleStatus::Paused => 2,
        }
    }
}

impl From<Value> for ScheduleStatus {
    fn from(value: Value) -> Self {
        let ordinal = match value {
            Value::String(s) if s.trim().eq_ignore_ascii_case("Active") => return Self::Active,
            Value::String(s) if s.trim().eq_ignore_ascii_case("Paused") => return Self::Paused,
            Value::String(s) => s.trim().parse().ok(),
            other => other.as_u64(),
        };
        match ordinal {
            Some(1) => Self::Active,
            Some(2) => Self::Paused,
            _ => Self::Uninitialized,
        }
    }
}

fn new_token() -> String {
    Uuid::new_v4().simple().to_string()
}

fn read_token<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(d)?.unwrap_or_else(new_token))
}

/// Dashboard entity state. Create and deserialize outside orchestration replay.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ScheduleState {
    /// Current activity status.
    #[serde(default, alias = "status")]
    pub status: ScheduleStatus,
    /// Identifies the current run signal.
    #[serde(
        default = "new_token",
        alias = "execution_token",
        deserialize_with = "read_token"
    )]
    pub execution_token: String,
    /// Latest run time.
    #[serde(alias = "last_run_at")]
    pub last_run_at: Option<ScheduleTime>,
    /// Next planned run time.
    #[serde(alias = "next_run_at")]
    pub next_run_at: Option<ScheduleTime>,
    /// Creation time.
    #[serde(alias = "schedule_created_at")]
    pub schedule_created_at: Option<ScheduleTime>,
    /// Last change time.
    #[serde(alias = "schedule_last_modified_at")]
    pub schedule_last_modified_at: Option<ScheduleTime>,
    /// Plain nested dashboard configuration, if initialized.
    #[serde(alias = "schedule_configuration")]
    pub schedule_configuration: Option<ScheduleConfiguration>,
}

impl Default for ScheduleState {
    fn default() -> Self {
        Self {
            status: ScheduleStatus::Uninitialized,
            execution_token: new_token(),
            last_run_at: None,
            next_run_at: None,
            schedule_created_at: None,
            schedule_last_modified_at: None,
            schedule_configuration: None,
        }
    }
}

/// Read-only view of the current configuration and run metadata.
#[derive(Debug, Clone, Copy)]
pub struct ScheduleDescription<'a> {
    /// Schedule identifier or an empty string before initialization.
    pub schedule_id: &'a str,
    /// Target orchestration name.
    pub orchestration_name: Option<&'a str>,
    /// Decoded orchestration input.
    pub orchestration_input: Option<&'a Value>,
    /// Fixed instance identifier, if configured.
    pub orchestration_instance_id: Option<&'a str>,
    /// Earliest start time.
    pub start_at: Option<ScheduleTime>,
    /// End of the schedule window.
    pub end_at: Option<ScheduleTime>,
    /// Repeat interval.
    pub interval: Option<Duration>,
    /// Late-start policy.
    pub start_immediately_if_late: Option<bool>,
    /// User tags for each target.
    pub tags: Option<&'a BTreeMap<String, String>>,
    /// Context fields for each target.
    pub context_fields: Option<&'a BTreeMap<String, String>>,
    /// Retry settings, if configured.
    pub retry_policy: Option<&'a ScheduleRetryPolicy>,
    /// Current schedule status.
    pub status: ScheduleStatus,
    /// Current execution token.
    pub execution_token: &'a str,
    /// Latest run time.
    pub last_run_at: Option<ScheduleTime>,
    /// Next planned run time.
    pub next_run_at: Option<ScheduleTime>,
}

impl ScheduleState {
    /// Replace the execution token outside deterministic replay.
    pub fn refresh_execution_token(&mut self) {
        self.execution_token = new_token();
    }

    /// Borrow the schedule description without copying the input payload.
    #[must_use]
    pub fn to_description(&self) -> ScheduleDescription<'_> {
        let config = self
            .schedule_configuration
            .as_ref()
            .map(ScheduleConfiguration::options);
        ScheduleDescription {
            schedule_id: config.map_or("", ScheduleCreationOptions::schedule_id),
            orchestration_name: config.map(ScheduleCreationOptions::orchestration_name),
            orchestration_input: config.and_then(|c| c.orchestration_input.as_ref()),
            orchestration_instance_id: config.and_then(|c| c.orchestration_instance_id.as_deref()),
            start_at: config.and_then(|c| c.start_at),
            end_at: config.and_then(|c| c.end_at),
            interval: config.map(ScheduleCreationOptions::interval),
            start_immediately_if_late: config.map(|c| c.start_immediately_if_late),
            tags: config.map(|c| &c.tags),
            context_fields: config.map(|c| &c.context_fields),
            retry_policy: config.and_then(|c| c.retry_policy.as_ref()),
            status: self.status,
            execution_token: &self.execution_token,
            last_run_at: self.last_run_at,
            next_run_at: self.next_run_at,
        }
    }
}

/// Query settings with offset-aware creation bounds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScheduleQuery {
    /// Optional schedule status.
    pub status: Option<ScheduleStatus>,
    /// Optional identifier prefix.
    pub schedule_id_prefix: Option<String>,
    /// Lower creation bound.
    pub created_from: Option<DateTime<FixedOffset>>,
    /// Upper creation bound.
    pub created_to: Option<DateTime<FixedOffset>>,
    /// Optional requested page size.
    pub page_size: Option<u32>,
}

impl ScheduleQuery {
    /// Attach UTC to naive bounds while retaining existing offsets.
    #[must_use]
    pub fn new(created_from: Option<ScheduleTime>, created_to: Option<ScheduleTime>) -> Self {
        let aware = |time| match time {
            ScheduleTime::Naive(t) => t.and_utc().fixed_offset(),
            ScheduleTime::Aware(t) => t,
        };
        Self {
            created_from: created_from.map(aware),
            created_to: created_to.map(aware),
            ..Default::default()
        }
    }
}
