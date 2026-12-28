//! History export configuration and persisted state from durabletask-python's history_export models.

use crate::wire::OrchestrationStatus;
use anyhow::{Result, bail, ensure};
use chrono::{DateTime, NaiveDateTime, SecondsFormat, SubsecRound, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use std::str::FromStr;

/// Version of the persisted job state, independent of the output document format.
pub const STATE_SCHEMA_VERSION: &str = "1.0";

const TERMINAL: [OrchestrationStatus; 3] = [
    OrchestrationStatus::Completed,
    OrchestrationStatus::Failed,
    OrchestrationStatus::Terminated,
];

/// An export timestamp normalized to UTC with Python microsecond precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExportTime(DateTime<Utc>);

impl ExportTime {
    /// Return the normalized UTC instant.
    #[must_use]
    pub fn utc(self) -> DateTime<Utc> {
        self.0
    }
}

impl From<DateTime<Utc>> for ExportTime {
    fn from(time: DateTime<Utc>) -> Self {
        Self(time.trunc_subsecs(6))
    }
}

impl From<NaiveDateTime> for ExportTime {
    fn from(time: NaiveDateTime) -> Self {
        time.and_utc().into()
    }
}

impl FromStr for ExportTime {
    type Err = chrono::ParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match DateTime::parse_from_rfc3339(text) {
            Ok(time) => Ok(time.with_timezone(&Utc).into()),
            Err(_) => text.parse::<NaiveDateTime>().map(Self::from),
        }
    }
}

impl Serialize for ExportTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let precision = if self.0.timestamp_subsec_micros() == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        };
        serializer.serialize_str(&self.0.to_rfc3339_opts(precision, false))
    }
}

impl<'de> Deserialize<'de> for ExportTime {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

/// Whether the export has a fixed upper time bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ExportMode {
    /// A fixed interval of completed instances.
    Batch,
    /// An open-ended interval.
    Continuous,
}

/// Document encoding selected for exported history.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ExportFormatKind {
    /// One uncompressed JSON document per instance.
    Json,
    /// Compressed newline-delimited JSON events.
    #[default]
    JsonlGzip,
}

/// Lifecycle status persisted by the export job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ExportJobStatus {
    /// A Go job with no assigned lifecycle status yet. Invalid in Python state.
    #[serde(skip)]
    Pending,
    /// The job is active.
    Active,
    /// The batch finished successfully.
    Completed,
    /// The job failed.
    Failed,
}

fn document_version() -> String {
    "1.0".into()
}

/// Output encoding and document schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportFormat {
    /// Encoding used for each exported instance.
    pub kind: ExportFormatKind,
    /// Output document version.
    #[serde(default = "document_version")]
    pub schema_version: String,
}

impl Default for ExportFormat {
    fn default() -> Self {
        Self {
            kind: ExportFormatKind::default(),
            schema_version: document_version(),
        }
    }
}

fn validate_container(container: String) -> Result<String> {
    ensure!(
        !container.is_empty(),
        "destination.container must be a non-empty string"
    );
    Ok(container)
}

fn read_container<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    validate_container(String::deserialize(d)?).map_err(D::Error::custom)
}

/// Logical destination without storage credentials or a writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportDestination {
    #[serde(deserialize_with = "read_container")]
    container: String,
    /// Optional prefix for object names.
    pub prefix: Option<String>,
}

impl ExportDestination {
    /// Construct a destination from a container and optional prefix.
    ///
    /// # Errors
    /// Rejects an empty container.
    pub fn new(container: impl Into<String>, prefix: Option<String>) -> Result<Self> {
        Ok(Self {
            container: validate_container(container.into())?,
            prefix,
        })
    }

    /// Logical container name.
    #[must_use]
    pub fn container(&self) -> &str {
        &self.container
    }
}

fn write_statuses<S: Serializer>(
    statuses: &Option<Vec<OrchestrationStatus>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match statuses {
        Some(values) => serializer.collect_seq(values.iter().copied().map(i32::from)),
        None => serializer.serialize_none(),
    }
}

fn read_statuses<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<OrchestrationStatus>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StoredStatus {
        Ordinal(i32),
        Text(String),
    }

    let Some(values) = Option::<Vec<StoredStatus>>::deserialize(d)? else {
        return Ok(None);
    };
    let statuses = values.into_iter().map(|value| {
        let code = match value {
            StoredStatus::Ordinal(code) => code,
            StoredStatus::Text(text) => match text.trim().parse::<i32>() {
                Ok(code) => code,
                Err(_) => {
                    let name = format!("ORCHESTRATION_STATUS_{text}");
                    return OrchestrationStatus::from_str_name(&name)
                        .ok_or_else(|| D::Error::custom("unknown runtime_status name"));
                }
            },
        };
        OrchestrationStatus::try_from(code).map_err(D::Error::custom)
    });
    statuses.collect::<Result<Vec<_>, _>>().map(Some)
}

/// Completion window and optional terminal status selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportFilter {
    /// Inclusive start of the completion window.
    pub completed_time_from: ExportTime,
    /// Exclusive end for a batch.
    pub completed_time_to: Option<ExportTime>,
    /// Explicit statuses, or the SDK terminal defaults when absent.
    #[serde(
        default,
        serialize_with = "write_statuses",
        deserialize_with = "read_statuses"
    )]
    pub runtime_status: Option<Vec<OrchestrationStatus>>,
}

impl ExportFilter {
    /// Construct a filter using the default terminal statuses.
    #[must_use]
    pub fn new(completed_time_from: ExportTime, completed_time_to: Option<ExportTime>) -> Self {
        Self {
            completed_time_from,
            completed_time_to,
            runtime_status: None,
        }
    }

    /// Use the defaults only when the caller omitted the status list.
    #[must_use]
    pub fn effective_runtime_status(&self) -> &[OrchestrationStatus] {
        self.runtime_status.as_deref().unwrap_or(&TERMINAL)
    }
}

fn default_batch_size() -> i64 {
    100
}

fn default_parallelism() -> i64 {
    32
}

fn null_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    d: D,
) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// Editable settings before conversion to a validated [ExportJobConfiguration].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportJobCreationOptions {
    /// Fixed batch or open-ended export.
    pub mode: ExportMode,
    /// Completion window and status selection.
    pub filter: ExportFilter,
    /// Logical output location.
    pub destination: ExportDestination,
    /// Encoding and output schema.
    #[serde(default, deserialize_with = "null_default")]
    pub format: ExportFormat,
    /// Maximum number of instances in a batch.
    #[serde(default = "default_batch_size")]
    pub max_instances_per_batch: i64,
    /// Maximum concurrent exports.
    #[serde(default = "default_parallelism")]
    pub max_parallel_exports: i64,
}

impl ExportJobCreationOptions {
    /// Construct options with the SDK's default format and limits.
    #[must_use]
    pub fn new(mode: ExportMode, filter: ExportFilter, destination: ExportDestination) -> Self {
        Self {
            mode,
            filter,
            destination,
            format: ExportFormat::default(),
            max_instances_per_batch: default_batch_size(),
            max_parallel_exports: default_parallelism(),
        }
    }
}

/// Validated export settings. JSON loading enforces the same rules as [TryFrom].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ExportJobCreationOptions")]
pub struct ExportJobConfiguration(ExportJobCreationOptions);

impl ExportJobConfiguration {
    /// Read the resolved settings without allowing unvalidated changes.
    #[must_use]
    pub fn options(&self) -> &ExportJobCreationOptions {
        &self.0
    }
}

impl TryFrom<ExportJobCreationOptions> for ExportJobConfiguration {
    type Error = anyhow::Error;

    fn try_from(options: ExportJobCreationOptions) -> Result<Self> {
        ensure!(
            (1..=1000).contains(&options.max_instances_per_batch),
            "max_instances_per_batch must be in [1, 1000]"
        );
        ensure!(
            options.max_parallel_exports > 0,
            "max_parallel_exports must be positive"
        );
        let filter = &options.filter;
        match (options.mode, filter.completed_time_to) {
            (ExportMode::Batch, None) => {
                bail!("completed_time_to is required for batch mode exports")
            }
            (ExportMode::Continuous, Some(_)) => {
                bail!("completed_time_to is not allowed for continuous mode exports")
            }
            (ExportMode::Batch, Some(end)) => ensure!(
                end > filter.completed_time_from,
                "completed_time_to must be strictly greater than completed_time_from"
            ),
            (ExportMode::Continuous, None) => {}
        }
        ensure!(
            filter
                .effective_runtime_status()
                .iter()
                .all(|s| TERMINAL.contains(s)),
            "runtime_status may only contain terminal statuses (COMPLETED, FAILED, TERMINATED)"
        );
        Ok(Self(options))
    }
}

/// Opaque continuation position of a resumable export.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportCheckpoint {
    /// Backend continuation token, absent before the first page or after completion.
    pub last_instance_key: Option<String>,
}

/// The last failed attempt to export a particular instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportFailure {
    /// Instance whose export failed.
    pub instance_id: String,
    /// Reported cause of the failure.
    pub reason: String,
    /// Number of attempts for this instance.
    pub attempt_count: i64,
    /// Time of the last attempt.
    pub last_attempt: ExportTime,
}

fn state_version() -> String {
    STATE_SCHEMA_VERSION.into()
}

fn read_version<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let version = String::deserialize(d)?;
    if version != STATE_SCHEMA_VERSION {
        return Err(D::Error::custom(format!(
            "unsupported export job state schema_version={version:?}, expected {STATE_SCHEMA_VERSION:?}"
        )));
    }
    Ok(version)
}

/// Versioned JSON state of an export job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportJobState {
    #[serde(default = "state_version", deserialize_with = "read_version")]
    schema_version: String,
    /// Current lifecycle status.
    pub status: ExportJobStatus,
    /// Validated settings used by this job.
    pub config: ExportJobConfiguration,
    /// Last saved continuation position.
    #[serde(default, deserialize_with = "null_default")]
    pub checkpoint: ExportCheckpoint,
    /// Creation time of the job.
    pub created_at: ExportTime,
    /// Time of the most recent state change.
    pub last_modified_at: ExportTime,
    /// Time of the most recent checkpoint.
    pub last_checkpoint_time: Option<ExportTime>,
    /// Most recent job error, if any.
    pub last_error: Option<String>,
    /// Number of instances examined.
    #[serde(default)]
    pub scanned_instances: i64,
    /// Number of instances exported successfully.
    #[serde(default)]
    pub exported_instances: i64,
    /// Number of instances that failed to export.
    #[serde(default)]
    pub failed_instances: i64,
    /// Instance driving the export, if assigned.
    pub orchestrator_instance_id: Option<String>,
    /// Recorded failures for individual instances.
    #[serde(default, deserialize_with = "null_default")]
    pub failures: Vec<ExportFailure>,
}

impl ExportJobState {
    /// Initialize an active job with no progress at the supplied creation time.
    #[must_use]
    pub fn new(
        config: ExportJobConfiguration,
        created_at: ExportTime,
        orchestrator_instance_id: Option<String>,
    ) -> Self {
        Self {
            schema_version: state_version(),
            status: ExportJobStatus::Active,
            config,
            checkpoint: ExportCheckpoint::default(),
            created_at,
            last_modified_at: created_at,
            last_checkpoint_time: None,
            last_error: None,
            scanned_instances: 0,
            exported_instances: 0,
            failed_instances: 0,
            orchestrator_instance_id,
            failures: Vec::new(),
        }
    }
}

/// Public description of a job read from validated [ExportJobState].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportJobDescription {
    /// Identifier supplied separately from the persisted state.
    pub job_id: String,
    /// Current lifecycle status.
    pub status: ExportJobStatus,
    /// Creation time of the job.
    pub created_at: ExportTime,
    /// Time of the most recent state change.
    pub last_modified_at: ExportTime,
    /// Validated settings used by this job.
    pub config: ExportJobConfiguration,
    /// Instance driving the export, if assigned.
    pub orchestrator_instance_id: Option<String>,
    /// Number of instances examined.
    pub scanned_instances: i64,
    /// Number of instances exported successfully.
    pub exported_instances: i64,
    /// Number of instances that failed to export.
    pub failed_instances: i64,
    /// Most recent job error, if any.
    pub last_error: Option<String>,
    /// Last saved continuation position.
    pub checkpoint: ExportCheckpoint,
    /// Time of the most recent checkpoint.
    pub last_checkpoint_time: Option<ExportTime>,
    /// Recorded failures for individual instances.
    pub failures: Vec<ExportFailure>,
}

impl ExportJobDescription {
    /// Attach a job ID and move the validated state into its public read view.
    #[must_use]
    pub fn from_state(job_id: impl Into<String>, state: ExportJobState) -> Self {
        Self {
            job_id: job_id.into(),
            status: state.status,
            created_at: state.created_at,
            last_modified_at: state.last_modified_at,
            config: state.config,
            orchestrator_instance_id: state.orchestrator_instance_id,
            scanned_instances: state.scanned_instances,
            exported_instances: state.exported_instances,
            failed_instances: state.failed_instances,
            last_error: state.last_error,
            checkpoint: state.checkpoint,
            last_checkpoint_time: state.last_checkpoint_time,
            failures: state.failures,
        }
    }

    /// Decode persisted JSON state and attach its external job ID.
    ///
    /// # Errors
    /// Rejects an unsupported schema version, invalid configuration or malformed state.
    pub fn from_state_dict(
        job_id: impl Into<String>,
        state: serde_json::Value,
    ) -> serde_json::Result<Self> {
        Ok(Self::from_state(job_id, serde_json::from_value(state)?))
    }
}
