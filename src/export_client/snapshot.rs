//! Read views for sparse Go and validated Python export jobs.
//!
//! A Go worker can persist a job before it has a usable configuration. These
//! snapshots preserve optional fields and cannot be submitted as creation options.
//! Adapted from Microsoft durabletask-go/exporthistory/models.go.
use crate::export_models::{
    ExportCheckpoint, ExportFailure, ExportFormatKind, ExportJobConfiguration,
    ExportJobDescription, ExportJobStatus, ExportMode,
};
use chrono::{DateTime, Utc};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeOwned, Error as _},
};
use serde_json::{Map, Value};

/// A job as observed on the selected worker protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExportJobSnapshot {
    /// The requested job key, or the entity key for a list entry.
    pub job_id: String,
    /// Pending is a nonterminal Go state.
    pub status: ExportJobStatus,
    /// Absent if Go did not persist a creation time.
    pub created_at: Option<DateTime<Utc>>,
    /// Absent if Go did not persist a modification time.
    pub last_modified_at: Option<DateTime<Utc>>,
    /// The worker's configuration, if present.
    pub config: Option<ExportConfigSnapshot>,
    /// The reported driver ID. Never used as a cleanup target.
    pub orchestrator_instance_id: Option<String>,
    /// Cumulative number of scanned instances.
    pub scanned_instances: i64,
    /// Cumulative number of successful exports.
    pub exported_instances: i64,
    /// Failure count reported by Python. Go does not expose this counter.
    pub failed_instances: Option<i64>,
    /// Most recent error recorded by the worker.
    pub last_error: Option<String>,
    /// Go may have no checkpoint yet.
    pub checkpoint: Option<ExportCheckpoint>,
    /// Last checkpoint time if recorded.
    pub last_checkpoint_time: Option<DateTime<Utc>>,
    /// Per-instance failures reported by Python.
    pub failures: Vec<ExportFailure>,
}

/// Configuration as read from an export entity.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExportConfigSnapshot {
    /// Persisted Go fields, including partial settings and explicit zero values.
    Go(GoExportConfiguration),
    /// Python's validated configuration.
    Python(ExportJobConfiguration),
}

impl ExportConfigSnapshot {
    /// Read the mode if the worker assigned one.
    #[must_use]
    pub fn mode(&self) -> Option<ExportMode> {
        match self {
            Self::Go(config) => config.mode,
            Self::Python(config) => Some(config.options().mode),
        }
    }
}

impl From<ExportJobDescription> for ExportJobSnapshot {
    fn from(job: ExportJobDescription) -> Self {
        Self {
            job_id: job.job_id,
            status: job.status,
            created_at: Some(job.created_at.utc()),
            last_modified_at: Some(job.last_modified_at.utc()),
            config: Some(ExportConfigSnapshot::Python(job.config)),
            orchestrator_instance_id: job.orchestrator_instance_id,
            scanned_instances: job.scanned_instances,
            exported_instances: job.exported_instances,
            failed_instances: Some(job.failed_instances),
            last_error: job.last_error,
            checkpoint: Some(job.checkpoint),
            last_checkpoint_time: job.last_checkpoint_time.map(|t| t.utc()),
            failures: job.failures,
        }
    }
}

/// Stored Go settings. Reading a row never fills in client creation defaults.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
pub struct GoExportConfiguration {
    /// Zero or omitted mode means the worker has not assigned a mode.
    #[serde(default, deserialize_with = "read_mode")]
    pub mode: Option<ExportMode>,
    /// Stored completion window and status codes.
    #[serde(default, deserialize_with = "read_object")]
    pub filter: Option<GoExportFilter>,
    /// Stored object destination.
    #[serde(default, deserialize_with = "read_object")]
    pub destination: Option<GoExportDestination>,
    /// Stored file format.
    #[serde(default, deserialize_with = "read_object")]
    pub format: Option<GoExportFormat>,
    /// Reported parallelism, which can be zero in a partial row.
    pub max_parallel_exports: Option<i64>,
    /// Reported batch bound, which can be zero in a partial row.
    pub max_instances_per_batch: Option<i64>,
}

/// Stored completion times preserve nanoseconds and explicitly encoded zero times.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
pub struct GoExportFilter {
    /// Lower bound as stored.
    #[serde(default, deserialize_with = "read_time")]
    pub completed_time_from: Option<DateTime<Utc>>,
    /// Upper bound if stored.
    #[serde(default, deserialize_with = "read_time")]
    pub completed_time_to: Option<DateTime<Utc>>,
    /// Raw protobuf status codes, without a default filter.
    pub runtime_status: Option<Vec<i32>>,
}

/// Destination as reported by a Go job, without storage access.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
pub struct GoExportDestination {
    /// Stored container name, which can be empty.
    pub container: Option<String>,
    /// Stored prefix without derivation from the job ID.
    pub prefix: Option<String>,
}

/// Encoding as reported by a Go job.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
pub struct GoExportFormat {
    /// Recognized numeric or named format.
    #[serde(default, deserialize_with = "read_kind")]
    pub kind: Option<ExportFormatKind>,
    /// Output schema version.
    pub schema_version: Option<String>,
}

// Serde also accepts positional arrays for derived structs. A Go entity
// persists objects, so require named fields even for partially populated rows.
pub(super) fn read_object<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::<Map<String, Value>>::deserialize(d)?
        .map(|fields| serde_json::from_value(Value::Object(fields)).map_err(D::Error::custom))
        .transpose()
}

pub(super) fn read_time<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<DateTime<Utc>>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|raw| {
            DateTime::parse_from_rfc3339(&raw)
                .map(|t| t.with_timezone(&Utc))
                .map_err(D::Error::custom)
        })
        .transpose()
}

fn read_mode<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ExportMode>, D::Error> {
    match Option::<i64>::deserialize(d)? {
        None | Some(0) => Ok(None),
        Some(1) => Ok(Some(ExportMode::Batch)),
        Some(2) => Ok(Some(ExportMode::Continuous)),
        Some(_) => Err(D::Error::custom("unknown Go export mode")),
    }
}

fn read_kind<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ExportFormatKind>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Kind {
        Code(i64),
        Name(String),
    }
    match Kind::deserialize(d)? {
        Kind::Code(n) => ExportFormatKind::try_from(n)
            .map(Some)
            .map_err(D::Error::custom),
        Kind::Name(name) if name.eq_ignore_ascii_case("jsonl") => {
            Ok(Some(ExportFormatKind::JsonlGzip))
        }
        Kind::Name(name) if name.eq_ignore_ascii_case("json") => Ok(Some(ExportFormatKind::Json)),
        _ => Err(D::Error::custom("unknown Go export format")),
    }
}

#[derive(Deserialize)]
struct GoCheckpoint {
    #[serde(rename = "LastInstanceKey")]
    key: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct GoState {
    #[serde(alias = "status")]
    status: Option<i64>,
    #[serde(alias = "config")]
    #[serde(default, deserialize_with = "read_object")]
    config: Option<GoExportConfiguration>,
    #[serde(default, deserialize_with = "read_object")]
    checkpoint: Option<GoCheckpoint>,
    #[serde(default, deserialize_with = "read_time")]
    created_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "read_time")]
    last_modified_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "read_time")]
    last_checkpoint_time: Option<DateTime<Utc>>,
    last_error: Option<String>,
    scanned_instances: Option<i64>,
    exported_instances: Option<i64>,
    orchestrator_instance_id: Option<String>,
    // Validate the wire type but keep the generation fence private, as Go does.
    #[serde(rename = "RunToken")]
    _run_token: Option<String>,
}

pub(super) fn go_state(id: &str, raw: &str) -> serde_json::Result<ExportJobSnapshot> {
    if !raw.trim_start().starts_with('{') {
        return Err(serde_json::Error::custom("expected a Go export job object"));
    }
    let state: GoState = serde_json::from_str(raw)?;
    let status = match state.status.unwrap_or_default() {
        0 => ExportJobStatus::Pending,
        1 => ExportJobStatus::Active,
        2 => ExportJobStatus::Failed,
        3 => ExportJobStatus::Completed,
        _ => return Err(serde_json::Error::custom("unknown Go export job status")),
    };
    Ok(ExportJobSnapshot {
        job_id: id.into(),
        status,
        created_at: state.created_at,
        last_modified_at: state.last_modified_at,
        config: state.config.map(ExportConfigSnapshot::Go),
        orchestrator_instance_id: state.orchestrator_instance_id,
        scanned_instances: state.scanned_instances.unwrap_or_default(),
        exported_instances: state.exported_instances.unwrap_or_default(),
        failed_instances: None,
        last_error: state.last_error,
        checkpoint: state.checkpoint.map(|c| ExportCheckpoint {
            last_instance_key: c.key,
        }),
        last_checkpoint_time: state.last_checkpoint_time,
        failures: Vec::new(),
    })
}
