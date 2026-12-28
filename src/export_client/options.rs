//! Go history export creation, adapted from durabletask-go/exporthistory/options.go.
//!
//! Use [GoExportOptions] to retain nanosecond timestamps and apply destination
//! defaults at submission. Snapshot reads remain sparse and do not apply defaults.

use super::{
    ExportBackend, ExportError, ExportJobClient, ExportWorker, GO_ZERO, invalid,
    snapshot::{self, GoExportConfiguration, GoExportDestination, GoExportFilter, GoExportFormat},
    unique_id,
};
use crate::{
    export_models::{
        ExportDestination, ExportFormat, ExportFormatKind, ExportJobCreationOptions, ExportMode,
        ExportTime,
    },
    wire::OrchestrationStatus as Status,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value, json};
use std::time::{Duration, SystemTime};

/// Largest lead a worker permits for a batch end time.
pub const MAX_CREATION_CLOCK_SKEW: Duration = Duration::from_secs(300);
/// Status codes selected when no filter is supplied.
pub const TERMINAL_STATUSES: [Status; 3] = [Status::Completed, Status::Failed, Status::Terminated];

/// Whether the Go exporter can select this status.
#[must_use]
pub fn is_terminal_status(status: Status) -> bool {
    TERMINAL_STATUSES.contains(&status)
}

impl ExportError {
    /// Supply a missing validation context without overwriting an existing key.
    #[must_use]
    pub fn with_job_id(mut self, id: &str) -> Self {
        if let Self::Validation { job_id, .. } = &mut self
            && job_id.is_empty()
        {
            id.clone_into(job_id);
        }
        self
    }
}

impl TryFrom<i64> for ExportMode {
    type Error = ExportError;

    fn try_from(code: i64) -> Result<Self, Self::Error> {
        match code {
            1 => Ok(Self::Batch),
            2 => Ok(Self::Continuous),
            _ => Err(invalid("", format!("invalid export mode {code}"))),
        }
    }
}

impl TryFrom<i64> for ExportFormatKind {
    type Error = ExportError;

    fn try_from(code: i64) -> Result<Self, Self::Error> {
        match code {
            0 => Ok(Self::JsonlGzip),
            1 => Ok(Self::Json),
            _ => Err(invalid("", format!("invalid export format kind {code}"))),
        }
    }
}

fn validate_container(container: &str) -> Result<(), ExportError> {
    if container.trim().is_empty() {
        return Err(invalid("", "export destination container is required"));
    }
    if !super::valid_blob_container(container) {
        return Err(invalid(
            "",
            format!(
                "export destination container {container:?} is not a valid Azure Blob container name"
            ),
        ));
    }
    Ok(())
}

pub(super) fn validate_prefix(prefix: &str) -> Result<(), ExportError> {
    let reason = if prefix.len() > 900 {
        "is too long"
    } else if prefix.starts_with('/') {
        "must not start with '/'"
    } else if prefix.contains("//") {
        "must not contain '//'"
    } else if prefix.split('/').any(|s| matches!(s, "." | "..")) {
        "must not contain relative path segments"
    } else if prefix.contains(['\0', '\r', '\n', '\t', '\\']) {
        "contains an unsupported character"
    } else {
        return Ok(());
    };
    Err(invalid("", format!("export destination prefix {reason}")))
}

impl ExportDestination {
    /// Create a validated Go blob destination without accessing storage.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] for invalid container names or prefixes.
    pub fn for_blob(
        container: impl Into<String>,
        prefix: impl Into<String>,
    ) -> Result<Self, ExportError> {
        let container = container.into();
        let prefix = prefix.into();
        validate_container(&container)?;
        validate_prefix(&prefix)?;
        Self::new(container, (!prefix.is_empty()).then_some(prefix))
            .map_err(|e| invalid("", e.to_string()))
    }

    fn validate_blob(&self) -> Result<(), ExportError> {
        validate_container(self.container())?;
        validate_prefix(self.prefix.as_deref().unwrap_or_default())
    }
}

/// Client destination defaults used by [ExportJobClient::create_go].
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct GoExportDefaults {
    container: String,
    prefix: String,
}

impl GoExportDefaults {
    /// An empty container requires a destination on each job.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] for an invalid nonempty container or prefix.
    pub fn new(container: &str, prefix: &str) -> Result<Self, ExportError> {
        let container = container.trim();
        if !container.is_empty() {
            validate_container(container)?;
        }
        validate_prefix(prefix)?;
        Ok(Self {
            container: container.into(),
            prefix: prefix.into(),
        })
    }
}

/// Editable Go job input. Normalize before submission or configuration.
#[derive(Default, Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "Map<String, Value>")]
pub struct GoExportOptions {
    /// A blank key generates a compact UUID during normalization.
    pub job_id: String,
    /// Required for normalization.
    pub mode: Option<ExportMode>,
    /// First completion instant. Continuous jobs default to the supplied clock.
    pub completed_time_from: Option<DateTime<Utc>>,
    /// Required for batches and forbidden for continuous jobs.
    pub completed_time_to: Option<DateTime<Utc>>,
    /// Optional when a client supplies the container.
    pub destination: Option<ExportDestination>,
    /// Defaults to compressed JSON lines.
    pub format: Option<ExportFormat>,
    /// An empty list selects all terminal statuses.
    pub runtime_status: Vec<Status>,
    /// Zero selects 100. Explicit values must be in 1 through 1000.
    pub max_instances_per_batch: i64,
}

fn bound(time: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    time.filter(|t| *t != GO_ZERO)
}

fn instant(time: DateTime<Utc>) -> String {
    let mut text = time.to_rfc3339_opts(SecondsFormat::AutoSi, true);
    if text.contains('.') {
        text.pop();
        text.truncate(text.trim_end_matches('0').len());
        text.push('Z');
    }
    text
}

impl GoExportOptions {
    pub(super) fn from_shared(
        id: &str,
        options: ExportJobCreationOptions,
    ) -> Result<Self, ExportError> {
        if options.max_parallel_exports != 32 {
            return Err(invalid(id, "Go workers fix max_parallel_exports at 32"));
        }
        Ok(Self {
            job_id: id.into(),
            mode: Some(options.mode),
            completed_time_from: Some(options.filter.completed_time_from.utc()),
            completed_time_to: options.filter.completed_time_to.map(ExportTime::utc),
            runtime_status: options.filter.runtime_status.unwrap_or_default(),
            destination: Some(options.destination),
            format: Some(options.format),
            max_instances_per_batch: options.max_instances_per_batch,
        })
    }

    /// Whether the caller omitted all creation settings.
    #[must_use]
    pub fn is_unset(&self) -> bool {
        self.job_id.is_empty()
            && self.mode.is_none()
            && bound(self.completed_time_from).is_none()
            && bound(self.completed_time_to).is_none()
            && self.destination.is_none()
            && self.format.is_none()
            && self.runtime_status.is_empty()
            && self.max_instances_per_batch == 0
    }

    /// Check the input against the client clock without changing it.
    ///
    /// # Errors
    /// Returns the same validation failures as [Self::normalize].
    pub fn validate(&self) -> Result<(), ExportError> {
        self.normalize().map(|_| ())
    }

    /// Resolve defaults and reject batch ends after the client clock.
    ///
    /// # Errors
    /// Returns the same validation failures as [Self::normalize_at].
    pub fn normalize(&self) -> Result<Self, ExportError> {
        self.normalize_at(SystemTime::now().into(), Duration::ZERO)
    }

    /// Apply defaults at a fixed instant. Skew affects only the batch upper bound.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] for an invalid key, mode, completion
    /// window, batch size, status filter, or supplied destination.
    pub fn normalize_at(&self, now: DateTime<Utc>, skew: Duration) -> Result<Self, ExportError> {
        self.clone().normalize_owned(now, skew)
    }

    fn normalize_owned(mut self, now: DateTime<Utc>, skew: Duration) -> Result<Self, ExportError> {
        let job = &mut self;
        if job.job_id.trim().is_empty() {
            job.job_id = unique_id();
        }
        let id = &job.job_id;
        if id.contains('@') {
            return Err(invalid(id, "export job ID must not contain '@'"));
        }
        if id.chars().any(char::is_control) {
            return Err(invalid(
                id,
                "export job ID must not contain control characters",
            ));
        }
        job.completed_time_from = bound(job.completed_time_from);
        job.completed_time_to = bound(job.completed_time_to);
        match job.mode {
            Some(ExportMode::Batch) => {
                let start = job.completed_time_from.ok_or_else(|| {
                    invalid(id, "CompletedTimeFrom is required for Batch export mode")
                })?;
                let end = job.completed_time_to.ok_or_else(|| {
                    invalid(id, "CompletedTimeTo is required for Batch export mode")
                })?;
                if end <= start {
                    return Err(invalid(
                        id,
                        format!(
                            "CompletedTimeTo ({}) must be greater than CompletedTimeFrom ({}) for Batch export mode",
                            instant(end),
                            instant(start)
                        ),
                    ));
                }
                if (end - now)
                    .to_std()
                    .is_ok_and(|ahead| ahead > skew.min(MAX_CREATION_CLOCK_SKEW))
                {
                    return Err(invalid(
                        id,
                        format!(
                            "CompletedTimeTo ({}) cannot be in the future (current time {})",
                            instant(end),
                            instant(now)
                        ),
                    ));
                }
            }
            Some(ExportMode::Continuous) => {
                if job.completed_time_to.is_some() {
                    return Err(invalid(
                        id,
                        "CompletedTimeTo is not allowed for Continuous export mode",
                    ));
                }
                job.completed_time_from.get_or_insert(now);
            }
            None => return Err(invalid(id, "invalid export mode 0")),
        }
        match job.max_instances_per_batch {
            0 => job.max_instances_per_batch = 100,
            1..=1000 => {}
            n => {
                return Err(invalid(
                    id,
                    format!("MaxInstancesPerBatch must be between 1 and 1000, but was {n}"),
                ));
            }
        }
        if job.runtime_status.is_empty() {
            job.runtime_status.extend(TERMINAL_STATUSES);
        } else if let Some(status) = job.runtime_status.iter().find(|&&s| !is_terminal_status(s)) {
            return Err(invalid(
                id,
                format!(
                    "RuntimeStatus accepts terminal orchestration statuses only, got {status:?}"
                ),
            ));
        }
        let format = job.format.get_or_insert_default();
        if format.schema_version.is_empty() {
            format.schema_version = ExportFormat::default().schema_version;
        }
        if let Some(dest) = &job.destination {
            dest.validate_blob().map_err(|e| e.with_job_id(id))?;
        }
        Ok(self)
    }

    /// Convert normalized options to the Go configuration without rereading the clock.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] for a missing or invalid destination.
    /// Call [Self::normalize] or [Self::normalize_at] first to apply job defaults.
    pub fn configuration(&self) -> Result<GoExportConfiguration, ExportError> {
        let job = self;
        let dest = job
            .destination
            .as_ref()
            .ok_or_else(|| invalid(&job.job_id, "export destination is required"))?;
        dest.validate_blob()
            .map_err(|e| e.with_job_id(&job.job_id))?;
        let format = job.format.clone().unwrap_or_default();
        Ok(GoExportConfiguration {
            mode: job.mode,
            filter: Some(GoExportFilter {
                completed_time_from: job.completed_time_from,
                completed_time_to: job.completed_time_to,
                runtime_status: Some(job.runtime_status.iter().copied().map(i32::from).collect()),
            }),
            destination: Some(GoExportDestination {
                container: Some(dest.container().into()),
                prefix: dest.prefix.clone(),
            }),
            format: Some(GoExportFormat {
                kind: Some(format.kind),
                schema_version: Some(format.schema_version),
            }),
            max_parallel_exports: Some(32),
            max_instances_per_batch: Some(job.max_instances_per_batch),
        })
    }
}

impl<B: ExportBackend> ExportJobClient<'_, B> {
    /// Submit a Go job using the handle key and optional client destination defaults.
    ///
    /// # Errors
    /// Rejects Python handles, conflicting keys, invalid options and unresolved
    /// destinations before dispatch. Propagates scheduling and operation failures.
    pub async fn create_go(
        &mut self,
        options: &GoExportOptions,
        defaults: &GoExportDefaults,
    ) -> anyhow::Result<()> {
        let id = self.id();
        if self.worker != ExportWorker::Go {
            return Err(invalid(id, "creation requires a Go worker").into());
        }
        if !options.job_id.is_empty() && options.job_id != id {
            return Err(invalid(id, "creation job ID does not match export job client").into());
        }
        let mut input = options.clone();
        id.clone_into(&mut input.job_id);
        let mut job = input.normalize_owned(SystemTime::now().into(), Duration::ZERO)?;
        let dest = job.destination.as_ref();
        let container = dest.map_or(defaults.container.as_str(), ExportDestination::container);
        if container.is_empty() {
            return Err(invalid(id, "export destination container is required in GoExportDefaults or the job destination").into());
        }
        let prefix = dest
            .and_then(|d| d.prefix.as_deref())
            .filter(|p| !p.is_empty())
            .unwrap_or(&defaults.prefix);
        let prefix = if prefix.is_empty() {
            let label = match job.mode {
                Some(ExportMode::Continuous) => "continuous",
                Some(ExportMode::Batch) => "batch",
                None => return Err(invalid(id, "missing export mode").into()),
            };
            format!("{label}-{id}/")
        } else {
            prefix.to_owned()
        };
        job.destination =
            Some(ExportDestination::for_blob(container, prefix).map_err(|e| e.with_job_id(id))?);
        self.operate("Create", Some(serde_json::to_value(job)?))
            .await?;
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CreationInput {
    job_id: Option<String>,
    mode: Option<i64>,
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_from: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_to: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "snapshot::read_object")]
    destination: Option<GoExportDestination>,
    #[serde(default, deserialize_with = "snapshot::read_object")]
    format: Option<GoExportFormat>,
    runtime_status: Option<Vec<i32>>,
    max_instances_per_batch: Option<i64>,
}

impl TryFrom<Map<String, Value>> for GoExportOptions {
    type Error = ExportError;

    fn try_from(fields: Map<String, Value>) -> Result<Self, Self::Error> {
        let raw: CreationInput = serde_json::from_value(Value::Object(fields))
            .map_err(|e| invalid("", e.to_string()))?;
        let job_id = raw.job_id.unwrap_or_default();
        let mode = raw
            .mode
            .filter(|n| *n != 0)
            .map(ExportMode::try_from)
            .transpose()
            .map_err(|e| e.with_job_id(&job_id))?;
        let destination = raw
            .destination
            .map(|d| {
                ExportDestination::new(d.container.unwrap_or_default(), d.prefix)
                    .map_err(|e| invalid(&job_id, e.to_string()))
            })
            .transpose()?;
        let runtime_status = raw
            .runtime_status
            .unwrap_or_default()
            .into_iter()
            .map(|n| {
                Status::try_from(n)
                    .map_err(|_| invalid(&job_id, format!("unknown orchestration status {n}")))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            job_id,
            mode,
            completed_time_from: bound(raw.completed_time_from),
            completed_time_to: bound(raw.completed_time_to),
            destination,
            format: raw.format.map(|f| ExportFormat {
                kind: f.kind.unwrap_or_default(),
                schema_version: f.schema_version.unwrap_or_default(),
            }),
            runtime_status,
            max_instances_per_batch: raw.max_instances_per_batch.unwrap_or_default(),
        })
    }
}

fn window(start: Option<DateTime<Utc>>, end: Option<DateTime<Utc>>) -> Value {
    json!({
        "CompletedTimeFrom": instant(start.unwrap_or(GO_ZERO)),
        "CompletedTimeTo": bound(end).map(instant),
    })
}

impl Serialize for GoExportFilter {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut wire = window(self.completed_time_from, self.completed_time_to);
        if let Some(codes) = &self.runtime_status
            && !codes.is_empty()
        {
            wire["RuntimeStatus"] = json!(codes);
        }
        wire.serialize(serializer)
    }
}

impl Serialize for GoExportOptions {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut wire = window(self.completed_time_from, self.completed_time_to);
        wire["JobId"] = json!(self.job_id);
        wire["Mode"] = json!(match self.mode {
            None => 0,
            Some(ExportMode::Batch) => 1,
            Some(ExportMode::Continuous) => 2,
        });
        wire["MaxInstancesPerBatch"] = json!(self.max_instances_per_batch);
        if !self.runtime_status.is_empty() {
            wire["RuntimeStatus"] = self
                .runtime_status
                .iter()
                .copied()
                .map(i32::from)
                .map(Value::from)
                .collect();
        }
        if let Some(dest) = &self.destination {
            wire["Destination"] = json!({"Container": dest.container()});
            if let Some(prefix) = dest.prefix.as_deref().filter(|p| !p.is_empty()) {
                wire["Destination"]["Prefix"] = json!(prefix);
            }
        }
        if let Some(format) = &self.format {
            let kind = match format.kind {
                ExportFormatKind::JsonlGzip => "Jsonl",
                ExportFormatKind::Json => "Json",
            };
            wire["Format"] = json!({"Kind":kind, "SchemaVersion":format.schema_version});
        }
        wire.serialize(serializer)
    }
}
