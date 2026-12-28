//! Go export history delivery contracts for schedulers and offline replay.
//!
//! Adapted from Microsoft durabletask-go/exporthistory/{models,client,errors,entity}.go.
//! These payloads include generation tokens. Use the client snapshot for user-facing reads.

use crate::{
    EntityId,
    export_client::{ExportBackend, ExportError, snapshot::GoExportConfiguration},
    export_models::{ExportFormatKind, ExportJobStatus, ExportMode},
    retry_policy::RetryPolicy,
    wire::{OrchestrationState, TaskFailureDetails},
};
use chrono::{DateTime, SecondsFormat, Utc};
use prost_types::value::Kind;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _, ser::Error as _};
use serde_json::{Value, json};
use std::{fmt, time::Duration};

/// Registered name before entity ID normalization.
pub const ENTITY_NAME: &str = "ExportJob";
/// Prefix of the reserved orchestration instance for each new generation.
pub const DRIVER_PREFIX: &str = "ExportJob-";

/// Construct the entity address used by Go export jobs.
///
/// # Errors
/// Returns [ExportError::Validation] for an unusable key.
pub fn entity_id(key: &str) -> Result<EntityId, ExportError> {
    if key.trim().is_empty() || key.contains('@') || key.chars().any(char::is_control) {
        return Err(ExportError::Validation {
            job_id: key.into(),
            message: "invalid export job ID".into(),
        });
    }
    EntityId::new(ENTITY_NAME, key).map_err(|e| ExportError::Validation {
        job_id: key.into(),
        message: e.to_string(),
    })
}

/// Retry settings for a listing or export activity, including the initial attempt.
#[must_use]
pub fn activity_retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        initial_retry_interval_ns: 15_000_000_000,
        backoff_coefficient: 2.0,
        max_retry_interval_ns: 60_000_000_000,
        ..Default::default()
    }
}

/// Numeric mode retained for diagnostics when a newer worker sends an unknown value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModeCode(pub i64);
impl ModeCode {
    /// Resolve a recognized job mode.
    #[must_use]
    pub fn known(self) -> Option<ExportMode> {
        ExportMode::try_from(self.0).ok()
    }
}
impl From<ExportMode> for ModeCode {
    fn from(mode: ExportMode) -> Self {
        Self(match mode {
            ExportMode::Batch => 1,
            ExportMode::Continuous => 2,
        })
    }
}
impl fmt::Display for ModeCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.known() {
            Some(ExportMode::Batch) => f.write_str("Batch"),
            Some(ExportMode::Continuous) => f.write_str("Continuous"),
            None => write!(f, "ExportMode({})", self.0),
        }
    }
}

/// Numeric lifecycle status retained across storage and failure frames.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StatusCode(pub i64);
impl StatusCode {
    /// Resolve a recognized lifecycle state.
    #[must_use]
    pub fn known(self) -> Option<ExportJobStatus> {
        match self.0 {
            0 => Some(ExportJobStatus::Pending),
            1 => Some(ExportJobStatus::Active),
            2 => Some(ExportJobStatus::Failed),
            3 => Some(ExportJobStatus::Completed),
            _ => None,
        }
    }
}
impl From<ExportJobStatus> for StatusCode {
    fn from(value: ExportJobStatus) -> Self {
        Self(match value {
            ExportJobStatus::Pending => 0,
            ExportJobStatus::Active => 1,
            ExportJobStatus::Failed => 2,
            ExportJobStatus::Completed => 3,
        })
    }
}
impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.known() {
            Some(ExportJobStatus::Pending) => f.write_str("Pending"),
            Some(ExportJobStatus::Active) => f.write_str("Active"),
            Some(ExportJobStatus::Failed) => f.write_str("Failed"),
            Some(ExportJobStatus::Completed) => f.write_str("Completed"),
            None => write!(f, "ExportJobStatus({})", self.0),
        }
    }
}

/// Format ordinal from a converter. Only supported formats may cross the JSON boundary.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FormatCode(pub i64);
impl From<ExportFormatKind> for FormatCode {
    fn from(kind: ExportFormatKind) -> Self {
        Self(match kind {
            ExportFormatKind::JsonlGzip => 0,
            ExportFormatKind::Json => 1,
        })
    }
}
impl FormatCode {
    /// Legacy object-name fallback for an unknown converter code is compressed JSON lines.
    #[must_use]
    pub fn file_extension(self) -> &'static str {
        if self.0 == 1 { "json" } else { "jsonl.gz" }
    }
    /// Compressed JSON lines are stored as opaque gzip objects.
    #[must_use]
    pub fn content_type(self) -> &'static str {
        if self.0 == 1 {
            "application/json"
        } else {
            "application/gzip"
        }
    }
}
impl Serialize for FormatCode {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(
            match ExportFormatKind::try_from(self.0).map_err(S::Error::custom)? {
                ExportFormatKind::Json => "Json",
                ExportFormatKind::JsonlGzip => "Jsonl",
            },
        )
    }
}
impl<'de> Deserialize<'de> for FormatCode {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Code(i64),
            Name(String),
        }
        match Raw::deserialize(d)? {
            Raw::Code(n) => ExportFormatKind::try_from(n)
                .map(Self::from)
                .map_err(D::Error::custom),
            Raw::Name(name) if name.eq_ignore_ascii_case("jsonl") => Ok(Self(0)),
            Raw::Name(name) if name.eq_ignore_ascii_case("json") => Ok(Self(1)),
            Raw::Name(name) => Err(D::Error::custom(format!(
                "invalid export format kind {name:?}"
            ))),
        }
    }
}

/// Canonical operations accepted by the Go export entity.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Operation {
    /// Reserve a new generation.
    Create,
    /// Read the current generation.
    Get,
    /// Start its driver.
    Run,
    /// Persist one page of progress.
    CommitCheckpoint,
    /// Complete a batch.
    MarkAsCompleted,
    /// Record a terminal failure.
    MarkAsFailed,
    /// Remove the entity and return the captured driver ID.
    Delete,
}
impl Operation {
    /// Operation name sent to the scheduler.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "Create",
            Self::Get => "Get",
            Self::Run => "Run",
            Self::CommitCheckpoint => "CommitCheckpoint",
            Self::MarkAsCompleted => "MarkAsCompleted",
            Self::MarkAsFailed => "MarkAsFailed",
            Self::Delete => "Delete",
        }
    }
}

/// Input of the export operation orchestration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct OperationRequest {
    /// Target job address.
    pub entity_id: EntityId,
    /// Mutation or query.
    pub operation_name: Operation,
    /// Absent for operations without input.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}

/// Driver input preserved through continue-as-new.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct RunRequest {
    /// Entity owning the run.
    pub job_entity_id: EntityId,
    /// Number of cycles processed in this execution.
    #[serde(default)]
    pub processed_cycles: u32,
    /// Generation assigned by Create.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_token: String,
    /// A resumed execution tolerates a deleted job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub continued_execution: bool,
}

/// Cursor in the terminal instance listing.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Checkpoint {
    /// Last instance key from the previous page.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_instance_key: String,
}

/// Result delivered by the terminal instance listing activity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct InstancePage {
    /// Instances selected for export in listing order.
    pub instance_ids: Vec<String>,
    /// Cursor to commit after successful publication.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_checkpoint: Option<Checkpoint>,
}

fn instant(time: &DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}
fn write_time<S: Serializer>(time: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&instant(time))
}
fn read_time<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
    String::deserialize(d)?.parse().map_err(D::Error::custom)
}

/// Failure reported for a single instance, with Go timestamp precision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct DeliveryFailure {
    /// Instance that could not be exported.
    pub instance_id: String,
    /// Cause of the final failure.
    pub reason: String,
    /// Number of attempts made.
    pub attempt_count: i64,
    /// UTC time of the last attempt.
    #[serde(serialize_with = "write_time", deserialize_with = "read_time")]
    pub last_attempt: DateTime<Utc>,
}

/// Format at most ten failure details and count additional failures.
#[must_use]
pub fn summarize_failures(failures: &[DeliveryFailure]) -> String {
    if failures.is_empty() {
        return "no failure details available".into();
    }
    let mut summary = failures
        .iter()
        .take(10)
        .map(|f| format!("InstanceId: {}, Reason: {}", f.instance_id, f.reason))
        .collect::<Vec<_>>()
        .join("; ");
    if failures.len() > 10 {
        summary.push_str(&format!(" ... and {} more failures", failures.len() - 10));
    }
    summary
}

/// A page commit can record progress even when a failed batch retains its prior cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CommitCheckpoint {
    /// Number of scanned instances on this page.
    pub scanned_instances: i64,
    /// Number of successful exports on this page.
    pub exported_instances: i64,
    /// Omit on a failed page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<Checkpoint>,
    /// Final per-instance failures.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<DeliveryFailure>,
    /// Generation that owns the page.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_token: String,
}

/// Generation-scoped failure mutation. Only JSON objects are accepted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", try_from = "serde_json::Map<String,Value>")]
pub struct MarkAsFailed {
    /// Generation that failed.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_token: String,
    /// Optional reason stored as the last error.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}
impl TryFrom<serde_json::Map<String, Value>> for MarkAsFailed {
    type Error = serde_json::Error;
    fn try_from(mut map: serde_json::Map<String, Value>) -> Result<Self, Self::Error> {
        let mut field = |name: &str| {
            serde_json::from_value::<Option<String>>(map.remove(name).unwrap_or_default())
                .map(Option::unwrap_or_default)
        };
        Ok(Self {
            run_token: field("RunToken")?,
            error: field("Error")?,
        })
    }
}

fn write_config<S: Serializer>(
    config: &Option<GoExportConfiguration>,
    s: S,
) -> Result<S::Ok, S::Error> {
    let Some(config) = config else {
        return s.serialize_none();
    };
    let mut value = json!({});
    if let Some(mode) = config.mode {
        value["Mode"] = json!(ModeCode::from(mode));
    }
    if let Some(filter) = &config.filter {
        value["Filter"] = json!(filter);
    }
    if let Some(destination) = &config.destination {
        let mut dest = json!({});
        if let Some(name) = &destination.container {
            dest["Container"] = json!(name);
        }
        if let Some(prefix) = &destination.prefix {
            dest["Prefix"] = json!(prefix);
        }
        value["Destination"] = dest;
    }
    if let Some(format) = &config.format {
        let mut output = json!({});
        if let Some(kind) = format.kind {
            output["Kind"] = json!(FormatCode::from(kind));
        }
        if let Some(version) = &format.schema_version {
            output["SchemaVersion"] = json!(version);
        }
        value["Format"] = output;
    }
    if let Some(n) = config.max_parallel_exports {
        value["MaxParallelExports"] = json!(n);
    }
    if let Some(n) = config.max_instances_per_batch {
        value["MaxInstancesPerBatch"] = json!(n);
    }
    value.serialize(s)
}

mod optional_time {
    use super::*;
    pub fn serialize<S: Serializer>(time: &Option<DateTime<Utc>>, s: S) -> Result<S::Ok, S::Error> {
        time.as_ref().map(instant).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<DateTime<Utc>>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|t| t.parse().map_err(D::Error::custom))
            .transpose()
    }
}

/// Persisted Go entity state, including the generation omitted from client snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct JobState {
    /// Lifecycle status, initially pending.
    pub status: StatusCode,
    /// Durable job settings.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "write_config"
    )]
    pub config: Option<GoExportConfiguration>,
    /// Last committed cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<Checkpoint>,
    /// Creation instant of the job.
    #[serde(with = "optional_time", skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    /// Most recent entity write.
    #[serde(with = "optional_time", skip_serializing_if = "Option::is_none")]
    pub last_modified_at: Option<DateTime<Utc>>,
    /// Most recent page commit.
    #[serde(with = "optional_time", skip_serializing_if = "Option::is_none")]
    pub last_checkpoint_time: Option<DateTime<Utc>>,
    /// Error recorded by the job.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_error: String,
    /// Scan count, including retries.
    pub scanned_instances: i64,
    /// Successful exports, including repeated executions.
    pub exported_instances: i64,
    /// Driver reserved when the generation was created.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub orchestrator_instance_id: String,
    /// A matching nonempty generation is required for mutations.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_token: String,
}

const INVALID: &str = "ExportJobClientValidationException";
const MISSING: &str = "ExportJobNotFoundException";
const TRANSITION: &str = "ExportJobInvalidTransitionException";
const FAILED: &str = "ExportJobOperationFailed";

/// Encode a client error as a cross-language Durable Task failure.
#[must_use]
pub fn failure_details(error: &ExportError) -> TaskFailureDetails {
    let mut frame = TaskFailureDetails::default();
    match error {
        ExportError::Validation { job_id, message } => {
            frame.error_type = INVALID.into();
            frame.error_message = if job_id.is_empty() {
                format!("export job validation failed: {message}")
            } else {
                format!("validation failed for export job {job_id:?}: {message}")
            };
            frame
                .properties
                .insert("jobId".into(), job_id.clone().into());
            frame
                .properties
                .insert("message".into(), message.clone().into());
        }
        ExportError::NotFound(id) => {
            frame.error_type = MISSING.into();
            frame.error_message = format!("export history job with ID {id:?} was not found");
            frame.properties.insert("jobId".into(), id.clone().into());
        }
        ExportError::InvalidTransition {
            job_id,
            operation,
            from,
            to,
        } => {
            frame.error_type = TRANSITION.into();
            frame
                .properties
                .insert("jobId".into(), job_id.clone().into());
            frame
                .properties
                .insert("operation".into(), operation.clone().into());
            let mut label = |key: &str, status: Option<ExportJobStatus>| {
                let Some(status) = status else {
                    return "Unknown".to_owned();
                };
                let code = StatusCode::from(status);
                frame.properties.insert(key.into(), (code.0 as f64).into());
                code.to_string()
            };
            let source = label("from", *from);
            let target = label("to", *to);
            frame.error_message = format!(
                "invalid state transition attempted for export job {job_id:?}: cannot transition from {source} to {target} during {operation} operation"
            );
        }
        ExportError::Operation {
            job_id,
            operation,
            runtime_status,
            failure_details,
        } => {
            frame.error_type = FAILED.into();
            let message = failure_details
                .as_ref()
                .map(|cause| cause.error_message.as_str())
                .unwrap_or_default();
            frame.error_message = if message.is_empty() {
                format!(
                    "export job {job_id:?} operation {operation} failed with status {runtime_status}"
                )
            } else {
                format!("export job {job_id:?} operation {operation} failed: {message}")
            };
            frame.inner_failure.clone_from(failure_details);
        }
        ExportError::TimedOut(_) => {
            frame.error_type = "TimeoutException".into();
            frame.error_message = error.to_string();
        }
    }
    frame
}

/// Find an exact or namespace-qualified export error in the cause chain.
#[must_use]
pub fn find_failure<'a>(
    root: Option<&'a TaskFailureDetails>,
    name: &str,
) -> Option<&'a TaskFailureDetails> {
    std::iter::successors(root, |f| f.inner_failure.as_deref()).find(|f| f.is_error_type(name))
}

/// Read a nonempty protobuf string with the operation's fallback value.
#[must_use]
pub fn string_property<'a>(
    frame: Option<&'a TaskFailureDetails>,
    key: &str,
    fallback: &'a str,
) -> &'a str {
    match frame
        .and_then(|f| f.properties.get(key))
        .and_then(|v| v.kind.as_ref())
    {
        Some(Kind::StringValue(s)) if !s.is_empty() => s,
        _ => fallback,
    }
}

/// Read a numeric protobuf property as a Go integer, defaulting to zero.
#[must_use]
pub fn integer_property(frame: Option<&TaskFailureDetails>, key: &str) -> i64 {
    match frame
        .and_then(|f| f.properties.get(key))
        .and_then(|v| v.kind.as_ref())
    {
        Some(Kind::NumberValue(n)) if n.is_finite() => *n as i64,
        _ => 0,
    }
}

/// Recover the specific failure of an unsuccessful or missing operation completion.
///
/// Transition errors have precedence over missing jobs and validation errors.
/// An unrecognized error retains its original protobuf cause chain.
#[must_use]
pub fn operation_failure(
    id: &str,
    operation: &str,
    state: Option<OrchestrationState>,
) -> ExportError {
    let state = state.unwrap_or_default();
    let root = state.failure_details.as_ref();
    if let Some(frame) = find_failure(root, TRANSITION) {
        let code = |key| StatusCode(integer_property(Some(frame), key)).known();
        return ExportError::InvalidTransition {
            job_id: string_property(Some(frame), "jobId", id).into(),
            operation: string_property(Some(frame), "operation", operation).into(),
            from: code("from"),
            to: code("to"),
        };
    }
    if let Some(frame) = find_failure(root, MISSING) {
        return ExportError::NotFound(string_property(Some(frame), "jobId", id).into());
    }
    if let Some(frame) = find_failure(root, INVALID) {
        return ExportError::Validation {
            job_id: string_property(Some(frame), "jobId", id).into(),
            message: string_property(Some(frame), "message", &frame.error_message).into(),
        };
    }
    ExportError::Operation {
        job_id: id.into(),
        operation: operation.into(),
        runtime_status: state.orchestration_status,
        failure_details: state.failure_details.map(Box::new),
    }
}

/// Driver captured from a successful delete for retry after job recreation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedGeneration(String);
impl RemovedGeneration {
    /// Decode a trusted Delete completion. An empty string means no driver existed.
    /// The ID shape check cannot authenticate untrusted input or prove deletion.
    ///
    /// # Errors
    /// Rejects invalid JSON, a foreign key and a malformed generation suffix.
    pub fn from_output(job_id: &str, output: &str) -> anyhow::Result<Option<Self>> {
        entity_id(job_id)?;
        let driver: String = serde_json::from_str(output)?;
        if driver.is_empty() {
            return Ok(None);
        }
        let prefix = format!("{DRIVER_PREFIX}{job_id}-");
        anyhow::ensure!(
            driver
                .strip_prefix(&prefix)
                .is_some_and(|token| token.len() == 32
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))),
            "unexpected export generation ID"
        );
        Ok(Some(Self(driver)))
    }

    /// Retry management cleanup of the captured generation without deleting the job again.
    ///
    /// # Errors
    /// Propagates termination, wait and purge errors except an already missing driver.
    pub async fn cleanup(
        &self,
        backend: &mut impl ExportBackend,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let result = async {
            backend
                .terminate_export(&self.0, Some(json!("Export job deleted")))
                .await?;
            backend.wait_export(&self.0, timeout).await?;
            backend.purge_export(&self.0).await
        }
        .await;
        match result {
            Err(e)
                if e.downcast_ref::<tonic::Status>()
                    .is_some_and(|s| s.code() == tonic::Code::NotFound) =>
            {
                Ok(())
            }
            other => other,
        }
    }
}

// Offline authorization for application-provided archive transports. Adapted
// from durabletask-go/exporthistory/storage.go. The SDK owns no credentials.
use crate::{
    blob_options::{BlobOptions, BlobPolicy, BlobTarget},
    export_client::storage::{ExportObject, ExportSink, ExportUpload, validate_blob_name},
    export_models::ExportDestination,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
};
use tonic::codegen::http::Uri;

/// Check a public account URL before handing it to the account policy.
/// Plain HTTP requires an explicit opt-in and a loopback host.
#[must_use]
pub fn safe_account_url(raw: Option<&str>, allow_insecure_http: bool) -> bool {
    let Some(raw) = raw else { return false };
    if raw.contains(['?', '#', '\\']) {
        return false;
    }
    let Ok(uri) = raw.parse::<Uri>() else {
        return false;
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    if authority.as_str().contains('@') || authority.host().is_empty() {
        return false;
    }
    match uri.scheme_str() {
        Some("https") => true,
        Some("http") if allow_insecure_http => {
            let host = authority.host();
            let address = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            host.eq_ignore_ascii_case("localhost")
                || address.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }
        _ => false,
    }
}

/// Borrowed archive routing settings. No secret is retained in the resolved policy.
#[derive(Default)]
pub struct ArchiveOptions<'a> {
    /// Required primary container.
    pub container: &'a str,
    /// Connection string supplied by the application, exclusive with account URL.
    pub connection_string: &'a str,
    /// Public, credential-free account URL for token authentication.
    pub account_url: &'a str,
    /// Whether the application transport supplies a token credential.
    pub token_credential: bool,
    /// Additional containers permitted at the same account.
    pub allowed_containers: &'a [&'a str],
    /// Permit any syntactically valid container at this account.
    pub allow_any_container: bool,
    /// Permit plaintext transport to loopback emulators only.
    pub allow_insecure_http: bool,
}

/// Application transport for staging authorized writes. Configure authentication
/// for the supplied target and preserve the exact object name and headers.
pub trait BlobStager: Send {
    /// Ensure that the authorized container exists. Return a classified error.
    ///
    /// # Errors
    /// Report a sanitized [ContainerError] when creation was unsuccessful.
    fn create_container(
        &mut self,
        target: &BlobTarget,
    ) -> impl Future<Output = Result<(), ContainerError>> + Send;

    /// Wait before retrying a container currently being deleted.
    fn wait_retry(&mut self, delay: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(delay)
    }

    /// Unpublished staging handle.
    type Upload<'a>: ExportUpload
    where
        Self: 'a;
    /// Open one upload after account and container authorization.
    ///
    /// # Errors
    /// Return a sanitized error when staging cannot start. Report [ContainerError::NotFound]
    /// during staging, writing or commit if the container was deleted.
    fn stage(
        &mut self,
        target: BlobTarget,
        headers: BTreeMap<String, String>,
    ) -> impl Future<Output = anyhow::Result<Self::Upload<'_>>> + Send;
}

/// An account-bound [ExportSink] that authorizes every object before staging.
/// Clones share the per-container initialization cache and must use the same account.
#[derive(Clone)]
pub struct ArchiveSink<B> {
    initializations: Initializations,
    policy: BlobPolicy,
    primary: String,
    allowed: BTreeSet<String>,
    any: bool,
    backend: B,
}

fn invalid_archive(message: &str) -> ExportError {
    ExportError::Validation {
        job_id: String::new(),
        message: message.into(),
    }
}

impl<B: BlobStager> ArchiveSink<B> {
    /// Validate archive routing without contacting Azure or retaining credentials.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] for ambiguous authentication, invalid
    /// endpoints, invalid default containers and malformed allow lists.
    pub fn new(settings: ArchiveOptions<'_>, backend: B) -> Result<Self, ExportError> {
        let name = settings.container;
        if name.trim().is_empty() {
            return Err(invalid_archive("azure blob container name is required"));
        }
        ExportDestination::for_blob(name, "")
            .map_err(|_| invalid_archive("azure blob container name is not valid"))?;
        let connection = settings.connection_string;
        let account = settings.account_url;
        if connection.is_empty() == account.is_empty() {
            return Err(invalid_archive(
                "exactly one of connection string or account URL is required",
            ));
        }
        let mut options = if connection.is_empty() {
            if !settings.token_credential {
                return Err(invalid_archive(
                    "azure blob account URL requires a token credential",
                ));
            }
            if !safe_account_url(Some(account), settings.allow_insecure_http) {
                return Err(invalid_archive("invalid Azure Blob account URL"));
            }
            let mut opts = BlobOptions::identity(account);
            opts.allow_insecure_http = settings.allow_insecure_http;
            opts
        } else {
            if settings.token_credential {
                return Err(invalid_archive(
                    "connection string and token credential cannot be combined",
                ));
            }
            // Only an explicit loopback BlobEndpoint can opt in to HTTP. The
            // shared parser rejects ambiguous or repeated fields independently.
            let endpoint = connection
                .split(';')
                .filter_map(|field| field.trim().split_once('='))
                .find_map(|(key, value)| {
                    key.trim()
                        .eq_ignore_ascii_case("BlobEndpoint")
                        .then_some(value)
                });
            let mut opts = BlobOptions::connection_string(connection);
            opts.allow_insecure_http =
                settings.allow_insecure_http && safe_account_url(endpoint, true);
            opts
        };
        options.container = name;
        options.allow_all_containers =
            settings.allow_any_container || !settings.allowed_containers.is_empty();
        let policy = BlobPolicy::new(options)
            .map_err(|_| invalid_archive("Azure Blob service URL is not allowed"))?;
        let mut allowed = BTreeSet::new();
        for extra in settings.allowed_containers {
            let extra = extra.trim();
            ExportDestination::for_blob(extra, "")
                .map_err(|_| invalid_archive("allowed azure blob container name is not valid"))?;
            allowed.insert(extra.to_owned());
        }
        Ok(Self {
            policy,
            initializations: Default::default(),
            primary: name.into(),
            allowed,
            any: settings.allow_any_container,
            backend,
        })
    }

    /// Primary container to use in client defaults.
    #[must_use]
    pub fn default_container(&self) -> &str {
        &self.primary
    }

    /// Recover the caller's staging transport.
    pub fn into_inner(self) -> B {
        self.backend
    }
}

impl<B: BlobStager> ExportSink for ArchiveSink<B> {
    type Upload<'a>
        = ArchiveUpload<B::Upload<'a>>
    where
        Self: 'a;
    async fn begin(&mut self, object: ExportObject) -> anyhow::Result<Self::Upload<'_>> {
        ExportDestination::for_blob(&object.container, "")?;
        if !self.any
            && object.container != self.primary
            && !self.allowed.contains(&object.container)
        {
            return Err(invalid_archive(
                "export destination container is not allowed by this worker",
            )
            .into());
        }
        validate_blob_name(&object.name)?;
        let target = self
            .policy
            .authorize(&format!("blob:v1:{}:{}", object.container, object.name))
            .map_err(|_| invalid_archive("invalid archive destination"))?;
        let mut headers =
            BTreeMap::from([("Content-Type".to_owned(), object.content_type.to_owned())]);
        for (key, value) in object.azure_metadata() {
            if !value.bytes().all(|b| b.is_ascii_graphic() || b == b' ') {
                return Err(invalid_archive("invalid archive metadata").into());
            }
            headers.insert(format!("x-ms-meta-{key}"), value);
        }
        let reservation =
            Reservation::acquire(&self.initializations, &target, &mut self.backend).await?;
        let upload = reservation
            .observe(self.backend.stage(target, headers).await)
            .await?;
        Ok(ArchiveUpload {
            reservation,
            upload,
        })
    }
}

/// Describe an existing history stream for publication through an [ExportSink].
/// The sink authorizes the destination when the upload begins.
#[must_use]
pub fn archive_object(
    container: &str,
    name: &str,
    instance_id: &str,
    execution_id: &str,
    schema_version: &str,
    kind: ExportFormatKind,
) -> ExportObject {
    ExportObject {
        container: container.into(),
        name: name.into(),
        instance_id: instance_id.into(),
        execution_id: execution_id.into(),
        schema_version: schema_version.into(),
        content_type: FormatCode::from(kind).content_type(),
    }
}

use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};

/// Storage classifications used for bounded retries and container invalidation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ContainerError {
    /// Another writer created the container.
    AlreadyExists,
    /// Creation must wait for an earlier deletion.
    BeingDeleted,
    /// The container disappeared during upload. Retire this initialization.
    NotFound,
    /// A sanitized transport failure without a special retry rule.
    Rejected(String),
    /// Sanitized block transport failure during container creation.
    Service(Box<crate::archive_delivery::blocks::StorageFault>),
}
impl fmt::Display for ContainerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AlreadyExists => "container already exists",
            Self::BeingDeleted => "container is being deleted",
            Self::NotFound => "container not found",
            Self::Rejected(reason) => reason,
            Self::Service(error) => return fmt::Display::fmt(error, f),
        })
    }
}
impl std::error::Error for ContainerError {}

type Initialization = Arc<OnceCell<Result<(), ContainerError>>>;
type Initializations = Arc<Mutex<BTreeMap<String, Initialization>>>;

struct Reservation {
    entries: Initializations,
    name: String,
    entry: Initialization,
}
impl Reservation {
    async fn acquire(
        entries: &Initializations,
        target: &BlobTarget,
        backend: &mut impl BlobStager,
    ) -> Result<Self, ContainerError> {
        let name = target.container().to_owned();
        let entry = Arc::clone(entries.lock().await.entry(name.clone()).or_default());
        let reservation = Self {
            entries: Arc::clone(entries),
            name,
            entry,
        };
        // Cancellation releases the OnceCell initializer and lets another
        // waiter retry. No map lock is held while the transport is running.
        reservation
            .entry
            .get_or_init(|| async {
                let mut delay = Duration::from_millis(250);
                let mut remaining = 8;
                loop {
                    match backend.create_container(target).await {
                        Ok(()) | Err(ContainerError::AlreadyExists) => return Ok(()),
                        Err(ContainerError::BeingDeleted) if remaining > 0 => {
                            remaining -= 1;
                            backend.wait_retry(delay).await;
                            delay = (delay * 2).min(Duration::from_secs(8));
                        }
                        Err(e) => {
                            reservation.retire().await;
                            return Err(e);
                        }
                    }
                }
            })
            .await
            .clone()?;
        Ok(reservation)
    }
    async fn retire(&self) {
        let mut map = self.entries.lock().await;
        if map
            .get(&self.name)
            .is_some_and(|current| Arc::ptr_eq(current, &self.entry))
        {
            map.remove(&self.name);
        }
    }
    async fn observe<T: Send>(&self, result: anyhow::Result<T>) -> anyhow::Result<T> {
        if matches!(
            result
                .as_ref()
                .err()
                .and_then(|e| e.downcast_ref::<ContainerError>()),
            Some(ContainerError::NotFound)
        ) {
            self.retire().await;
        }
        result
    }
}

/// An upload bound to the exact initialization it joined.
pub struct ArchiveUpload<T> {
    reservation: Reservation,
    upload: T,
}
impl<T: ExportUpload> ExportUpload for ArchiveUpload<T> {
    async fn write(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        self.reservation
            .observe(self.upload.write(bytes).await)
            .await
    }
    async fn commit(self) -> anyhow::Result<()> {
        self.reservation.observe(self.upload.commit().await).await
    }
}
