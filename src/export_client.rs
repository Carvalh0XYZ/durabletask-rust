//! Administer history export jobs on a separately registered worker.
//! Run [worker::ExportHistoryWorker] to serve Go-protocol jobs from Rust.
//!
//! Every creation requires an explicit destination. No writer or storage credential
//! is used here. Go confirms the entity operation through a system orchestration.
//! Python accepts a signal, so a successful submission can precede visible state.
//!
//! # Examples
//!
//! ```no_run
//! # async fn inspect(client: &mut durabletask::Client) -> anyhow::Result<()> {
//! use durabletask::export_client::{ExportWorker, ExportJobQuery};
//! let mut exports = client.export_history().with_worker(ExportWorker::Python);
//! let page = exports.list_jobs(&ExportJobQuery::default(), None).await?;
//! for job in page.jobs {
//!     println!("{} exported {}", job.job_id, job.exported_instances);
//! }
//! # Ok(()) }
//! ```
//!
//! Adapted from Microsoft durabletask-go/exporthistory/client.go and
//! durabletask-python/durabletask/extensions/history_export/client.py.
pub mod entity;
pub mod options;
pub mod orchestration;
pub mod snapshot;
pub mod storage;
pub mod worker;
pub use snapshot::ExportJobSnapshot;

use crate::{
    Client, EntityId,
    export_models::{
        ExportFormatKind, ExportJobConfiguration, ExportJobCreationOptions, ExportJobDescription,
        ExportJobStatus, ExportMode, ExportTime,
    },
    start_request,
    wire::{
        CreateInstanceRequest, EntityMetadata, EntityQuery, OrchestrationState,
        OrchestrationStatus, QueryEntitiesRequest, QueryEntitiesResponse, TaskFailureDetails,
    },
};
use anyhow::{Context as _, Result, ensure};
use chrono::{DateTime, Utc};
use prost_types::{Timestamp, value::Kind};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    fmt,
    time::{Duration, SystemTime},
};
use tonic::Code;
use uuid::Uuid;

// Go time.Time{} represents the start of year 1. Keep absence distinct on reads.
const GO_ZERO: DateTime<Utc> =
    DateTime::from_timestamp(-62_135_596_800, 0).expect("year one is representable by chrono");

/// Select the protocol of the worker registered on the target hub.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExportWorker {
    /// Unversioned system operation and a generation-specific driver.
    #[default]
    Go,
    /// One-way entity signals and a driver ID derived from the job ID.
    Python,
}

impl ExportWorker {
    fn entity(self) -> &'static str {
        match self {
            Self::Go => "exportjob",
            Self::Python => "exportjobentity",
        }
    }
}

/// Job errors accessible through `anyhow::Error::downcast_ref`.
#[derive(Debug)]
#[non_exhaustive]
pub enum ExportError {
    /// No state exists for this job.
    NotFound(String),
    /// The deadline expired before a terminal state could be read.
    TimedOut(String),
    /// The client or worker rejected an argument.
    Validation {
        /// Empty for a collection query.
        job_id: String,
        /// Reason for the rejection.
        message: String,
    },
    /// A worker rejected a lifecycle operation.
    InvalidTransition {
        /// Affected job.
        job_id: String,
        /// Requested operation.
        operation: String,
        /// Original status, absent if missing or unknown.
        from: Option<ExportJobStatus>,
        /// Requested status, absent if missing or unknown.
        to: Option<ExportJobStatus>,
    },
    /// A Go system operation did not complete successfully.
    Operation {
        /// Affected job.
        job_id: String,
        /// Requested operation.
        operation: String,
        /// Raw orchestration status.
        runtime_status: i32,
        /// Original worker diagnostics.
        failure_details: Option<Box<TaskFailureDetails>>,
    },
}
impl std::error::Error for ExportError {}
impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "export job {id:?} was not found"),
            Self::TimedOut(id) => write!(f, "export job {id:?} did not reach a terminal status"),
            Self::Validation { message, .. } => f.write_str(message),
            Self::InvalidTransition {
                job_id,
                operation,
                from,
                to,
            } => write!(
                f,
                "export job {job_id:?} rejected {operation} from {from:?} to {to:?}"
            ),
            Self::Operation {
                job_id,
                operation,
                runtime_status,
                failure_details,
            } => {
                write!(
                    f,
                    "export job {job_id:?} {operation} ended with status {runtime_status}"
                )?;
                if let Some(failure) = failure_details {
                    write!(f, " ({})", failure.error_message)?;
                }
                Ok(())
            }
        }
    }
}
fn invalid(id: &str, message: impl Into<String>) -> ExportError {
    ExportError::Validation {
        job_id: id.into(),
        message: message.into(),
    }
}

fn property(frame: &TaskFailureDetails, key: &str, fallback: &str) -> String {
    match frame.properties.get(key).and_then(|v| v.kind.as_ref()) {
        Some(Kind::StringValue(s)) if !s.is_empty() => s.clone(),
        _ => fallback.to_owned(),
    }
}
fn status_property(frame: &TaskFailureDetails, key: &str) -> Option<ExportJobStatus> {
    match frame.properties.get(key).and_then(|v| v.kind.as_ref()) {
        Some(Kind::NumberValue(0.0)) => Some(ExportJobStatus::Pending),
        Some(Kind::NumberValue(1.0)) => Some(ExportJobStatus::Active),
        Some(Kind::NumberValue(2.0)) => Some(ExportJobStatus::Failed),
        Some(Kind::NumberValue(3.0)) => Some(ExportJobStatus::Completed),
        _ => None,
    }
}
fn operation_error(id: &str, operation: &str, state: OrchestrationState) -> ExportError {
    let frames = std::iter::successors(state.failure_details.as_ref(), |d| {
        d.inner_failure.as_deref()
    });
    let find = |name: &str| frames.clone().find(|f| f.is_error_type(name));
    if let Some(frame) = find("ExportJobInvalidTransitionException") {
        return ExportError::InvalidTransition {
            job_id: property(frame, "jobId", id),
            operation: property(frame, "operation", operation),
            from: status_property(frame, "from"),
            to: status_property(frame, "to"),
        };
    }
    if let Some(frame) = find("ExportJobNotFoundException") {
        return ExportError::NotFound(property(frame, "jobId", id));
    }
    if let Some(frame) = find("ExportJobClientValidationException") {
        return ExportError::Validation {
            job_id: property(frame, "jobId", id),
            message: property(frame, "message", &frame.error_message),
        };
    }
    ExportError::Operation {
        job_id: id.into(),
        operation: operation.into(),
        runtime_status: state.orchestration_status,
        failure_details: state.failure_details.map(Box::new),
    }
}

/// Management transport for [ExportHistoryClient]. The default implementation uses [Client].
pub trait ExportBackend: Send {
    /// Start one system operation.
    ///
    /// # Errors
    /// Returns scheduling and transport errors.
    fn start_export(
        &mut self,
        request: CreateInstanceRequest,
    ) -> impl Future<Output = Result<String>> + Send;
    /// Wait for an operation or driver to finish.
    ///
    /// # Errors
    /// Returns deadline, transport and missing response errors.
    fn wait_export(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> impl Future<Output = Result<OrchestrationState>> + Send;
    /// Read entity metadata including persisted state.
    ///
    /// # Errors
    /// Returns lookup and transport errors.
    fn read_export(
        &mut self,
        id: &EntityId,
    ) -> impl Future<Output = Result<Option<EntityMetadata>>> + Send;
    /// Request one page of entity state.
    ///
    /// # Errors
    /// Returns query and transport errors.
    fn query_exports(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> impl Future<Output = Result<QueryEntitiesResponse>> + Send;
    /// Signal a Python export entity.
    ///
    /// # Errors
    /// Returns signal and transport errors.
    fn signal_export(
        &mut self,
        id: &EntityId,
        operation: &str,
        input: Option<Value>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Recursively stop the specified driver.
    ///
    /// # Errors
    /// Returns termination and transport errors.
    fn terminate_export(
        &mut self,
        id: &str,
        output: Option<Value>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Recursively purge the specified driver's history.
    ///
    /// # Errors
    /// Returns purge and transport errors.
    fn purge_export(&mut self, id: &str) -> impl Future<Output = Result<()>> + Send;
}
fn unique_id() -> String {
    Uuid::new_v4().simple().to_string()
}
impl ExportBackend for Client {
    async fn start_export(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.schedule(request).await
    }
    async fn wait_export(&mut self, id: &str, timeout: Duration) -> Result<OrchestrationState> {
        self.wait(id, timeout).await
    }
    async fn read_export(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.get_entity(id, true).await
    }
    async fn query_exports(&mut self, body: QueryEntitiesRequest) -> Result<QueryEntitiesResponse> {
        let request = self.request(body).await?;
        let result = self.rpc.query_entities(request).await;
        self.finish("/TaskHubSidecarService/QueryEntities", result)
    }
    async fn signal_export(
        &mut self,
        id: &EntityId,
        operation: &str,
        input: Option<Value>,
    ) -> Result<()> {
        self.signal_entity(id, operation, &unique_id(), input).await
    }
    async fn terminate_export(&mut self, id: &str, output: Option<Value>) -> Result<()> {
        self.terminate(id, output, true).await
    }
    async fn purge_export(&mut self, id: &str) -> Result<()> {
        self.purge(id, true).await?;
        Ok(())
    }
}

impl Client {
    /// Borrow this connection to manage history export jobs.
    pub fn export_history(&mut self) -> ExportHistoryClient<'_> {
        ExportHistoryClient::new(self)
    }
}

/// Select export jobs. The creation window is exclusive and applied after paging.
/// Go treats a bound of 0001-01-01 at midnight UTC as unspecified.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct ExportJobQuery {
    /// Case-sensitive job key prefix.
    pub job_id_prefix: String,
    /// Empty selects all recognized statuses.
    pub status: Vec<ExportJobStatus>,
    /// Exclude jobs created at or before this instant.
    pub created_from: Option<ExportTime>,
    /// Exclude jobs created at or after this instant.
    pub created_to: Option<ExportTime>,
    /// Lower modification bound sent to the scheduler.
    pub last_modified_from: Option<ExportTime>,
    /// Upper modification bound sent to the scheduler.
    pub last_modified_to: Option<ExportTime>,
    /// Zero selects 100. Maximum is 1000.
    pub page_size: i32,
}
/// An entity that could not be decoded as an export job.
#[derive(Debug)]
pub struct UnreadableExportJob {
    /// Key from the entity ID.
    pub job_id: String,
    /// State decoding failure.
    pub error: anyhow::Error,
}
/// A page can have no matches and still carry a continuation token.
#[derive(Debug, Default)]
pub struct ExportJobPage {
    /// Matching jobs in service order.
    pub jobs: Vec<ExportJobSnapshot>,
    /// Invalid persisted states, reported independently of matches.
    pub unreadable: Vec<UnreadableExportJob>,
    /// Opaque service cursor.
    pub continuation_token: Option<String>,
}

fn timestamp(time: ExportTime) -> Result<Timestamp> {
    let seconds = time.utc().timestamp();
    let nanos = i32::try_from(time.utc().timestamp_subsec_nanos())?;
    if !(-62_135_596_800..=253_402_300_799).contains(&seconds) || nanos >= 1_000_000_000 {
        return Err(invalid("", "last-modified bound outside protobuf timestamp range").into());
    }
    Ok(Timestamp { seconds, nanos })
}
impl ExportJobQuery {
    fn request(&self, worker: ExportWorker, token: Option<&str>) -> Result<QueryEntitiesRequest> {
        if !(0..=1000).contains(&self.page_size) || self.job_id_prefix.contains('@') {
            return Err(invalid("", "invalid export page size or ID prefix").into());
        }
        if self
            .last_modified_from
            .zip(self.last_modified_to)
            .is_some_and(|(from, to)| from > to)
        {
            return Err(invalid("", "reversed last-modified range").into());
        }
        Ok(QueryEntitiesRequest {
            query: Some(EntityQuery {
                instance_id_starts_with: Some(format!(
                    "@{}@{}",
                    worker.entity(),
                    self.job_id_prefix
                )),
                last_modified_from: self.last_modified_from.map(timestamp).transpose()?,
                last_modified_to: self.last_modified_to.map(timestamp).transpose()?,
                include_state: true,
                page_size: Some(if self.page_size == 0 {
                    100
                } else {
                    self.page_size
                }),
                continuation_token: token.filter(|s| !s.is_empty()).map(str::to_owned),
                ..Default::default()
            }),
        })
    }
    fn matches(&self, worker: ExportWorker, job: &ExportJobSnapshot) -> bool {
        // Go projects a missing creation time to zero only for comparisons.
        let created = job.created_at.unwrap_or(GO_ZERO);
        let enabled = |time: &ExportTime| worker != ExportWorker::Go || time.utc() != GO_ZERO;
        (self.status.is_empty() || self.status.contains(&job.status))
            && self
                .created_from
                .filter(enabled)
                .is_none_or(|t| created > t.utc())
            && self
                .created_to
                .filter(enabled)
                .is_none_or(|t| created < t.utc())
    }
}

/// Handle for a collection of export jobs on a single task hub.
pub struct ExportHistoryClient<'a, B = Client> {
    backend: &'a mut B,
    worker: ExportWorker,
    timeout: Duration,
}
/// One validated job ID and its selected protocol.
pub struct ExportJobClient<'a, B = Client> {
    backend: &'a mut B,
    worker: ExportWorker,
    timeout: Duration,
    entity: EntityId,
}

impl<'a, B: ExportBackend> ExportHistoryClient<'a, B> {
    /// Select the Go protocol with a 60-second operation wait.
    #[must_use]
    pub fn new(backend: &'a mut B) -> Self {
        Self {
            backend,
            worker: ExportWorker::Go,
            timeout: Duration::from_secs(60),
        }
    }
    /// Select the worker protocol before acquiring job handles.
    #[must_use]
    pub fn with_worker(mut self, worker: ExportWorker) -> Self {
        self.worker = worker;
        self
    }
    /// Set the Go system operation wait deadline.
    #[must_use]
    pub fn with_operation_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Create a handle without contacting the scheduler.
    ///
    /// # Errors
    /// Rejects an empty ID, a separator, or a control character.
    pub fn job(&mut self, id: &str) -> Result<ExportJobClient<'_, B>> {
        if id.trim().is_empty() || id.contains('@') || id.chars().any(char::is_control) {
            return Err(invalid(id, "invalid export job ID").into());
        }
        Ok(ExportJobClient {
            backend: self.backend,
            worker: self.worker,
            timeout: self.timeout,
            entity: EntityId::new(self.worker.entity(), id)?,
        })
    }

    /// Submit a job and return its handle. An absent or empty ID generates a new ID.
    /// Go also generates an ID for whitespace-only input. Direct handles require a key.
    ///
    /// # Errors
    /// Propagates validation and [ExportJobClient::create] errors.
    pub async fn create_job(
        &mut self,
        id: Option<&str>,
        options: ExportJobCreationOptions,
    ) -> Result<ExportJobClient<'_, B>> {
        let id = id.filter(|id| match self.worker {
            ExportWorker::Go => !id.trim().is_empty(),
            ExportWorker::Python => !id.is_empty(),
        });
        let mut job = match id {
            Some(id) => self.job(id)?,
            None => self.job(&unique_id())?,
        };
        job.create(options).await?;
        Ok(job)
    }

    /// Look up persisted state, returning `None` for a missing job.
    ///
    /// # Errors
    /// Returns validation, lookup and state decoding errors.
    pub async fn get_job(&mut self, id: &str) -> Result<Option<ExportJobSnapshot>> {
        self.job(id)?.get().await
    }

    /// Read a page with a numeric Go status supplied by a wire client.
    /// A supplied code replaces the query's status filter.
    ///
    /// # Errors
    /// Rejects unknown codes and Python handles before querying the backend.
    /// Propagates errors from [Self::list_jobs].
    pub async fn list_go_jobs(
        &mut self,
        query: &ExportJobQuery,
        status: Option<crate::export_delivery::StatusCode>,
        token: Option<&str>,
    ) -> Result<ExportJobPage> {
        if self.worker != ExportWorker::Go {
            return Err(invalid("", "numeric status requires a Go worker").into());
        }
        let Some(code) = status else {
            return self.list_jobs(query, token).await;
        };
        let status = code
            .known()
            .ok_or_else(|| invalid("", format!("invalid export job status {}", code.0)))?;
        let mut selected = query.clone();
        selected.status = vec![status];
        self.list_jobs(&selected, token).await
    }

    /// Read one page with its original continuation token.
    ///
    /// # Errors
    /// Returns query validation and transport errors.
    pub async fn list_jobs(
        &mut self,
        query: &ExportJobQuery,
        token: Option<&str>,
    ) -> Result<ExportJobPage> {
        let response = self
            .backend
            .query_exports(query.request(self.worker, token)?)
            .await?;
        let mut page = ExportJobPage {
            continuation_token: response.continuation_token,
            ..Default::default()
        };
        let prefix = format!("@{}@", self.worker.entity());
        for row in response.entities {
            let Some(id) = row.instance_id.strip_prefix(&prefix) else {
                continue;
            };
            if !id.starts_with(&query.job_id_prefix) || id.is_empty() || id.contains('@') {
                continue;
            }
            match decode(self.worker, id, &row) {
                Ok(Some(job)) if query.matches(self.worker, &job) => page.jobs.push(job),
                Ok(_) => {}
                Err(error) => page.unreadable.push(UnreadableExportJob {
                    job_id: id.into(),
                    error,
                }),
            }
        }
        Ok(page)
    }

    /// Collect matching jobs and unreadable rows across all pages.
    ///
    /// # Errors
    /// Returns [Self::list_jobs] errors and rejects cyclic continuation tokens.
    pub async fn list_all(&mut self, query: &ExportJobQuery) -> Result<ExportJobPage> {
        let mut all = ExportJobPage::default();
        let mut token = None;
        let mut seen = HashSet::new();
        loop {
            let page = self.list_jobs(query, token.as_deref()).await?;
            all.jobs.extend(page.jobs);
            all.unreadable.extend(page.unreadable);
            let Some(next) = page.continuation_token else {
                return Ok(all);
            };
            if next.is_empty() || (self.worker == ExportWorker::Python && next == "0") {
                return Ok(all);
            }
            ensure!(
                seen.insert(next.clone()),
                "cyclic export job continuation token"
            );
            token = Some(next);
        }
    }
}

fn decode(
    worker: ExportWorker,
    id: &str,
    row: &EntityMetadata,
) -> Result<Option<ExportJobSnapshot>> {
    let Some(raw) = row.serialized_state.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if worker == ExportWorker::Go {
        return snapshot::go_state(id, raw)
            .map(Some)
            .context("failed to deserialize export job state");
    }
    let state: Value =
        serde_json::from_str(raw).context("failed to deserialize export job state")?;
    if state.as_object().is_none_or(|s| s.is_empty()) {
        return Ok(None);
    }
    ExportJobDescription::from_state_dict(id, state)
        .map(|job| Some(job.into()))
        .context("invalid Python export job state")
}

fn now() -> ExportTime {
    DateTime::<Utc>::from(SystemTime::now()).into()
}

fn valid_blob_container(container: &str) -> bool {
    (3..=63).contains(&container.len())
        && !container.starts_with('-')
        && !container.ends_with('-')
        && !container.contains("--")
        && container
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn validate_destination(id: &str, container: &str, prefix: &str) -> Result<()> {
    if !valid_blob_container(container) {
        return Err(invalid(id, "invalid Azure Blob container name").into());
    }
    if options::validate_prefix(prefix).is_err() {
        return Err(invalid(id, "invalid export destination prefix").into());
    }
    Ok(())
}

fn code(error: &anyhow::Error) -> Option<Code> {
    error
        .downcast_ref::<tonic::Status>()
        .map(tonic::Status::code)
}

impl<B: ExportBackend> ExportJobClient<'_, B> {
    /// Return the case-sensitive job key.
    #[must_use]
    pub fn id(&self) -> &str {
        self.entity.key()
    }

    /// Submit creation with an explicit destination and the worker's protocol.
    ///
    /// Python acknowledges the signal before it runs. Go waits for the entity operation.
    /// Only Go derives a missing prefix from the mode and job ID.
    ///
    /// # Errors
    /// Returns invalid settings, transport errors or a failed Go system operation.
    /// A timeout can leave a submitted operation running.
    pub async fn create(&mut self, options: ExportJobCreationOptions) -> Result<()> {
        match self.worker {
            ExportWorker::Go => {
                let input = options::GoExportOptions::from_shared(self.id(), options)?;
                self.create_go(&input, &options::GoExportDefaults::default())
                    .await
            }
            ExportWorker::Python => {
                let config = ExportJobConfiguration::try_from(options)
                    .map_err(|e| invalid(self.id(), e.to_string()))?;
                let payload = json!({"config":config,"created_at":now()});
                self.backend
                    .signal_export(&self.entity, "create", Some(payload))
                    .await
            }
        }
    }

    /// Submit options carrying a separate job ID, as in Go's per-job creation API.
    ///
    /// An empty declared ID inherits the handle key. Otherwise the two keys must match exactly.
    ///
    /// # Errors
    /// Returns [ExportError::Validation] on conflicting IDs before any dispatch,
    /// or the same errors as [Self::create].
    pub async fn create_with_id(
        &mut self,
        declared_id: &str,
        options: ExportJobCreationOptions,
    ) -> Result<()> {
        if !declared_id.is_empty() && declared_id != self.id() {
            return Err(invalid(
                self.id(),
                "creation job ID does not match export job client",
            )
            .into());
        }
        self.create(options).await
    }

    async fn operate(
        &mut self,
        operation: &str,
        input: Option<Value>,
    ) -> Result<OrchestrationState> {
        if self.timeout.is_zero() {
            return Err(invalid(self.id(), "operation timeout must be positive").into());
        }
        let mut body = json!({"EntityId":self.entity.to_string(),"OperationName":operation});
        if let Some(value) = input {
            body["Input"] = value;
        }
        let request = start_request(
            &unique_id(),
            "ExecuteExportJobOperationOrchestrator",
            Some(""),
            Some(body),
        )?;
        let accepted = self.backend.start_export(request).await?;
        ensure!(!accepted.is_empty(), "missing export operation ID");
        let state = self.backend.wait_export(&accepted, self.timeout).await?;
        ensure!(
            state.instance_id.is_empty() || state.instance_id == accepted,
            "unexpected export operation ID"
        );
        if state.orchestration_status != i32::from(OrchestrationStatus::Completed) {
            return Err(operation_error(self.id(), operation, state).into());
        }
        Ok(state)
    }

    /// Read persisted state without treating absence as an error.
    ///
    /// # Errors
    /// Propagates transport and malformed state errors.
    pub async fn get(&mut self) -> Result<Option<ExportJobSnapshot>> {
        let Some(row) = self.backend.read_export(&self.entity).await? else {
            return Ok(None);
        };
        decode(self.worker, self.id(), &row)
    }

    /// Require a persisted job description.
    ///
    /// # Errors
    /// Returns [ExportError::NotFound] for absent state or a [Self::get] error.
    pub async fn describe(&mut self) -> Result<ExportJobSnapshot> {
        self.get()
            .await?
            .ok_or_else(|| ExportError::NotFound(self.id().into()).into())
    }

    /// Wait for completed or failed state, tolerating an initial visibility delay.
    ///
    /// # Errors
    /// Rejects zero durations. Returns [ExportError::NotFound] if all completed
    /// reads missed and [ExportError::TimedOut] for active jobs or stalled first reads.
    /// Transport and state errors stop the wait immediately.
    pub async fn wait(
        &mut self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<ExportJobSnapshot> {
        if timeout.is_zero() || poll_interval.is_zero() {
            return Err(invalid(self.id(), "timeout and poll interval must be positive").into());
        }
        let mut observed = false;
        let mut missed = false;
        let poll = async {
            loop {
                if let Some(job) = self.get().await? {
                    observed = true;
                    if matches!(
                        job.status,
                        ExportJobStatus::Completed | ExportJobStatus::Failed
                    ) {
                        return Ok(job);
                    }
                } else {
                    missed = true;
                }
                tokio::time::sleep(poll_interval).await;
            }
        };
        match tokio::time::timeout(timeout, poll).await {
            Ok(result) => result,
            Err(_) if missed && !observed => Err(ExportError::NotFound(self.id().into()).into()),
            Err(_) => Err(ExportError::TimedOut(self.id().into()).into()),
        }
    }

    /// Delete the job and its driver history. Exported objects remain untouched.
    ///
    /// Go returns the removed generation from the entity operation. Python reuses
    /// a fixed driver ID, so serialize deletion and recreation of the same key.
    ///
    /// # Errors
    /// Returns signal, operation, malformed target or cleanup failures. The steps
    /// are non-atomic. A Python termination wait deadline still permits purge.
    pub async fn delete(&mut self) -> Result<()> {
        self.delete_with_decoder(|raw| Ok(serde_json::from_str::<String>(raw)?))
            .await
    }

    /// Delete with a trusted typed decoder for the Go operation result. The
    /// decoder must preserve the exact string, including the empty result.
    /// Python signals do not use a result decoder.
    ///
    /// # Errors
    /// Propagates decoding and cleanup errors. A failed decode leaves the
    /// generation untouched even though the entity may already be gone.
    pub async fn delete_with_decoder(
        &mut self,
        decode: impl FnOnce(&str) -> Result<String>,
    ) -> Result<()> {
        let (driver, output) = match self.worker {
            ExportWorker::Go => {
                let state = self.operate("Delete", None).await?;
                let raw = state
                    .output
                    .as_deref()
                    .context("Delete returned no output")?;
                let target = decode(raw).context("failed to decode Delete result")?;
                if target.is_empty() {
                    return Ok(());
                }
                // Match the entity's generation fence, including IDs containing hyphens.
                let prefix = format!("ExportJob-{}-", self.id());
                ensure!(
                    target
                        .strip_prefix(&prefix)
                        .is_some_and(|suffix| suffix.len() == 32
                            && suffix
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))),
                    "unexpected export generation ID"
                );
                (target, Some(json!("Export job deleted")))
            }
            ExportWorker::Python => {
                self.backend
                    .signal_export(&self.entity, "delete", None)
                    .await?;
                (format!("export-job-{}", self.id()), None)
            }
        };
        let python = self.worker == ExportWorker::Python;
        if let Err(error) = self.backend.terminate_export(&driver, output).await {
            if code(&error) != Some(Code::NotFound) {
                return Err(error.context("failed to terminate export driver"));
            }
            if !python {
                return Ok(());
            }
        }
        let timeout = if python {
            Duration::from_secs(30)
        } else {
            self.timeout
        };
        if let Err(error) = self.backend.wait_export(&driver, timeout).await {
            match code(&error) {
                Some(Code::NotFound) if !python => return Ok(()),
                Some(Code::NotFound) => {}
                Some(Code::DeadlineExceeded) if python => {}
                _ => return Err(error.context("failed to wait for export driver")),
            }
        }
        match self.backend.purge_export(&driver).await {
            Err(error) if code(&error) == Some(Code::NotFound) => Ok(()),
            result => result.context("failed to purge export driver"),
        }
    }

    /// Cancel an export by deleting its job and driver history.
    ///
    /// # Errors
    /// Returns the same errors as [Self::delete].
    pub async fn cancel(&mut self) -> Result<()> {
        self.delete().await
    }
}
