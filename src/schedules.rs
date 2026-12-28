//! Manage schedules through a worker's system orchestrator and schedule entities.
//!
//! Go and Python workers register different orchestrator names and input formats.
//! Choose the worker that owns this task hub before sending a mutation.
//!
//! # Examples
//!
//! ```no_run
//! # async fn example(client: &mut durabletask::Client) -> anyhow::Result<()> {
//! use durabletask::scheduled_models::{ScheduleCreationOptions, ScheduleQuery};
//!
//! let mut tasks = client.scheduled_tasks();
//! let options = ScheduleCreationOptions::new("daily", "Backup", 86_400.0)?;
//! let mut daily = tasks.create(options).await?;
//! daily.pause().await?;
//! let state = daily.describe().await?;
//! assert_eq!(state.to_description().schedule_id, "daily");
//! let page = tasks.list(&ScheduleQuery::default(), None).await?;
//! # let _ = page;
//! # Ok(())
//! # }
//! ```

mod entity;
mod operation;
pub use operation::ScheduleOperation;
pub mod timing;
mod wrapper;
/// Raw Go checkpoint models for interoperability. The schedule entity validates
/// a configuration before applying it to a running schedule.
pub use entity::{
    Config as GoScheduleConfiguration, State as GoScheduleState, register_schedule_entity,
};
pub use wrapper::ScheduledTask;

use crate::{
    Client, EntityId,
    scheduled_models::{
        ScheduleCreationOptions, ScheduleQuery, ScheduleState, ScheduleStatus, ScheduleTime,
        ScheduleUpdateOptions,
    },
    start_request,
    wire::{
        CreateInstanceRequest, EntityMetadata, EntityQuery, OrchestrationState,
        OrchestrationStatus, QueryEntitiesRequest, QueryEntitiesResponse, TaskFailureDetails,
    },
};
use anyhow::{Context as _, Result, ensure};
use prost_types::value::Kind;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    time::Duration,
};
use uuid::Uuid;

/// Worker protocol for schedule mutations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScheduleWorker {
    /// Unversioned Go system orchestrator with .NET-compatible options.
    #[default]
    Go,
    /// Python scheduled-task orchestrator with native JSON options.
    Python,
}

/// A schedule domain error, available via `anyhow::Error::downcast_ref`.
#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub enum ScheduleError {
    /// No state exists for this schedule ID.
    NotFound(String),
    /// A client or worker validation failure.
    Validation(String),
    /// The requested status change is invalid.
    InvalidTransition {
        /// Schedule identified by the worker.
        schedule_id: String,
        /// Current status.
        from: ScheduleStatus,
        /// Requested status.
        to: ScheduleStatus,
        /// Entity operation that failed.
        operation: String,
    },
    /// The system orchestration did not complete successfully.
    Operation {
        /// Requested schedule ID.
        schedule_id: String,
        /// Requested entity operation.
        operation: String,
        /// Raw protobuf status, including unfamiliar values.
        runtime_status: i32,
        /// Original worker failure, when provided.
        failure_details: Option<Box<TaskFailureDetails>>,
    },
}

impl fmt::Display for ScheduleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "schedule with ID {id:?} was not found"),
            Self::Validation(message) => f.write_str(message),
            Self::InvalidTransition {
                schedule_id,
                from,
                to,
                operation,
            } => {
                write!(
                    f,
                    "invalid schedule transition for {schedule_id:?} during {operation} from {from:?} to {to:?}"
                )
            }
            Self::Operation {
                schedule_id,
                operation,
                runtime_status,
                failure_details,
            } => {
                let message = failure_details
                    .as_ref()
                    .map(|d| d.error_message.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("unknown error");
                write!(
                    f,
                    "schedule {schedule_id:?} operation {operation} failed with status {runtime_status}: {message}"
                )
            }
        }
    }
}

impl std::error::Error for ScheduleError {}

fn text(details: &TaskFailureDetails, name: &str, fallback: &str) -> String {
    match details.properties.get(name).and_then(|v| v.kind.as_ref()) {
        Some(Kind::StringValue(s)) if !s.is_empty() => s.clone(),
        _ => fallback.into(),
    }
}

fn status(details: &TaskFailureDetails, name: &str) -> ScheduleStatus {
    match details.properties.get(name).and_then(|v| v.kind.as_ref()) {
        Some(Kind::NumberValue(1.0)) => ScheduleStatus::Active,
        Some(Kind::NumberValue(2.0)) => ScheduleStatus::Paused,
        _ => ScheduleStatus::Uninitialized,
    }
}

impl ScheduleError {
    /// Recover typed failures from a non-completed operation, including nested worker errors.
    #[must_use]
    pub fn from_failure(id: &str, operation: &str, state: OrchestrationState) -> Self {
        let frames = std::iter::successors(state.failure_details.as_ref(), |d| {
            d.inner_failure.as_deref()
        });
        let mut validation = None;
        for frame in frames {
            if frame.is_error_type("ScheduleInvalidTransitionException")
                || frame.error_type == crate::python_schedules::INVALID_TRANSITION
            {
                return Self::InvalidTransition {
                    schedule_id: text(frame, "scheduleId", id),
                    operation: text(frame, "operation", operation),
                    from: status(frame, "from"),
                    to: status(frame, "to"),
                };
            }
            if validation.is_none() && frame.is_error_type("ScheduleClientValidationException") {
                validation = Some(frame);
            }
        }
        if let Some(frame) = validation {
            return Self::Validation(text(frame, "message", &frame.error_message));
        }
        Self::Operation {
            schedule_id: id.into(),
            operation: operation.into(),
            runtime_status: state.orchestration_status,
            failure_details: state.failure_details.map(Box::new),
        }
    }
}

/// Transport used by schedule handles. The SDK [Client] supplies these four operations.
pub trait ScheduleBackend: Send {
    /// Start the system orchestration and return the accepted instance ID.
    ///
    /// # Errors
    /// Returns validation, authentication and scheduler errors.
    fn start_schedule_operation(
        &mut self,
        request: CreateInstanceRequest,
    ) -> impl Future<Output = Result<String>> + Send;

    /// Wait for a terminal response with failure details.
    ///
    /// # Errors
    /// Returns authentication, timeout, service and missing state errors.
    fn wait_schedule_operation(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> impl Future<Output = Result<OrchestrationState>> + Send;

    /// Read an entity including its serialized state.
    ///
    /// # Errors
    /// Returns authentication, service and malformed response errors.
    fn read_schedule_entity(
        &mut self,
        id: &EntityId,
    ) -> impl Future<Output = Result<Option<EntityMetadata>>> + Send;

    /// Request one page of schedule entity metadata.
    ///
    /// # Errors
    /// Returns authentication and query errors.
    fn query_schedule_entities(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> impl Future<Output = Result<QueryEntitiesResponse>> + Send;
}

impl ScheduleBackend for Client {
    async fn start_schedule_operation(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.schedule(request).await
    }

    async fn wait_schedule_operation(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> Result<OrchestrationState> {
        self.wait(id, timeout).await
    }

    async fn read_schedule_entity(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.get_entity(id, true).await
    }

    async fn query_schedule_entities(
        &mut self,
        body: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        let request = self.request(body).await?;
        let result = self.rpc.query_entities(request).await;
        self.finish("/TaskHubSidecarService/QueryEntities", result)
    }
}

impl Client {
    /// Borrow this connection to manage schedules on the same task hub.
    pub fn scheduled_tasks(&mut self) -> ScheduledTaskClient<'_> {
        ScheduledTaskClient::new(self)
    }
}

#[derive(Clone, Copy)]
struct Settings {
    worker: ScheduleWorker,
    timeout: Duration,
    encode: fn(&Value) -> Result<String>,
}

/// Manage schedules on one task hub.
pub struct ScheduledTaskClient<'a, B = Client> {
    backend: &'a mut B,
    settings: Settings,
}

/// A handle to one schedule on a task hub.
pub struct ScheduleClient<'a, B = Client> {
    backend: &'a mut B,
    entity: EntityId,
    settings: Settings,
}

/// A filtered entity page, which can be empty even when another page exists.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SchedulePage {
    /// Matching states in service order. Use [ScheduleState::to_description] for a borrowed view.
    pub schedules: Vec<ScheduleState>,
    /// Raw next-page token returned by the service.
    pub continuation_token: Option<String>,
}

impl ScheduleQuery {
    /// Set a signed page size from an external caller before issuing a query.
    pub fn with_page_size(mut self, size: i32) -> Result<Self, ScheduleError> {
        let size = u32::try_from(size)
            .map_err(|_| ScheduleError::Validation("negative page size".into()))?;
        self.page_size = Some(size);
        self.entity_request(None)
            .map_err(|err| ScheduleError::Validation(err.to_string()))?;
        Ok(self)
    }

    /// Apply the status and exclusive creation bounds after server-side prefix filtering.
    #[must_use]
    pub fn matches_filter(&self, state: &ScheduleState) -> bool {
        if self.status.is_some_and(|status| status != state.status) {
            return false;
        }
        let Some(created) = state.schedule_created_at else {
            return self.created_from.is_none() && self.created_to.is_none();
        };
        let instant = match created {
            ScheduleTime::Naive(t) => t.and_utc().fixed_offset(),
            ScheduleTime::Aware(t) => t,
        };
        self.created_from.is_none_or(|from| instant > from)
            && self.created_to.is_none_or(|to| instant < to)
    }

    fn entity_request(&self, token: Option<&str>) -> Result<QueryEntitiesRequest> {
        let size = self.page_size.filter(|n| *n != 0).unwrap_or(100);
        if size > 1000 {
            return Err(ScheduleError::Validation("page size cannot exceed 1000".into()).into());
        }
        let prefix = self.schedule_id_prefix.as_deref().unwrap_or_default();
        Ok(QueryEntitiesRequest {
            query: Some(EntityQuery {
                instance_id_starts_with: Some(format!("@schedule@{prefix}")),
                include_state: true,
                page_size: Some(i32::try_from(size)?),
                continuation_token: token.filter(|s| !s.is_empty()).map(str::to_owned),
                ..Default::default()
            }),
        })
    }
}

fn read_state(row: &EntityMetadata) -> Result<Option<ScheduleState>> {
    let Some(raw) = row.serialized_state.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    serde_json::from_str(raw).context("failed to deserialize schedule state")
}

impl<'a, B: ScheduleBackend> ScheduledTaskClient<'a, B> {
    /// Use the Go worker protocol and a 60-second operation wait by default.
    #[must_use]
    pub fn new(backend: &'a mut B) -> Self {
        Self {
            backend,
            settings: Settings {
                worker: ScheduleWorker::Go,
                timeout: Duration::from_secs(60),
                encode: |value| Ok(serde_json::to_string(value)?),
            },
        }
    }

    /// Select the worker protocol for newly acquired handles.
    #[must_use]
    pub fn with_worker(mut self, worker: ScheduleWorker) -> Self {
        self.settings.worker = worker;
        self
    }

    /// Set the wait deadline for each mutation.
    #[must_use]
    pub fn with_operation_timeout(mut self, timeout: Duration) -> Self {
        self.settings.timeout = timeout;
        self
    }

    /// Encode native target inputs as strings for the Go worker.
    ///
    /// Python requests always carry the native JSON value.
    #[must_use]
    pub fn with_go_input_encoder(mut self, encode: fn(&Value) -> Result<String>) -> Self {
        self.settings.encode = encode;
        self
    }

    /// Bind an ID without issuing any service calls.
    ///
    /// # Errors
    /// Returns [ScheduleError::Validation] for an empty ID or invalid Python entity key.
    pub fn schedule(&mut self, id: &str) -> Result<ScheduleClient<'_, B>> {
        if id.is_empty() {
            return Err(ScheduleError::Validation("schedule ID is required".into()).into());
        }
        let entity = match self.settings.worker {
            ScheduleWorker::Go => EntityId::new("schedule", id),
            ScheduleWorker::Python => EntityId::python("schedule", id),
        }
        .map_err(|error| ScheduleError::Validation(error.to_string()))?;
        Ok(ScheduleClient {
            backend: self.backend,
            entity,
            settings: self.settings,
        })
    }

    /// Create or replace a schedule and return its handle after successful completion.
    ///
    /// # Errors
    /// Propagates errors from [Self::schedule] and [ScheduleClient::create].
    pub async fn create(
        &mut self,
        options: ScheduleCreationOptions,
    ) -> Result<ScheduleClient<'_, B>> {
        let mut handle = self.schedule(options.schedule_id())?;
        handle.create(options).await?;
        Ok(handle)
    }

    /// Read a schedule, returning `None` if no state exists.
    ///
    /// # Errors
    /// Returns ID validation, authentication, RPC and state decoding errors.
    pub async fn get(&mut self, id: &str) -> Result<Option<ScheduleState>> {
        self.schedule(id)?.read().await
    }

    /// Fetch one page with its original continuation token.
    ///
    /// # Errors
    /// Returns [ScheduleError::Validation] above 1000 entries, RPC errors or invalid state JSON.
    pub async fn list(
        &mut self,
        query: &ScheduleQuery,
        token: Option<&str>,
    ) -> Result<SchedulePage> {
        let request = query.entity_request(token)?;
        let response = self.backend.query_schedule_entities(request).await?;
        let mut schedules = Vec::new();
        for row in response.entities {
            if let Some(state) = read_state(&row)?
                && state.schedule_configuration.is_some()
                && query.matches_filter(&state)
            {
                schedules.push(state);
            }
        }
        Ok(SchedulePage {
            schedules,
            continuation_token: response.continuation_token,
        })
    }

    /// Collect all matching schedules, including matches after an empty page.
    ///
    /// Empty, zero and repeated tokens stop iteration.
    ///
    /// # Errors
    /// Propagates [Self::list] errors from any page.
    pub async fn list_all(&mut self, query: &ScheduleQuery) -> Result<Vec<ScheduleState>> {
        let mut seen = HashSet::new();
        let mut token = None;
        let mut schedules = Vec::new();
        loop {
            let page = self.list(query, token.as_deref()).await?;
            schedules.extend(page.schedules);
            let Some(next) = page.continuation_token else {
                break;
            };
            if next.is_empty() || next == "0" || !seen.insert(next.clone()) {
                break;
            }
            token = Some(next);
        }
        Ok(schedules)
    }
}

enum Operation {
    Create(ScheduleCreationOptions),
    Update(ScheduleUpdateOptions),
    Pause,
    Resume,
    Delete,
}

// Go requires an offset. Interpret naive schedule times as UTC and
// preserve the supplied instant down to the nanosecond.
fn go_time(time: ScheduleTime) -> chrono::DateTime<chrono::Utc> {
    match time {
        ScheduleTime::Naive(value) => value.and_utc(),
        ScheduleTime::Aware(value) => value.to_utc(),
    }
}

fn go_timestamp(time: chrono::DateTime<chrono::Utc>) -> String {
    let mut text = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = time.timestamp_subsec_nanos();
    if nanos != 0 {
        text.push('.');
        text.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    text.push('Z');
    text
}

impl ScheduleCreationOptions {
    /// Encode the Go entity operation with the same converter as the schedule client.
    pub fn go_create_input(self, encode: fn(&Value) -> Result<String>) -> Result<Value> {
        Operation::Create(self)
            .go_input(encode)?
            .context("missing creation options")
    }
}

impl Operation {
    fn name(&self, worker: ScheduleWorker) -> &'static str {
        match (worker, self) {
            (ScheduleWorker::Go, Self::Create(_)) => "CreateSchedule",
            (ScheduleWorker::Go, Self::Update(_)) => "UpdateSchedule",
            (ScheduleWorker::Go, Self::Pause) => "PauseSchedule",
            (ScheduleWorker::Go, Self::Resume) => "ResumeSchedule",
            (ScheduleWorker::Python, Self::Create(_)) => "create_schedule",
            (ScheduleWorker::Python, Self::Update(_)) => "update_schedule",
            (ScheduleWorker::Python, Self::Pause) => "pause_schedule",
            (ScheduleWorker::Python, Self::Resume) => "resume_schedule",
            (_, Self::Delete) => "delete",
        }
    }

    fn python_input(self) -> Result<Value> {
        match self {
            Self::Create(options) => {
                go_only(
                    !options.tags.is_empty()
                        || !options.context_fields.is_empty()
                        || options.retry_policy.is_some(),
                )?;
                Ok(serde_json::to_value(options)?)
            }
            Self::Update(options) => {
                go_only(
                    options.tags.is_some()
                        || options.context_fields.is_some()
                        || options.retry_policy.is_some(),
                )?;
                Ok(serde_json::to_value(options)?)
            }
            Self::Pause | Self::Resume | Self::Delete => Ok(Value::Null),
        }
    }

    fn go_input(self, encode: fn(&Value) -> Result<String>) -> Result<Option<Value>> {
        let (mut fields, input) = match self {
            Self::Create(options) => {
                let start = timing::present(options.start_at.map(go_time))?;
                let end = timing::present(options.end_at.map(go_time))?;
                if start.zip(end).is_some_and(|(a, b)| a > b) {
                    return Err(ScheduleError::Validation(
                        "start_at cannot be later than end_at".into(),
                    )
                    .into());
                }
                let fields = json!({
                    "ScheduleId":options.schedule_id(),
                    "OrchestrationName":options.orchestration_name(),
                    "OrchestrationInstanceId":options.orchestration_instance_id.as_deref().filter(|id| !id.is_empty()),
                    "Interval":timing::GoTimeSpan::try_from(options.interval())?,
                    "StartAt":start.map(go_timestamp),
                    "EndAt":end.map(go_timestamp),
                    "StartImmediatelyIfLate":options.start_immediately_if_late,
                    "Tags":(!options.tags.is_empty()).then_some(options.tags),
                    "ContextFields":(!options.context_fields.is_empty()).then_some(options.context_fields),
                    "RetryPolicy":options.retry_policy,
                });
                (fields, options.orchestration_input)
            }
            Self::Update(options) => (
                json!({
                    "OrchestrationName": options.orchestration_name,
                    "OrchestrationInstanceId": options.orchestration_instance_id,
                    "StartAt": options.start_at.map(go_time).map(timing::checked).transpose()?.map(go_timestamp),
                    "EndAt": options.end_at.map(go_time).map(timing::checked).transpose()?.map(go_timestamp),
                    "Interval": options.interval.map(|interval| timing::GoTimeSpan::try_from(interval.duration())).transpose()?,
                    "StartImmediatelyIfLate": options.start_immediately_if_late,
                    // Keep an explicit empty map. It clears the stored values.
                    "Tags": options.tags,
                    "ContextFields": options.context_fields,
                    "RetryPolicy": options.retry_policy,
                }),
                options.orchestration_input,
            ),
            Self::Pause | Self::Resume | Self::Delete => return Ok(None),
        };
        let object = fields
            .as_object_mut()
            .context("expected schedule options object")?;
        object.retain(|_, value| !value.is_null());
        if let Some(value) = input {
            let encoded =
                encode(&value).context("failed to serialize scheduled orchestration input")?;
            object.insert("OrchestrationInput".into(), Value::String(encoded));
        }
        Ok(Some(fields))
    }
}

impl<B: ScheduleBackend> ScheduleClient<'_, B> {
    /// Return the case-sensitive schedule ID.
    #[must_use]
    pub fn id(&self) -> &str {
        self.entity.key()
    }

    async fn read(&mut self) -> Result<Option<ScheduleState>> {
        match self.backend.read_schedule_entity(&self.entity).await? {
            Some(row) => read_state(&row),
            None => Ok(None),
        }
    }

    /// Read the schedule state for use with [ScheduleState::to_description].
    ///
    /// # Errors
    /// Returns [ScheduleError::NotFound] for missing state, or RPC and decoding errors.
    pub async fn describe(&mut self) -> Result<ScheduleState> {
        self.read()
            .await?
            .ok_or_else(|| ScheduleError::NotFound(self.id().into()).into())
    }

    /// Create or replace this schedule and wait for the worker's result.
    ///
    /// # Errors
    /// Rejects mismatched IDs, reserved orchestration targets, a fixed target ID with
    /// retries, reserved or empty tag and context keys, invalid Go windows and
    /// wrapper options for a Python worker.
    /// Propagates serialization, RPC, timeout and worker [ScheduleError] failures.
    pub async fn create(&mut self, options: ScheduleCreationOptions) -> Result<()> {
        if options.schedule_id() != self.id() {
            return Err(ScheduleError::Validation(
                "creation schedule ID does not match schedule client".into(),
            )
            .into());
        }
        check_identity(
            options.orchestration_instance_id.as_deref().unwrap_or(""),
            self.id(),
            options.retry_policy.is_some(),
        )?;
        check_keys("tag", &options.tags)?;
        check_keys("context field", &options.context_fields)?;
        self.operate(Operation::Create(options)).await
    }

    /// Apply the supplied settings and wait for completion.
    ///
    /// # Errors
    /// Rejects reserved targets and wrapper options for a Python worker. Returns
    /// encoding, RPC, timeout and worker [ScheduleError] failures.
    pub async fn update(&mut self, options: ScheduleUpdateOptions) -> Result<()> {
        if let Some(target) = options.orchestration_instance_id.as_deref() {
            check_target(target)?;
        }
        self.operate(Operation::Update(options)).await
    }

    /// Pause future runs without affecting already started orchestrations.
    ///
    /// # Errors
    /// Returns RPC, timeout and worker [ScheduleError] failures.
    pub async fn pause(&mut self) -> Result<()> {
        self.operate(Operation::Pause).await
    }

    /// Resume a paused schedule.
    ///
    /// # Errors
    /// Returns RPC, timeout and worker [ScheduleError] failures.
    pub async fn resume(&mut self) -> Result<()> {
        self.operate(Operation::Resume).await
    }

    /// Delete this schedule without terminating existing runs.
    ///
    /// # Errors
    /// Returns RPC, timeout and worker [ScheduleError] failures.
    pub async fn delete(&mut self) -> Result<()> {
        self.operate(Operation::Delete).await
    }

    async fn operate(&mut self, operation: Operation) -> Result<()> {
        let name = operation.name(self.settings.worker);
        let (orchestrator, version, input) = match self.settings.worker {
            ScheduleWorker::Go => {
                let mut body = json!({"EntityId":self.entity.to_string(), "OperationName":name});
                if let Some(value) = operation.go_input(self.settings.encode)? {
                    body["Input"] = value;
                }
                (<ScheduleOperation as crate::Workflow>::NAME, Some(""), body)
            }
            ScheduleWorker::Python => {
                let body = json!({
                    "entity_id":self.entity.to_string(),
                    "operation_name":name,
                    "input":operation.python_input()?,
                });
                ("execute_schedule_operation_orchestrator", None, body)
            }
        };
        let instance_id = Uuid::new_v4().simple().to_string();
        let request = start_request(&instance_id, orchestrator, version, Some(input))?;
        let accepted = self.backend.start_schedule_operation(request).await?;
        ensure!(
            !accepted.is_empty(),
            "missing schedule operation instance ID"
        );
        let state = self
            .backend
            .wait_schedule_operation(&accepted, self.settings.timeout)
            .await?;
        if state.orchestration_status != i32::from(OrchestrationStatus::Completed) {
            return Err(ScheduleError::from_failure(self.id(), name, state).into());
        }
        Ok(())
    }
}

fn go_only(used: bool) -> Result<(), ScheduleError> {
    if used {
        return Err(ScheduleError::Validation(
            "tags, context fields and retries require a Go schedule worker".into(),
        ));
    }
    Ok(())
}

fn check_target(id: &str) -> Result<(), ScheduleError> {
    if id.parse::<EntityId>().is_ok() {
        return Err(ScheduleError::Validation(format!(
            "orchestration instance ID {id:?} uses the reserved entity format"
        )));
    }
    Ok(())
}

// Validate only an ID that a run can use. Retries derive one ID per attempt.
// The timestamp suffix has no '@', so the schedule ID alone decides whether
// a derived target is reserved.
fn check_identity(fixed: &str, schedule_id: &str, retrying: bool) -> Result<(), ScheduleError> {
    match (fixed.is_empty(), retrying) {
        (true, true) => Ok(()),
        (false, true) => Err(ScheduleError::Validation(
            "a fixed orchestration instance ID cannot be combined with a retry policy".into(),
        )),
        (true, false) => check_target(schedule_id),
        (false, false) => check_target(fixed),
    }
}

fn check_keys(kind: &str, values: &BTreeMap<String, String>) -> Result<(), ScheduleError> {
    for key in values.keys() {
        if key.is_empty() {
            return Err(ScheduleError::Validation(format!(
                "{kind} key cannot be empty"
            )));
        }
        // The tag encoder owns the list of reserved prefixes.
        let probe = HashMap::from([(key.clone(), String::new())]);
        if CreateInstanceRequest::default().add_tags(&probe).is_err() {
            return Err(ScheduleError::Validation(format!(
                "{kind} {key:?} uses a reserved prefix"
            )));
        }
    }
    Ok(())
}
