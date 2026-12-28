//! Named Go task registration and inline dispatch.
//!
//! Build the registry before sharing it with workers. Each executor borrows
//! the same handlers and can use its own version policy and activity host.
//! Transport admission, payload hydration and acknowledgement remain with the caller.
//! Adapted from durabletask-go/task/{registry,versioning,executor,orchestrator}.go.

use super::{
    ChildCall, Context, DurableError, decode, from_error, local_wait::Key, replay_configured,
};
use crate::{
    VersionMatch, Workflow,
    activity_context::{
        ActivityCall, ActivityContext, ActivityHost, ActivityLifetime, OrchestrationIdentity,
    },
    entity_dispatch::{EntityContext, EntityRegistry, OperationFailure},
    python_codec::DataConverter,
    retry_policy::{RetryMetric, RetryOptions, RetryPolicy},
    rollover::RolloverProtocol,
    version_compare::compare_task_versions,
    wire::{
        ActivityRequest, ActivityResponse, CompleteOrchestrationAction, CreateInstanceRequest,
        CreateSubOrchestrationAction, OrchestrationStatus, OrchestratorAction, OrchestratorRequest,
        OrchestratorResponse, TaskFailureDetails, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
    },
    worker_options::{VersionPolicy, lower},
};
use anyhow::{Context as _, Result, ensure};
use serde_json::Value;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
};

pub(super) type Codec<'a> = &'a (dyn DataConverter<Value> + Sync);

/// Handler invoked on a deterministic replay turn.
pub type Orchestrator = dyn Fn(&mut Orchestration<'_, '_>, Value) -> Result<Value> + Send + Sync;
/// Handler selected after checking an activity work item's version.
pub type Activity = dyn Fn(&ActivityContext<'_>, Value) -> Result<Value> + Send + Sync;
/// Shared entity function for the SDK's batch dispatcher.
pub type Entity = dyn Fn(&mut EntityContext<'_>) -> Result<Option<Value>> + Send + Sync;

/// Original spelling of a registered name and version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    /// Logical task name or wildcard.
    pub name: String,
    /// Empty for a legacy registration.
    pub version: String,
}

/// Independent, ordered view of the registry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegistrySnapshot {
    /// Orchestrators sorted by normalized name and version.
    pub orchestrators: Vec<Registration>,
    /// Activities sorted by normalized name and version.
    pub activities: Vec<Registration>,
    /// Sorted invariant entity names.
    pub entities: Vec<String>,
}

struct Registered<T> {
    key: Registration,
    handler: T,
}

type Versions<T> = BTreeMap<String, Registered<T>>;
type Handlers<T> = BTreeMap<String, Versions<T>>;

fn register<T>(handlers: &mut Handlers<T>, name: &str, version: &str, handler: T) -> Result<()> {
    ensure!(!name.is_empty(), "task name must not be empty");
    ensure!(
        version.is_empty() || !version.trim().is_empty(),
        "task version cannot consist only of whitespace"
    );
    let versions = handlers.entry(lower(name)).or_default();
    let Entry::Vacant(entry) = versions.entry(lower(version)) else {
        anyhow::bail!("task {name:?} with version {version:?} is already registered")
    };
    entry.insert(Registered {
        key: Registration {
            name: name.into(),
            version: version.into(),
        },
        handler,
    });
    Ok(())
}

fn lookup<'a, T>(handlers: &'a Handlers<T>, name: &str, version: &str) -> Option<&'a T> {
    // A named family owns every version. Only absent families may use '*'.
    let versions = handlers.get(&lower(name)).or_else(|| handlers.get("*"))?;
    let version = if version.trim().is_empty() {
        String::new()
    } else {
        lower(version)
    };
    let matched = versions.get(&version).or_else(|| {
        if versions.len() == 1 {
            versions.get("")
        } else {
            None
        }
    })?;
    Some(&matched.handler)
}

fn registrations<T>(handlers: &Handlers<T>) -> Vec<Registration> {
    handlers
        .values()
        .flat_map(|family| family.values().map(|entry| entry.key.clone()))
        .collect()
}

struct WorkflowHandler {
    activities: &'static [&'static str],
    run: Box<Orchestrator>,
}

/// Versioned orchestrators and activities, with an SDK entity registry.
#[derive(Default)]
pub struct TaskRegistry {
    orchestrators: Handlers<WorkflowHandler>,
    activities: Handlers<Box<Activity>>,
    /// Use the SDK entity registry for batch execution and factory registration.
    pub entities: EntityRegistry,
}

impl TaskRegistry {
    /// Register a workflow and its permitted outbound activity names.
    /// Outbound activities can run on a different worker.
    ///
    /// # Errors
    /// Rejects absent handlers, invalid keys and duplicate registrations.
    pub fn add_orchestrator(
        &mut self,
        name: &str,
        version: &str,
        activities: &'static [&'static str],
        handler: Option<Box<Orchestrator>>,
    ) -> Result<()> {
        let run = handler.context("missing orchestrator handler")?;
        register(
            &mut self.orchestrators,
            name,
            version,
            WorkflowHandler { activities, run },
        )
    }

    /// Register a named or wildcard activity.
    ///
    /// # Errors
    /// Rejects absent handlers, invalid keys and duplicate registrations.
    pub fn add_activity(
        &mut self,
        name: &str,
        version: &str,
        handler: Option<Box<Activity>>,
    ) -> Result<()> {
        register(
            &mut self.activities,
            name,
            version,
            handler.context("missing activity handler")?,
        )
    }

    /// Register an entity function shared across batches.
    ///
    /// # Errors
    /// Rejects absent handlers, invalid names and duplicate registrations.
    pub fn add_entity(&mut self, name: &str, handler: Option<Box<Entity>>) -> Result<()> {
        self.entities
            .register(name, handler.context("missing entity handler")?)
    }

    /// Check registration independently of worker version admission.
    #[must_use]
    pub fn has_orchestrator(&self, name: &str, version: &str) -> bool {
        lookup(&self.orchestrators, name, version).is_some()
    }

    /// Check activity resolution including wildcard fallback.
    #[must_use]
    pub fn has_activity(&self, name: &str, version: &str) -> bool {
        lookup(&self.activities, name, version).is_some()
    }

    /// Capture registration keys without exposing mutable registry state.
    #[must_use]
    pub fn snapshot(&self) -> RegistrySnapshot {
        let mut entities: Vec<_> = self.entities.names().map(str::to_owned).collect();
        entities.sort_unstable();
        RegistrySnapshot {
            orchestrators: registrations(&self.orchestrators),
            activities: registrations(&self.activities),
            entities,
        }
    }

    /// Accept all worker versions and fail missing tasks by default.
    #[must_use]
    pub fn executor(&self) -> TaskExecutor<'_> {
        TaskExecutor {
            registry: self,
            codec: None,
            lifetime: None,
            maximum_timer_interval_ns: 0,
            policy: VersionPolicy::default(),
            mismatch: FailureStrategy::Reject,
            missing_orchestrator: FailureStrategy::Fail,
            host: ActivityHost::default(),
        }
    }
}

/// Worker disposition of an incompatible delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureStrategy {
    /// Return a typed error to the host for redelivery.
    Reject,
    /// Produce a non-retriable durable failure.
    Fail,
}

/// A work item rejected before invoking user code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchError {
    /// No handler resolved for this task.
    NotRegistered {
        /// Whether this delivery was an activity.
        activity: bool,
        /// Name on the work item.
        name: String,
        /// Requested task version.
        version: String,
    },
    /// The task version is outside the worker policy.
    VersionMismatch {
        /// Version on the work item.
        task: String,
        /// Worker version.
        worker: String,
        /// Active policy.
        strategy: VersionMatch,
    },
}

impl fmt::Display for DispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotRegistered {
                activity,
                name,
                version,
            } => {
                let kind = if *activity {
                    "activity"
                } else {
                    "orchestrator"
                };
                write!(f, "No {kind} task named '{name}'")?;
                if !version.is_empty() {
                    write!(f, " with version '{version}'")?;
                }
                f.write_str(" was found.")
            }
            Self::VersionMismatch {
                task,
                worker,
                strategy,
            } => {
                let number = match strategy {
                    VersionMatch::Any => 0,
                    VersionMatch::Strict => 1,
                    VersionMatch::CurrentOrOlder => 2,
                };
                write!(
                    f,
                    "task version {task:?} does not match worker version {worker:?} using strategy {number}"
                )
            }
        }
    }
}
impl std::error::Error for DispatchError {}

impl DispatchError {
    fn details(&self) -> TaskFailureDetails {
        let category = match self {
            Self::NotRegistered { activity: true, .. } => "ActivityTaskNotFound",
            Self::NotRegistered {
                activity: false, ..
            } => "OrchestratorTaskNotFound",
            Self::VersionMismatch { .. } => "VersionMismatch",
        };
        TaskFailureDetails {
            error_type: category.into(),
            error_message: self.to_string(),
            is_non_retriable: true,
            ..Default::default()
        }
    }
}

/// Dispatch inline requests against a shared registry.
pub struct TaskExecutor<'a> {
    registry: &'a TaskRegistry,
    codec: Option<Codec<'a>>,
    lifetime: Option<&'a ActivityLifetime>,
    maximum_timer_interval_ns: i64,
    /// Use the same worker policy for subscription and dispatch.
    pub policy: VersionPolicy,
    /// Disposition when the worker version does not match.
    pub mismatch: FailureStrategy,
    /// Disposition for unknown orchestrators. Missing activities always fail.
    pub missing_orchestrator: FailureStrategy,
    /// Host-only defaults passed exclusively to activity handlers.
    pub host: ActivityHost<'a>,
}

impl<'a> TaskExecutor<'a> {
    /// Select the wire converter for this executor only. Use the methods on
    /// Orchestration for typed status, activity input and event delivery.
    #[must_use]
    pub fn with_data_converter(mut self, converter: &'a (dyn DataConverter<Value> + Sync)) -> Self {
        self.codec = Some(converter);
        self
    }

    /// Pass a cancellation source and deadline exclusively to activities.
    #[must_use]
    pub fn with_activity_lifetime(mut self, lifetime: &'a ActivityLifetime) -> Self {
        self.lifetime = Some(lifetime);
        self
    }
}

impl TaskExecutor<'_> {
    /// Set the chunk size for timers, event waits and retry delays, in
    /// nanoseconds. Zero restores the Go default. Explicit timer_with_limit calls retain their own bound.
    ///
    /// # Panics
    /// Panics during configuration if the interval is negative.
    #[must_use]
    pub fn with_maximum_timer_interval(mut self, interval_ns: i64) -> Self {
        assert!(interval_ns >= 0, "negative maximum timer interval");
        self.maximum_timer_interval_ns = interval_ns;
        self
    }

    pub(crate) fn entities(&self) -> &EntityRegistry {
        &self.registry.entities
    }

    fn route<'a, T>(
        &self,
        handlers: &'a Handlers<T>,
        name: &str,
        version: &str,
        activity: bool,
    ) -> Result<Result<&'a T, DispatchError>> {
        let policy = &self.policy;
        for value in [&policy.worker, &policy.default_version] {
            ensure!(
                value.is_empty() || !value.trim().is_empty(),
                "blank worker or default version"
            );
        }
        let exceptions = if activity {
            &policy.activities
        } else {
            &policy.orchestrations
        };
        let allowed = version.is_empty() && exceptions.contains(&lower(name));
        let compatible = match policy.strategy {
            VersionMatch::Any => true,
            VersionMatch::Strict => compare_task_versions(version, &policy.worker).is_eq(),
            VersionMatch::CurrentOrOlder => !compare_task_versions(version, &policy.worker).is_gt(),
        };
        let (error, strategy) = if !compatible && !allowed {
            (
                DispatchError::VersionMismatch {
                    task: version.into(),
                    worker: policy.worker.clone(),
                    strategy: policy.strategy,
                },
                self.mismatch,
            )
        } else if let Some(handler) = lookup(handlers, name, version) {
            return Ok(Ok(handler));
        } else {
            (
                DispatchError::NotRegistered {
                    activity,
                    name: name.into(),
                    version: version.into(),
                },
                if activity {
                    FailureStrategy::Fail
                } else {
                    self.missing_orchestrator
                },
            )
        };
        match strategy {
            FailureStrategy::Reject => Err(error.into()),
            FailureStrategy::Fail => Ok(Err(error)),
        }
    }

    /// Execute one hydrated activity request through the configured host.
    ///
    /// # Errors
    /// Rejects invalid requests, policy errors and rejected deliveries.
    pub fn activity(&self, request: ActivityRequest) -> Result<ActivityResponse> {
        let version = request.version.as_deref().unwrap_or_default();
        match self.route(&self.registry.activities, &request.name, version, true)? {
            Ok(handler) => {
                let parent = request
                    .parent_trace_context
                    .as_ref()
                    .and_then(|trace| crate::tracing::SpanContext::try_from(trace).ok());
                self.host
                    .execute_in(request, self.lifetime, parent, self.codec, handler)
            }
            Err(error) => {
                let instance_id = request
                    .orchestration_instance
                    .context("missing activity instance")?
                    .instance_id;
                ensure!(!instance_id.is_empty(), "missing activity instance ID");
                Ok(ActivityResponse {
                    instance_id,
                    task_id: request.task_id,
                    failure_details: Some(error.details()),
                    ..Default::default()
                })
            }
        }
    }

    /// Execute an inline protobuf delivery. Terminal rewind precedes admission
    /// and preserves unrecognized fields on retained history records.
    /// Ordinary turns require a complete admitted batch. Use Turn for
    /// partial replay with rollover and unread event carryover.
    ///
    /// # Errors
    /// Rejects malformed wire data, ambiguous rewind fields, unsafe rewrites,
    /// history overflow and dispatch failures.
    pub fn orchestrate_bytes(
        &self,
        delivery: &[u8],
        limits: crate::turn_history::Limits,
    ) -> Result<Vec<u8>> {
        use prost::Message;
        let request = OrchestratorRequest::decode(delivery)?;
        if let Some(response) = crate::history_events::try_rewind(&request)? {
            return task_rewind::encode(delivery, &request, &response);
        }
        let turn = crate::turn_history::Turn::new(request, limits);
        ensure!(
            !turn.usage().history_limit_exceeded(),
            "history limit exceeded"
        );
        let (admitted, processed) = turn.into_admitted()?;
        ensure!(processed.is_none(), "partial delivery requires Turn replay");
        Ok(self.orchestrate(admitted)?.encode_to_vec())
    }

    /// Route a complete inline turn by execution-start identity, including past starts.
    ///
    /// # Errors
    /// Rejects incomplete or inconsistent history, invalid policies and rejected work.
    pub fn orchestrate(&self, mut request: OrchestratorRequest) -> Result<OrchestratorResponse> {
        ensure!(
            !request.requires_history_streaming,
            "streaming history unsupported"
        );
        if let Some(rewind) = crate::history_events::try_rewind(&request)? {
            return Ok(rewind);
        }
        let start = request
            .past_events
            .iter_mut()
            .chain(&mut request.new_events)
            .find_map(|event| match &mut event.event_type {
                Some(Event::ExecutionStarted(start)) => Some(start),
                _ => None,
            })
            .context("missing execution start")?;
        let name = start.name.clone();
        let version = start.version.clone().unwrap_or_default();
        match self.route(&self.registry.orchestrators, &name, &version, false)? {
            Ok(handler) => {
                let selected = Selected {
                    encoded_input: self.codec.and_then(|_| start.input.take()),
                    codec: self.codec,
                    maximum_timer_interval_ns: self.maximum_timer_interval_ns,
                    handler,
                    name: &name,
                    version: &version,
                    default_version: &self.policy.default_version,
                };
                let mut response = ActivityLifetime::scope(None, || {
                    replay_configured(
                        &selected,
                        request,
                        String::new(),
                        RolloverProtocol::Go,
                        None,
                    )
                })?;
                if let Some(codec) = self.codec
                    && let Some(Action::CompleteOrchestration(end)) = response
                        .actions
                        .last_mut()
                        .and_then(|action| action.orchestrator_action_type.as_mut())
                    && matches!(
                        OrchestrationStatus::try_from(end.orchestration_status),
                        Ok(OrchestrationStatus::Completed | OrchestrationStatus::ContinuedAsNew)
                    )
                {
                    let encoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        encode_result(codec, &mut end.result)
                    }));
                    let failure = match encoded {
                        Ok(Ok(())) => None,
                        Ok(Err(error)) => Some(super::failure(error)),
                        Err(payload) => Some(crate::task_runtime::panic_details(payload.as_ref())),
                    };
                    if let Some(details) = failure {
                        *end = CompleteOrchestrationAction {
                            orchestration_status: OrchestrationStatus::Failed.into(),
                            failure_details: Some(details),
                            tags: std::mem::take(&mut end.tags),
                            ..Default::default()
                        };
                    }
                }
                Ok(response)
            }
            Err(error) => {
                let failure = CompleteOrchestrationAction {
                    orchestration_status: OrchestrationStatus::Failed.into(),
                    failure_details: Some(error.details()),
                    ..Default::default()
                };
                Ok(OrchestratorResponse {
                    instance_id: request.instance_id,
                    actions: vec![OrchestratorAction {
                        id: 0,
                        orchestrator_action_type: Some(Action::CompleteOrchestration(failure)),
                    }],
                    ..Default::default()
                })
            }
        }
    }
}

// A static Workflow and a dynamic registration use the same history traversal.
// Use the actual work-item identity when a legacy or wildcard handler matched.
pub(super) trait ReplayTarget {
    fn task_name(&self) -> &str;
    fn task_version(&self) -> &str;
    /// The version for a child without its own one.
    fn child_version(&self) -> &str;
    fn activity_names(&self) -> &[&str];
    fn run(&self, context: &mut Context<'_>, input: Value) -> Result<Value>;
    fn on_retry(&self, metric: RetryMetric);
}

impl<W: Workflow> ReplayTarget for W {
    fn task_name(&self) -> &str {
        W::NAME
    }
    fn task_version(&self) -> &str {
        W::VERSION
    }
    // A plain worker serves this version only.
    fn child_version(&self) -> &str {
        W::VERSION
    }
    fn activity_names(&self) -> &[&str] {
        W::ACTIVITIES
    }
    fn run(&self, context: &mut Context<'_>, input: Value) -> Result<Value> {
        Workflow::run(self, context, input)
    }
    fn on_retry(&self, metric: RetryMetric) {
        Workflow::on_retry(self, metric);
    }
}

struct Selected<'a> {
    codec: Option<Codec<'a>>,
    encoded_input: Option<String>,
    maximum_timer_interval_ns: i64,
    handler: &'a WorkflowHandler,
    name: &'a str,
    version: &'a str,
    default_version: &'a str,
}

impl ReplayTarget for Selected<'_> {
    fn task_name(&self) -> &str {
        self.name
    }
    fn task_version(&self) -> &str {
        self.version
    }
    fn child_version(&self) -> &str {
        self.default_version
    }
    fn activity_names(&self) -> &[&str] {
        self.handler.activities
    }
    fn run(&self, context: &mut Context<'_>, input: Value) -> Result<Value> {
        context.maximum_timer_interval_ns = self.maximum_timer_interval_ns;
        let input = match self.codec {
            Some(codec) => codec
                .deserialize(self.encoded_input.as_deref())?
                .into_typed()?
                .unwrap_or_default(),
            _ => input,
        };
        (self.handler.run)(
            &mut Orchestration {
                codec: self.codec,
                context,
            },
            input,
        )
    }
    fn on_retry(&self, _metric: RetryMetric) {}
}

/// Per-call overrides. An explicit empty version disables the worker default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChildOptions {
    /// Use the normal deterministic ID when absent.
    pub instance_id: Option<String>,
    /// Version override.
    pub version: Option<String>,
    /// Already serialized input.
    pub input: Option<String>,
    /// Child tags override inherited user tags.
    pub tags: BTreeMap<String, String>,
    /// Persisted child fields override inherited fields.
    pub context_fields: BTreeMap<String, String>,
}

/// A registered orchestration with its original replay context.
pub struct Orchestration<'a, 'h> {
    codec: Option<Codec<'a>>,
    /// SDK operations and durable metadata for this turn.
    pub context: &'a mut Context<'h>,
}

impl Orchestration<'_, '_> {
    fn encode_input(&self, value: &impl serde::Serialize) -> Result<Option<String>> {
        match self.codec {
            Some(codec) => codec.serialize(Some(&serde_json::to_value(value)?)),
            None => Ok(Some(serde_json::to_string(value)?)),
        }
    }

    fn decode_output(&self, raw: Option<String>) -> Result<Value> {
        match self.codec {
            Some(codec) => Ok(codec
                .deserialize(raw.as_deref())?
                .into_typed()?
                .unwrap_or_default()),
            None => decode(raw),
        }
    }

    /// Encode typed status using the executor converter. Raw status remains verbatim.
    ///
    /// # Errors
    /// Propagates conversion errors without changing the previous status.
    pub fn set_status_value(&mut self, status: &impl serde::Serialize) -> Result<()> {
        ensure!(
            !self.context.waiting && !self.context.rollover_is_terminal(),
            "inactive turn"
        );
        self.context.status = self.encode_input(status)?;
        Ok(())
    }

    /// Schedule a typed activity with inherited metadata and version.
    ///
    /// # Errors
    /// Returns conversion, registration and deterministic replay errors.
    pub fn schedule_activity(&mut self, name: &str, value: &impl serde::Serialize) -> Result<()> {
        let mut call = ActivityCall::default();
        call.input = self.encode_input(value)?;
        self.context.schedule_activity(name, &call)
    }

    /// Schedule and await a typed activity using the configured converter in
    /// both directions. Retry attempts reuse the original encoded input.
    ///
    /// # Errors
    /// Propagates suspension, replay, activity and conversion errors.
    ///
    /// A recorded activity failure has a [`DurableError`] as its cause. Test for
    /// it with `error.is::<DurableError>()` before a rollback, and propagate every
    /// other error.
    pub fn call_activity(
        &mut self,
        name: &str,
        input: &impl serde::Serialize,
        retry: Option<&RetryPolicy>,
    ) -> Result<Value> {
        let mut call = ActivityCall::default();
        call.input = self.encode_input(input)?;
        self.context
            .call_activity_encoded(name, &call, retry, self.codec)
    }

    /// Decode only the matching external event. Other payloads remain opaque.
    ///
    /// # Errors
    /// Propagates suspension, conversion and replay errors.
    pub fn wait_event(&mut self, name: &str) -> Result<Value> {
        match self.codec {
            Some(_) => {
                let raw = self.context.wait_event_raw(name)?;
                self.decode_output(raw)
            }
            None => self.context.wait_event(name),
        }
    }

    /// Send a one-way entity operation using this registered turn's entity parameters.
    ///
    /// # Errors
    /// Rejects unsupported delivery settings, invalid operations and divergent replay.
    pub fn signal_entity(
        &mut self,
        id: &crate::EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        let input = self.encode_operation(input)?;
        self.context.signal_encoded(id, operation, input, None)
    }

    /// Call an entity operation using the configured converter in both directions.
    ///
    /// # Errors
    /// Propagates suspension, conversion, history and entity errors.
    pub fn call_entity(
        &mut self,
        id: &crate::EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<Value> {
        let input = self.encode_operation(input)?;
        let raw = self.context.call_entity_encoded(id, operation, input)?;
        self.decode_output(raw)
    }

    fn encode_operation(&self, input: Option<&Value>) -> Result<Option<String>> {
        let Some(input) = input else {
            return Ok(None);
        };
        if self.codec.is_some() {
            return self.encode_input(input);
        }
        Ok(Some(crate::payload::encode_json(input)?))
    }

    /// Native identity from the execution start. No host fields or synthetic tags.
    #[must_use]
    pub fn identity(&self) -> OrchestrationIdentity {
        OrchestrationIdentity {
            instance_id: self.context.instance_id.into(),
            name: self.context.name().into(),
            version: self.context.version().unwrap_or_default().into(),
            parent_instance_id: self.context.parent_instance_id().unwrap_or_default().into(),
        }
    }

    fn child(&self, name: &str, options: &ChildOptions) -> Result<ChildCall> {
        ensure!(!name.is_empty(), "missing child name");
        Ok(ChildCall {
            name: name.into(),
            instance_id: options.instance_id.clone().filter(|id| !id.is_empty()),
            version: options.version.clone(),
            input: options.input.clone(),
            tags: options.tags.clone(),
            context_fields: options.context_fields.clone(),
        })
    }

    /// Queue a child that the workflow does not wait for. Replay discards its
    /// result, wherever it arrives.
    ///
    /// # Errors
    /// Rejects invalid metadata, inactive turns and inconsistent history.
    pub fn schedule_child(&mut self, name: &str, options: &ChildOptions) -> Result<()> {
        let child = self.child(name, options)?;
        let action = self.context.child_action(&child)?;
        let id = self.context.next_id;
        self.context
            .schedule_inherited(action(id), options.version.is_none())?;
        self.context.unawaited.start(Key::Child(id), id);
        Ok(())
    }

    /// Await a child, rebuilding its deterministic ID for every retry attempt.
    /// The input in the options is already encoded. The configured converter
    /// decodes the output.
    ///
    /// # Errors
    /// Propagates suspension, invalid input, history mismatches and child failures.
    ///
    /// A recorded child failure has a [`DurableError`] as its cause.
    pub fn call_child(
        &mut self,
        name: &str,
        options: &ChildOptions,
        retry: Option<&RetryPolicy>,
    ) -> Result<Value> {
        let child = self.child(name, options)?;
        let raw = self.context.child_result(&child, retry)?;
        self.decode_output(raw)
    }
}

impl Context<'_> {
    // The only way to start a Go child, as with Go's CallSubOrchestrator. A child
    // without a version gets the worker default.
    pub(super) fn child_action<'a>(
        &self,
        child: &'a ChildCall,
    ) -> Result<impl Fn(i32) -> Action + use<'a>> {
        if let Some(locks) = &self.locks {
            locks.check_sub_orchestration()?;
        }
        let mut fields: std::collections::HashMap<_, _> =
            self.context_fields().clone().into_iter().collect();
        fields.extend(child.context_fields.clone());
        let mut tags = self.workflow.tags.clone();
        tags.extend(child.tags.clone());
        let mut metadata = CreateInstanceRequest::default();
        metadata.add_context_fields(&fields)?;
        metadata.add_tags(&tags)?;
        let parent = self.instance_id.to_owned();
        let default = (!self.child_version.is_empty()).then(|| self.child_version.to_owned());
        Ok(move |id| {
            Action::CreateSubOrchestration(CreateSubOrchestrationAction {
                instance_id: child
                    .instance_id
                    .clone()
                    .unwrap_or_else(|| format!("{parent}:{id:04x}")),
                name: child.name.clone(),
                version: child.version.clone().or_else(|| default.clone()),
                input: child.input.clone(),
                tags: metadata.tags.clone(),
                ..Default::default()
            })
        })
    }

    pub(super) fn child_result(
        &mut self,
        child: &ChildCall,
        retry: Option<&RetryPolicy>,
    ) -> Result<Option<String>> {
        let once = RetryPolicy {
            max_attempts: 1,
            initial_retry_interval_ns: 1,
            ..Default::default()
        };
        let options = RetryOptions::sub_orchestration(retry.unwrap_or(&once))?;
        let action = self.child_action(child)?;
        self.attempts(&child.name, &options, action)?
            .map_err(|(id, details)| {
                let failed = DurableError::TaskFailed {
                    name: child.name.clone(),
                    id,
                    details: Box::new(details),
                };
                let failed = anyhow::Error::new(failed);
                let details = from_error(&failed, |_| Default::default());
                failed.context(OperationFailure(details))
            })
    }
}

pub(crate) fn encode_result(codec: Codec<'_>, payload: &mut Option<String>) -> Result<()> {
    if let Some(raw) = payload.as_deref() {
        *payload = codec.serialize(Some(&serde_json::from_str(raw)?))?;
    }
    Ok(())
}

impl TaskExecutor<'_> {
    /// Execute an inline entity batch. A conversion failure rolls back only
    /// the affected operation and returns a permanent failure for its caller.
    ///
    /// # Errors
    /// Propagates errors creating or closing the batch. Unreadable state fails
    /// only operations that attempt a typed read.
    pub fn entity(
        &self,
        request: crate::wire::EntityBatchRequest,
        token: String,
    ) -> Result<crate::wire::EntityBatchResult> {
        self.entity_with_routes(request, Vec::new(), token)
    }

    pub(crate) fn entity_with_routes(
        &self,
        request: crate::wire::EntityBatchRequest,
        routes: Vec<crate::wire::OperationInfo>,
        token: String,
    ) -> Result<crate::wire::EntityBatchResult> {
        self.entities()
            .execute_with_codec(request, routes, token, None, self.codec)
    }
}

#[path = "task_rewind.rs"]
mod task_rewind;
