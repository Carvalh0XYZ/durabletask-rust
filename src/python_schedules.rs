//! Python scheduled tasks for the SDK entity registry and worker stream.
//! Adapted from durabletask-python/durabletask/scheduled (MIT).
//!
//! Select [crate::schedules::ScheduleWorker::Python] on the client. Configure
//! a [ScheduleWorker], call [ScheduleWorker::start], then [ScheduleWorker::run].
//! Run the target orchestrations on a separate worker. The Python and Go
//! schedule entities use the same address and different operation names.
//! Deploy only one of these protocols per hub.

use crate::{
    Context, EntityId, PythonExecutor, Workflow,
    entity_dispatch::{EntityContext, EntityRegistry, OperationFailure},
    scheduled_models::{
        ScheduleCreationOptions, ScheduleState, ScheduleStatus, ScheduleTime, ScheduleUpdateOptions,
    },
    wire::{
        StartNewOrchestrationAction, TaskFailureDetails, WorkItem, WorkerCapability,
        history_event::EventType as Event, work_item::Request,
    },
    worker_drain::WorkerRun,
    worker_filters::{Admission, Settlement, WorkerIntake},
    worker_options::{Registry, Selection, WorkerOptions, WorkerSubscription},
};
use ScheduleStatus::{Active, Paused, Uninitialized};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, FixedOffset, TimeDelta, Utc};
use prost_types::Timestamp;
use serde_json::Value;

const ENTITY: &str = "schedule";
const RUN: &str = "run_schedule";
pub(crate) const INVALID_TRANSITION: &str =
    "durabletask.scheduled.exceptions.ScheduleInvalidTransitionError";

/// Check a Python schedule mutation, including its requested destination.
#[must_use]
pub fn is_valid_transition(operation: &str, from: ScheduleStatus, to: ScheduleStatus) -> bool {
    match operation {
        "create_schedule" => to == Active,
        "update_schedule" => from != Uninitialized && from == to,
        "pause_schedule" => from == Active && to == Paused,
        "resume_schedule" => from == Paused && to == Active,
        _ => false,
    }
}

fn transition(ctx: &EntityContext<'_>, from: ScheduleStatus, to: ScheduleStatus) -> Result<()> {
    let op = ctx.operation();
    if is_valid_transition(op, from, to) {
        return Ok(());
    }
    let key = ctx.id().key();
    let error_message = format!(
        "Invalid state transition for schedule '{key}': operation '{op}' cannot transition from '{from:?}' to '{to:?}'."
    );
    let details = TaskFailureDetails {
        error_type: INVALID_TRANSITION.into(),
        error_message,
        properties: [
            (
                "scheduleId".into(),
                prost_types::Value::from(key.to_owned()),
            ),
            ("operation".into(), prost_types::Value::from(op.to_owned())),
            (
                "from".into(),
                prost_types::Value::from(f64::from(u8::from(from))),
            ),
            (
                "to".into(),
                prost_types::Value::from(f64::from(u8::from(to))),
            ),
        ]
        .into(),
        ..Default::default()
    };
    Err(OperationFailure(details).into())
}

type Instant = DateTime<FixedOffset>;
fn aware(time: ScheduleTime) -> Instant {
    match time {
        ScheduleTime::Naive(t) => t.and_utc().fixed_offset(),
        ScheduleTime::Aware(t) => t,
    }
}
fn timestamp(t: Instant) -> Timestamp {
    Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}

fn validate(config: &ScheduleCreationOptions, id: &EntityId) -> Result<()> {
    ensure!(
        config.schedule_id() == id.key(),
        "schedule ID does not match entity"
    );
    ensure!(
        config.tags.is_empty() && config.context_fields.is_empty() && config.retry_policy.is_none(),
        "target metadata and retries require a Go schedule worker"
    );
    ensure!(
        config
            .orchestration_instance_id
            .as_deref()
            .is_none_or(|id| !id.starts_with('@')),
        "reserved target instance ID"
    );
    Ok(())
}

fn settings(state: &ScheduleState) -> Result<&ScheduleCreationOptions> {
    Ok(state
        .schedule_configuration
        .as_ref()
        .context("missing schedule configuration")?
        .options())
}

fn signal(ctx: &mut EntityContext<'_>, state: &ScheduleState, when: Option<Instant>) -> Result<()> {
    let target = ctx.id().clone();
    ctx.signal(
        &target,
        RUN,
        Some(Value::String(state.execution_token.clone())),
        when.map(timestamp),
    )
}

// Keep the anchor's offset for Python's isoformat-based instance IDs. Work
// in microseconds so intervals spanning more than i64 nanoseconds are valid.
fn deadline(
    state: &ScheduleState,
    config: &ScheduleCreationOptions,
    now: Instant,
) -> Result<Instant> {
    if let Some(next) = state.next_run_at {
        return Ok(aware(next));
    }
    let start = config
        .start_at
        .or(state.schedule_created_at)
        .map_or(now, aware);
    if start > now {
        return Ok(start);
    }
    if state.last_run_at.is_none() && config.start_immediately_if_late {
        return Ok(now);
    }
    let elapsed = (now - start)
        .num_microseconds()
        .context("schedule elapsed time overflow")?;
    let interval = i64::try_from(config.interval().as_micros())?;
    let delay = TimeDelta::microseconds(interval - elapsed % interval);
    let next = now
        .checked_add_signed(delay)
        .context("schedule deadline overflow")?;
    Ok(next.with_timezone(start.offset()))
}

fn run(ctx: &mut EntityContext<'_>, state: &mut ScheduleState, now: Instant) -> Result<()> {
    if state.status == Uninitialized {
        ctx.delete_state();
        return Ok(());
    }
    let config = settings(state)?;
    if ctx.input::<String>()? != state.execution_token {
        return Ok(());
    }
    ensure!(state.status == Active, "schedule must be active to run");
    if config.end_at.is_some_and(|end| now > aware(end)) {
        state.next_run_at = None;
        ctx.set_state(state)?;
        let target = ctx.id().clone();
        return ctx.signal(&target, "delete", None, None);
    }
    let due = deadline(state, config, now)?;
    let next = if due <= now {
        let at = ScheduleTime::Aware(due);
        let instance_id = config
            .orchestration_instance_id
            .as_ref()
            .filter(|id| !id.is_empty())
            .cloned()
            .unwrap_or_else(|| format!("{}-{at}", config.schedule_id()));
        ctx.start_orchestration(StartNewOrchestrationAction {
            name: config.orchestration_name().to_owned(),
            instance_id,
            input: config
                .orchestration_input
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            ..Default::default()
        })?;
        state.last_run_at = Some(at);
        state.next_run_at = None;
        deadline(state, settings(state)?, now)?
    } else {
        due
    };
    state.next_run_at = Some(ScheduleTime::Aware(next));
    ctx.set_state(state)?;
    signal(ctx, state, Some(next))
}

fn execute(ctx: &mut EntityContext<'_>, clock: Timestamp) -> Result<()> {
    EntityId::python(ENTITY, ctx.id().key())?;
    if ctx.operation() == "delete" {
        ctx.delete_state();
        return Ok(());
    }
    let mut state = ctx.state::<ScheduleState>()?.unwrap_or_default();
    if let Some(config) = &state.schedule_configuration {
        validate(config.options(), ctx.id())?;
    }
    ensure!(
        (0..1_000_000_000).contains(&clock.nanos),
        "invalid schedule clock"
    );
    let now =
        DateTime::<Utc>::from_timestamp(clock.seconds, (u32::try_from(clock.nanos)? / 1000) * 1000)
            .context("invalid schedule clock")?
            .fixed_offset();
    let at = ScheduleTime::Aware(now);
    let rearm = match ctx.operation() {
        "create_schedule" => {
            transition(ctx, state.status, Active)?;
            let config = ctx.input::<ScheduleCreationOptions>()?;
            validate(&config, ctx.id())?;
            state.schedule_configuration = Some(config.try_into()?);
            if state.schedule_created_at.is_some() {
                state.refresh_execution_token();
                state.next_run_at = None;
            } else {
                state.status = Active;
                state.schedule_created_at = Some(at);
            }
            state.schedule_last_modified_at = Some(at);
            true
        }
        "update_schedule" => {
            transition(ctx, state.status, state.status)?;
            let patch = ctx.input::<ScheduleUpdateOptions>()?;
            ensure!(
                patch.tags.is_none()
                    && patch.context_fields.is_none()
                    && patch.retry_policy.is_none(),
                "unsupported Python schedule update"
            );
            let config = state
                .schedule_configuration
                .as_mut()
                .context("missing schedule configuration")?;
            let changed = config.update(patch)?;
            validate(config.options(), ctx.id())?;
            if changed.is_empty() {
                return ctx.set_state(&state);
            }
            if ["start_at", "interval", "start_immediately_if_late"]
                .iter()
                .any(|key| changed.contains(key))
            {
                state.next_run_at = None;
            }
            state.schedule_last_modified_at = Some(at);
            state.refresh_execution_token();
            state.status == Active
        }
        "pause_schedule" => {
            transition(ctx, state.status, Paused)?;
            settings(&state)?;
            state.status = Paused;
            state.next_run_at = None;
            state.refresh_execution_token();
            false
        }
        "resume_schedule" => {
            transition(ctx, state.status, Active)?;
            settings(&state)?;
            state.status = Active;
            state.next_run_at = None;
            true
        }
        RUN => return run(ctx, &mut state, now),
        _ => bail!("unknown schedule operation {}", ctx.operation()),
    };
    ctx.set_state(&state)?;
    if rearm {
        signal(ctx, &state, None)?;
    }
    Ok(())
}

/// Register Python schedule operations using each delivery's operation time.
///
/// # Errors
/// Rejects an existing registration for the schedule entity.
pub fn register_schedule_entity(registry: &mut EntityRegistry) -> Result<()> {
    register_schedule_entity_with_clock(registry, std::convert::identity)
}

/// Register with a clock that maps each operation timestamp to a logical instant.
/// The host remains responsible for delivering the resulting scheduled signals.
///
/// # Errors
/// Rejects a duplicate registration.
pub fn register_schedule_entity_with_clock(
    registry: &mut EntityRegistry,
    clock: impl Fn(Timestamp) -> Timestamp + Send + Sync + 'static,
) -> Result<()> {
    registry.register(ENTITY, move |ctx| {
        let now = clock(ctx.current_time());
        execute(ctx, now)?;
        Ok(None::<()>)
    })
}

/// Python system workflow that awaits a schedule mutation on behalf of a client.
pub struct ScheduleOperation;
impl Workflow for ScheduleOperation {
    const NAME: &'static str = "execute_schedule_operation_orchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let target =
            EntityId::parse_python(input["entity_id"].as_str().context("missing entity ID")?)?;
        ensure!(target.name() == ENTITY, "expected schedule entity");
        let operation = input["operation_name"]
            .as_str()
            .context("missing operation")?;
        ensure!(
            matches!(
                operation,
                "create_schedule"
                    | "update_schedule"
                    | "pause_schedule"
                    | "resume_schedule"
                    | "delete"
            ),
            "unsupported client mutation"
        );
        ctx.call_entity(
            &target,
            operation,
            input.get("input").filter(|v| !v.is_null()),
        )
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("schedule worker has no activities")
    }
}

/// A dedicated worker for the Python schedule system workflow and entity.
/// Its subscription excludes user orchestrations, activities and other entities.
#[derive(Default)]
pub struct ScheduleWorker {
    options: WorkerOptions,
    entities: EntityRegistry,
    active: Option<Admission<'static>>,
}
impl ScheduleWorker {
    /// Inspect configured capability codes before or after start.
    #[must_use]
    pub fn capabilities(&self) -> &[i32] {
        &self.options.capabilities
    }

    /// Register both system handlers and advertise scheduled task support.
    ///
    /// # Errors
    /// Rejects registration after the worker starts.
    pub fn configure_scheduled_tasks(&mut self) -> Result<()> {
        self.add_capability(WorkerCapability::ScheduledTasks)
    }

    /// Add a supported capability once, installing its handlers as needed.
    ///
    /// # Errors
    /// Rejects changes after start and capabilities without a matching handler.
    pub fn add_capability(&mut self, feature: WorkerCapability) -> Result<()> {
        ensure!(
            self.active.is_none(),
            "capabilities cannot be added while the worker is running"
        );
        let code = i32::from(feature);
        if self.options.capabilities.contains(&code) {
            return Ok(());
        }
        match feature {
            WorkerCapability::ScheduledTasks => register_schedule_entity(&mut self.entities)?,
            WorkerCapability::HistoryStreaming => {}
            _ => bail!("unsupported schedule worker capability"),
        }
        self.options.capabilities.push(code);
        Ok(())
    }

    /// Start local dispatch and freeze the remote subscription without opening a connection.
    ///
    /// # Errors
    /// Rejects duplicate starts, missing handlers and invalid worker settings.
    pub fn start(&mut self) -> Result<&WorkerSubscription> {
        ensure!(self.active.is_none(), "schedule worker already started");
        ensure!(
            self.entities.names().any(|n| n == ENTITY),
            "configure scheduled tasks before starting"
        );
        self.options.selection = Selection::Automatic;
        // Clients may stamp operations with a default version. Select by name, as Python does.
        self.options.policy = crate::worker_options::VersionPolicy::default();
        let registry = Registry {
            orchestrations: &[(ScheduleOperation::NAME, ScheduleOperation::VERSION)],
            entities: &[ENTITY],
            activities: &[],
        };
        let admission = Admission::new(self.options.clone(), registry, None)?;
        Ok(&self.active.insert(admission).subscription)
    }

    /// Dispatch one admitted delivery after the host has hydrated any streamed history.
    /// Use [Self::run] for SDK-managed admission and lease settlement.
    ///
    /// # Errors
    /// Rejects inactive dispatch and unsupported work. Propagates replay errors.
    pub fn execute_admitted(&self, item: WorkItem) -> Result<Settlement> {
        let admission = self
            .active
            .as_ref()
            .context("schedule worker has not started")?;
        let routing = &admission.subscription.routing;
        let allowed = match item.request.as_ref().context("missing work request")? {
            Request::EntityRequest(batch) => Some(&batch.instance_id),
            Request::EntityRequestV2(batch) => Some(&batch.instance_id),
            Request::OrchestratorRequest(_) => None,
            _ => bail!("unsupported scheduled work item"),
        };
        if let Some(id) = allowed {
            let target = EntityId::parse_python(id)?;
            ensure!(routing.entity(target.name()), "unexpected entity target");
            return Settlement::execute_entity(item, &self.entities);
        }
        let Some(Request::OrchestratorRequest(request)) = item.request else {
            unreachable!()
        };
        // Admission ignores case, but the Python registry does not. Another
        // spelling is another worker's registration, at every version.
        let mut events = request.new_events.iter().chain(&request.past_events);
        let name = events.find_map(|e| match &e.event_type {
            Some(Event::ExecutionStarted(start)) => Some(start.name.as_str()),
            _ => None,
        });
        if name.is_some_and(|name| name != ScheduleOperation::NAME) {
            return Ok(Settlement::Abandon(WorkItem {
                completion_token: item.completion_token,
                request: Some(Request::OrchestratorRequest(request)),
            }));
        }
        let mut response =
            PythonExecutor::default().execute_by_name(&ScheduleOperation, request)?;
        response.completion_token = item.completion_token;
        Ok(Settlement::Orchestration(response))
    }

    /// Serve the prepared subscription on one stream until drained or disconnected.
    /// Supply an SDK client and the run half of [crate::worker_drain::worker_run].
    ///
    /// # Errors
    /// Rejects an inactive worker and propagates stream, replay and settlement errors.
    pub async fn run(
        self,
        io: &mut impl WorkerIntake,
        worker_id: &str,
        run: WorkerRun,
    ) -> Result<()> {
        let admission = self
            .active
            .as_ref()
            .context("schedule worker has not started")?;
        admission
            .run(
                io,
                worker_id,
                run,
                async |item| self.execute_admitted(item),
                |_| true,
            )
            .await
    }
}
