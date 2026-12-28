//! Python-compatible orchestration and entity execution for DTS and local tests.
//!
//! For scheduler deliveries use [replay_dts_workflow] or [replay_dts_entities].
//! For in-process tests use [LocalHub].
//!
//! Register SDK workflows and entity handlers, then drive the clock explicitly.
//! No network transport or background worker is created. Use local, deterministic
//! handlers. A scheduling error stops the hub to prevent reissuing partial work.
//! Adapted from durabletask-python/durabletask/testing/in_memory_backend.py (MIT).

use crate::{
    EntityId, InstanceIdQuery, OrchestrationQuery, Purge, PurgeResult, PythonExecutor, Workflow,
    activity_context::ActivityHost,
    entity_dispatch::EntityRegistry,
    entity_query::EntityQuery as EntityFilter,
    entity_turns::{PythonEntity, PythonEntityExecutor},
    executor_turns::{EntityWorkflow, replay_entities},
    memory_query,
    python_codec::to_json,
    wire::{
        history_event::EventType as Event, operation_action::OperationActionType as Effect,
        operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action,
        purge_instances_request::Request as Selection,
        send_entity_message_action::EntityMessageType as Message, *,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, SecondsFormat};
use prost_types::Timestamp;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use uuid::Uuid;

/// Compute an absolute UTC entity signal deadline from a scheduler clock.
/// The client and replay paths can use the same clock without reading host time.
///
/// # Errors
/// Rejects malformed protobuf timestamps and deadlines outside years 1 through 9999.
pub fn signal_deadline(
    origin: Timestamp,
    delay: std::time::Duration,
) -> Result<crate::scheduled_models::ScheduleTime> {
    use crate::scheduled_models::ScheduleTime;

    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&origin.seconds)
            && (0..1_000_000_000).contains(&origin.nanos),
        "invalid signal clock"
    );
    let start = DateTime::from_timestamp(origin.seconds, origin.nanos.try_into()?)
        .context("invalid signal clock")?;
    let due = start
        .checked_add_signed(chrono::TimeDelta::from_std(delay)?)
        .context("signal deadline overflow")?;
    ensure!(
        due.timestamp() <= 253_402_300_799,
        "signal deadline outside protobuf range"
    );
    Ok(ScheduleTime::Aware(due.fixed_offset()))
}

trait Handler {
    fn webjobs(&self) -> bool {
        false
    }
    fn version(&self) -> &str;
    fn replay(&self, request: OrchestratorRequest) -> Result<OrchestratorResponse>;
    fn execute(&self, request: ActivityRequest) -> Result<ActivityResponse>;
}
impl<W: Workflow> Handler for W {
    fn version(&self) -> &str {
        W::VERSION
    }
    fn replay(&self, request: OrchestratorRequest) -> Result<OrchestratorResponse> {
        PythonExecutor::default().execute(self, request)
    }
    fn execute(&self, request: ActivityRequest) -> Result<ActivityResponse> {
        ensure!(
            W::ACTIVITIES.contains(&request.name.as_str()),
            "unregistered activity"
        );
        ActivityHost::default().execute(request, |ctx, input| {
            self.activity(
                ctx.activity.instance_id,
                ctx.activity.task_id,
                ctx.activity.name,
                input,
            )
        })
    }
}

struct EntityHandler<W>(W);
impl<W: EntityWorkflow> Handler for EntityHandler<W> {
    fn webjobs(&self) -> bool {
        true
    }
    fn version(&self) -> &str {
        W::VERSION
    }
    fn replay(&self, request: OrchestratorRequest) -> Result<OrchestratorResponse> {
        replay_entities(&self.0, request, || Ok(()), &mut |_, _| {})
    }
    fn execute(&self, _: ActivityRequest) -> Result<ActivityResponse> {
        bail!("entity-only workflow cannot dispatch activities")
    }
}

type Moment = (i64, i32);
fn time(t: Timestamp) -> Moment {
    (t.seconds, t.nanos)
}
fn valid(t: Timestamp) -> Result<()> {
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
            && (0..1_000_000_000).contains(&t.nanos)
            && t.nanos % 1000 == 0,
        "expected a valid microsecond timestamp"
    );
    Ok(())
}
fn record(at: Timestamp, id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(at),
        event_type: Some(event),
    }
}
struct Execution {
    state: OrchestrationState,
    history: Vec<HistoryEvent>,
    // Purge follows the original start across rewinds. A replacement with
    // the same instance ID starts a separate family of executions.
    first_execution: Uuid,
    parent_first_execution: Option<Uuid>,
}
impl Execution {
    fn identity(&self) -> OrchestrationInstance {
        OrchestrationInstance {
            instance_id: self.state.instance_id.clone(),
            execution_id: self.state.execution_id.clone(),
        }
    }

    // The start event binds the child to one parent execution. Rewind
    // rewrites this link for each retained child in the failed chain.
    fn current_parent(&self, runs: &BTreeMap<String, Execution>) -> Option<(&str, i32)> {
        let id = self.state.parent_instance_id.as_deref()?;
        let parent = self
            .history
            .iter()
            .find_map(|record| match &record.event_type {
                Some(Event::ExecutionStarted(start)) => start.parent_instance.as_ref(),
                _ => None,
            })?;
        let owner = parent.orchestration_instance.as_ref()?;
        (owner.instance_id == id
            && owner.execution_id.is_some()
            && owner.execution_id == runs.get(id)?.state.execution_id)
            .then_some((id, parent.task_scheduled_id))
    }
}
enum Work {
    Replay(String, Vec<HistoryEvent>),
    Signal(SignalEntityRequest),
    Grant(EntityLockRequestedEvent),
    Call(String, i32, Box<EntityOperationCalledEvent>, bool),
}

/// An isolated, single-threaded scheduler for registered Rust workflows.
///
/// Each public submission runs until no work is ready. Future timers and
/// signals stay queued until [Self::advance_to]. No wall clock is consulted
/// for scheduling. The SDK entity handler still receives its native host time.
///
/// # Examples
/// ```
/// # fn example() -> anyhow::Result<()> {
/// use durabletask::python_workflows::LocalHub;
/// let mut hub = LocalHub::new(prost_types::Timestamp::default(), 100)?;
/// hub.advance_to(prost_types::Timestamp { seconds: 60, nanos: 0 })?;
/// # Ok(())
/// # }
/// ```
pub struct LocalHub {
    now: Timestamp,
    budget: usize,
    stopped: bool,
    workflows: HashMap<String, Box<dyn Handler>>,
    runs: BTreeMap<String, Execution>,
    functions: Option<EntityRegistry>,
    classes: HashMap<String, PythonEntityExecutor>,
    records: BTreeMap<String, EntityMetadata>,
    sections: HashMap<String, String>,
    blocked: VecDeque<Work>,
    ready: VecDeque<Work>,
    future: BTreeMap<Moment, Vec<Work>>,
}

impl LocalHub {
    /// Set the initial clock and the maximum ready deliveries per public submission.
    ///
    /// # Errors
    /// Rejects an invalid or sub-microsecond time or a zero delivery budget.
    pub fn new(now: Timestamp, budget: usize) -> Result<Self> {
        valid(now)?;
        ensure!(budget > 0, "empty delivery budget");
        Ok(Self {
            now,
            budget,
            stopped: false,
            workflows: HashMap::new(),
            runs: BTreeMap::new(),
            functions: None,
            classes: HashMap::new(),
            records: BTreeMap::new(),
            sections: HashMap::new(),
            blocked: VecDeque::new(),
            ready: VecDeque::new(),
            future: BTreeMap::new(),
        })
    }

    /// Register one version of a workflow and its activity handlers.
    ///
    /// # Errors
    /// Rejects empty or repeated workflow names.
    pub fn register<W: Workflow + 'static>(&mut self, workflow: W) -> Result<()> {
        ensure!(
            !W::NAME.is_empty() && !self.workflows.contains_key(W::NAME),
            "invalid or duplicate workflow name"
        );
        self.workflows.insert(W::NAME.into(), Box::new(workflow));
        Ok(())
    }

    /// Register an entity-only workflow with WebJobs correlation and lock cleanup.
    ///
    /// # Errors
    /// Rejects duplicate or empty names and unsupported activity registrations.
    pub fn register_entity_workflow<W: EntityWorkflow + 'static>(
        &mut self,
        workflow: W,
    ) -> Result<()> {
        ensure!(
            !W::NAME.is_empty()
                && W::ACTIVITIES.is_empty()
                && !self.workflows.contains_key(W::NAME),
            "invalid entity workflow registration"
        );
        self.workflows
            .insert(W::NAME.into(), Box::new(EntityHandler(workflow)));
        Ok(())
    }

    /// Install a function registry without replacing a prior registration.
    ///
    /// # Errors
    /// Rejects wildcards, duplicate installation and name collisions with classes.
    pub fn entities(&mut self, registry: EntityRegistry) -> Result<()> {
        ensure!(
            self.functions.is_none()
                && registry
                    .names()
                    .all(|name| name != "*" && !self.classes.contains_key(name)),
            "conflicting entity registry"
        );
        self.functions = Some(registry);
        Ok(())
    }

    /// Register a Python-style class using the SDK method dispatcher.
    ///
    /// # Errors
    /// Rejects duplicate or invalid entity names.
    pub fn class(&mut self, name: &str, entity: impl PythonEntity) -> Result<()> {
        let key = EntityId::python(name, "registration")?;
        ensure!(
            !self.registered(key.name()) && name != "*",
            "duplicate or wildcard class"
        );
        self.classes
            .insert(key.name().into(), PythonEntityExecutor::new(name, entity)?);
        Ok(())
    }
    fn registered(&self, name: &str) -> bool {
        self.classes.contains_key(name)
            || self
                .functions
                .as_ref()
                .is_some_and(|f| f.names().any(|n| n == name))
    }

    /// Schedule a workflow and run all ready local deliveries.
    ///
    /// # Errors
    /// Rejects invalid IDs, missing registrations, replay faults and exhausted budgets.
    pub fn start(&mut self, name: &str, id: &str, input: Value) -> Result<()> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        let version = self
            .workflows
            .get(name)
            .context("unregistered workflow")?
            .version();
        let start = ExecutionStartedEvent {
            name: name.into(),
            version: (!version.is_empty()).then(|| version.into()),
            input: (!input.is_null()).then(|| to_json(&input)).transpose()?,
            ..Default::default()
        };
        self.enqueue_start(id, start)?;
        self.drive(self.now)
    }
    fn enqueue_start(&mut self, id: &str, mut start: ExecutionStartedEvent) -> Result<()> {
        ensure!(
            !id.is_empty() && !id.starts_with('@') && !self.runs.contains_key(id),
            "invalid or duplicate workflow instance"
        );
        let handler = self
            .workflows
            .get(&start.name)
            .context("unregistered workflow")?;
        ensure!(
            start.version.as_deref().unwrap_or_default() == handler.version(),
            "unregistered workflow version"
        );
        let first_execution = Uuid::new_v4();
        let execution_id = Some(first_execution.to_string());
        start.orchestration_instance = Some(OrchestrationInstance {
            instance_id: id.into(),
            execution_id: execution_id.clone(),
        });
        let parent = start
            .parent_instance
            .as_ref()
            .and_then(|p| p.orchestration_instance.as_ref());
        let parent_first_execution = parent
            .map(|owner| {
                let run = self
                    .runs
                    .get(&owner.instance_id)
                    .context("missing parent")?;
                ensure!(run.state.execution_id == owner.execution_id, "stale parent");
                Ok::<_, anyhow::Error>(run.first_execution)
            })
            .transpose()?;
        let state = OrchestrationState {
            instance_id: id.into(),
            execution_id,
            name: start.name.clone(),
            version: start.version.clone(),
            input: start.input.clone(),
            tags: start.tags.clone(),
            created_timestamp: Some(self.now),
            last_updated_timestamp: Some(self.now),
            orchestration_status: OrchestrationStatus::Running.into(),
            parent_instance_id: parent.map(|i| i.instance_id.clone()),
            ..Default::default()
        };
        self.runs.insert(
            id.into(),
            Execution {
                state,
                history: Vec::new(),
                first_execution,
                parent_first_execution,
            },
        );
        self.ready.push_back(Work::Replay(
            id.into(),
            vec![record(self.now, -1, Event::ExecutionStarted(start))],
        ));
        Ok(())
    }

    /// Deliver an external event to an active workflow.
    ///
    /// # Errors
    /// Rejects unknown or completed instances, missing names and local dispatch errors.
    pub fn raise(&mut self, id: &str, name: &str, data: Value) -> Result<()> {
        ensure!(
            !self.stopped
                && !name.is_empty()
                && self
                    .state(id)
                    .is_some_and(|s| s.completed_timestamp.is_none()),
            "inactive workflow or invalid event"
        );
        ensure!(
            !self.blocked.iter().any(|work| match work {
                Work::Grant(request) =>
                    request.parent_instance_id.as_deref() == Some(id)
                        && name.eq_ignore_ascii_case(&request.critical_section_id),
                Work::Call(owner, _, call, true) =>
                    owner == id && name.eq_ignore_ascii_case(&call.request_id),
                _ => false,
            }),
            "reserved entity correlation"
        );
        let event = Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: Some(to_json(&data)?),
        });
        self.ready
            .push_back(Work::Replay(id.into(), vec![record(self.now, -1, event)]));
        self.drive(self.now)
    }

    /// Send a client signal immediately or at its scheduled time.
    ///
    /// # Errors
    /// Rejects invalid requests, unregistered targets and local dispatch errors.
    pub fn signal(&mut self, request: SignalEntityRequest) -> Result<()> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        self.enqueue_signal(request)?;
        self.drive(self.now)
    }
    fn enqueue_signal(&mut self, mut request: SignalEntityRequest) -> Result<()> {
        let id = EntityId::parse_python(&request.instance_id)?;
        ensure!(
            self.registered(id.name()) && !request.name.is_empty(),
            "unknown entity or missing operation"
        );
        Uuid::parse_str(&request.request_id)?;
        request.instance_id = id.to_string();
        self.enqueue(
            request.scheduled_time.unwrap_or(self.now),
            Work::Signal(request),
        )
    }
    fn enqueue(&mut self, at: Timestamp, work: Work) -> Result<()> {
        valid(at)?;
        if time(at) <= time(self.now) {
            self.ready.push_back(work);
        } else {
            self.future.entry(time(at)).or_default().push(work);
        }
        Ok(())
    }

    /// Advance through each due deadline, delivering ties in insertion order.
    ///
    /// # Errors
    /// Rejects backward or invalid times, unsupported work, failed dispatch and budget exhaustion.
    pub fn advance_to(&mut self, at: Timestamp) -> Result<()> {
        valid(at)?;
        ensure!(time(at) >= time(self.now), "cannot reverse the local clock");
        self.drive(at)
    }

    fn drive(&mut self, until: Timestamp) -> Result<()> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        self.stopped = true;
        let mut remaining = self.budget;
        loop {
            if let Some(work) = self.ready.pop_front() {
                remaining = remaining
                    .checked_sub(1)
                    .context("local delivery budget exhausted")?;
                match work {
                    Work::Replay(id, events) => self.turn(&id, events)?,
                    Work::Grant(request) => self.grant(request)?,
                    Work::Call(owner, task, call, legacy) => {
                        self.deliver_call(owner, task, *call, legacy)?
                    }
                    Work::Signal(signal) => {
                        if self.sections.contains_key(&signal.instance_id) {
                            self.blocked.push_back(Work::Signal(signal));
                            continue;
                        }
                        let target = signal.instance_id;
                        let event = Event::EntityOperationSignaled(EntityOperationSignaledEvent {
                            request_id: signal.request_id,
                            operation: signal.name,
                            input: signal.input,
                            target_instance_id: Some(target.clone()),
                            scheduled_time: signal.scheduled_time,
                            ..Default::default()
                        });
                        if let Outcome::Failure(failure) = self.operation(&target, event)? {
                            bail!(
                                "entity signal failed: {}",
                                failure
                                    .failure_details
                                    .context("missing failure")?
                                    .error_message
                            );
                        }
                    }
                }
            } else if self
                .future
                .first_key_value()
                .is_some_and(|(at, _)| *at <= time(until))
            {
                let ((seconds, nanos), batch) =
                    self.future.pop_first().context("missing deadline")?;
                self.now = Timestamp { seconds, nanos };
                self.ready.extend(batch);
            } else {
                break;
            }
        }
        self.now = until;
        self.stopped = false;
        Ok(())
    }

    fn turn(&mut self, id: &str, mut events: Vec<HistoryEvent>) -> Result<()> {
        let at = self.now;
        let run = self.runs.get_mut(id).context("missing workflow")?;
        if run.state.completed_timestamp.is_some() {
            return Ok(());
        }
        let handler = self
            .workflows
            .get(&run.state.name)
            .context("missing workflow registration")?;
        events.insert(
            0,
            record(at, -1, Event::OrchestratorStarted(Default::default())),
        );
        let request = OrchestratorRequest {
            instance_id: id.into(),
            execution_id: run.state.execution_id.clone(),
            past_events: run.history.clone(),
            new_events: events.clone(),
            entity_parameters: Some(OrchestratorEntityParameters {
                entity_message_reorder_window: Some(Default::default()),
            }),
            ..Default::default()
        };
        let legacy = handler.webjobs();
        let response = handler.replay(request)?;
        run.history.extend(events);
        run.state.last_updated_timestamp = Some(at);
        run.state.custom_status = response.custom_status;
        let mut replies = Vec::new();
        for action in response.actions {
            let task = action.id;
            match action
                .orchestrator_action_type
                .context("missing local action")?
            {
                Action::ScheduleTask(a) => {
                    let req = ActivityRequest {
                        name: a.name.clone(),
                        version: a.version.clone(),
                        input: a.input.clone(),
                        tags: a.tags.clone(),
                        task_id: task,
                        orchestration_instance: Some(self.runs[id].identity()),
                        timestamp: Some(at),
                        ..Default::default()
                    };
                    self.marker(
                        id,
                        task,
                        Event::TaskScheduled(TaskScheduledEvent {
                            name: a.name,
                            input: a.input,
                            version: a.version,
                            tags: a.tags,
                            parent_trace_context: a.parent_trace_context,
                        }),
                    )?;
                    let name = &self.runs[id].state.name;
                    let result = self.workflows[name].execute(req)?;
                    let outcome = if let Some(failure) = result.failure_details {
                        Event::TaskFailed(TaskFailedEvent {
                            task_scheduled_id: task,
                            failure_details: Some(failure),
                        })
                    } else {
                        Event::TaskCompleted(TaskCompletedEvent {
                            task_scheduled_id: task,
                            result: result.result,
                        })
                    };
                    replies.push(record(at, -1, outcome));
                }
                Action::CreateTimer(t) => {
                    let deadline = t.fire_at.context("missing timer deadline")?;
                    self.marker(
                        id,
                        task,
                        Event::TimerCreated(TimerCreatedEvent {
                            fire_at: Some(deadline),
                        }),
                    )?;
                    let fired = record(
                        deadline,
                        -1,
                        Event::TimerFired(TimerFiredEvent {
                            timer_id: task,
                            fire_at: Some(deadline),
                        }),
                    );
                    self.enqueue(deadline, Work::Replay(id.into(), vec![fired]))?;
                }
                Action::CreateSubOrchestration(child) => {
                    let parent = ParentInstanceInfo {
                        task_scheduled_id: task,
                        orchestration_instance: Some(self.runs[id].identity()),
                        name: Some(self.runs[id].state.name.clone()),
                        version: self.runs[id].state.version.clone(),
                    };
                    self.marker(
                        id,
                        task,
                        Event::SubOrchestrationInstanceCreated(
                            SubOrchestrationInstanceCreatedEvent {
                                instance_id: child.instance_id.clone(),
                                name: child.name.clone(),
                                version: child.version.clone(),
                                input: child.input.clone(),
                                tags: child.tags.clone(),
                                parent_trace_context: child.parent_trace_context,
                            },
                        ),
                    )?;
                    self.enqueue_start(
                        &child.instance_id,
                        ExecutionStartedEvent {
                            name: child.name,
                            version: child.version,
                            input: child.input,
                            parent_instance: Some(parent),
                            tags: child.tags,
                            ..Default::default()
                        },
                    )?;
                }
                Action::SendEntityMessage(send) => match send
                    .entity_message_type
                    .context("missing entity action")?
                {
                    Message::EntityOperationSignaled(s) => {
                        ensure!(
                            !s.target_instance_id
                                .as_deref()
                                .is_some_and(|target| self.lock_owner(target) == Some(id)),
                            "owner cannot signal locked member"
                        );
                        self.marker(id, task, Event::EntityOperationSignaled(s.clone()))?;
                        self.enqueue_signal(SignalEntityRequest {
                            instance_id: s.target_instance_id.context("missing signal target")?,
                            name: s.operation,
                            input: s.input,
                            request_id: s.request_id,
                            scheduled_time: s.scheduled_time,
                            ..Default::default()
                        })?;
                    }
                    Message::EntityOperationCalled(c) => {
                        ensure!(
                            c.parent_instance_id.as_deref() == Some(id)
                                && c.scheduled_time.is_none(),
                            "invalid local call"
                        );
                        let target = c
                            .target_instance_id
                            .clone()
                            .context("missing call target")?;
                        if legacy {
                            self.sent(id, task, &target, Some(&c.request_id))?;
                        } else {
                            self.marker(id, task, Event::EntityOperationCalled(c.clone()))?;
                        }
                        self.ready
                            .push_back(Work::Call(id.into(), task, Box::new(c), legacy));
                    }
                    Message::EntityLockRequested(r) => {
                        ensure!(
                            legacy
                                && r.parent_instance_id.as_deref() == Some(id)
                                && r.position == 0,
                            "invalid lock requester"
                        );
                        let target = r.lock_set.first().context("empty lock set")?;
                        self.sent(id, task, target, Some(&r.critical_section_id))?;
                        self.ready.push_back(Work::Grant(r));
                    }
                    Message::EntityUnlockSent(r) => {
                        let target = r.target_instance_id.context("missing unlock target")?;
                        ensure!(
                            legacy
                                && r.parent_instance_id.as_deref() == Some(id)
                                && self.lock_owner(&target) == Some(id)
                                && self.sections.get(&target) == Some(&r.critical_section_id),
                            "invalid lock release"
                        );
                        self.sent(id, task, &target, None)?;
                        self.sections.remove(&target);
                        self.records
                            .get_mut(&target)
                            .context("missing locked entity")?
                            .locked_by = None;
                        self.ready.append(&mut self.blocked);
                    }
                },
                Action::CompleteOrchestration(done) => self.finish(id, done)?,
                _ => bail!("unsupported local workflow action"),
            }
        }
        if !replies.is_empty() {
            self.ready.push_back(Work::Replay(id.into(), replies));
        }
        Ok(())
    }

    fn marker(&mut self, id: &str, task: i32, event: Event) -> Result<()> {
        self.runs
            .get_mut(id)
            .context("missing workflow")?
            .history
            .push(record(self.now, task, event));
        Ok(())
    }

    fn finish(&mut self, id: &str, done: CompleteOrchestrationAction) -> Result<()> {
        ensure!(
            !self
                .records
                .values()
                .any(|row| row.locked_by.as_deref() == Some(id)),
            "terminal workflow retained a lock"
        );
        let status = OrchestrationStatus::try_from(done.orchestration_status)?;
        ensure!(
            status.is_complete(),
            "unsupported nonterminal local completion"
        );
        let run = self
            .runs
            .get_mut(id)
            .context("missing completed workflow")?;
        run.state.orchestration_status = done.orchestration_status;
        run.state.output = done.result;
        run.state.failure_details = done.failure_details;
        run.state.completed_timestamp = Some(self.now);
        run.history.push(record(
            self.now,
            -1,
            Event::ExecutionCompleted(ExecutionCompletedEvent {
                orchestration_status: done.orchestration_status,
                result: run.state.output.clone(),
                failure_details: run.state.failure_details.clone(),
            }),
        ));
        let run = &self.runs[id];
        if let Some((parent, task)) = run.current_parent(&self.runs) {
            let outcome = if status == OrchestrationStatus::Completed {
                Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                    task_scheduled_id: task,
                    result: run.state.output.clone(),
                })
            } else {
                Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                    task_scheduled_id: task,
                    failure_details: run.state.failure_details.clone(),
                })
            };
            self.ready.push_back(Work::Replay(
                parent.to_owned(),
                vec![record(self.now, -1, outcome)],
            ));
        }
        self.future.retain(|_, batch| {
            batch.retain(|work| !matches!(work,Work::Replay(owner,_) if owner==id));
            !batch.is_empty()
        });
        Ok(())
    }

    fn operation(&mut self, target: &str, event: Event) -> Result<Outcome> {
        let id = EntityId::parse_python(target)?;
        ensure!(self.registered(id.name()), "unregistered entity");
        let request = EntityRequest {
            instance_id: id.to_string(),
            entity_state: self.entity(&id).and_then(|m| m.serialized_state.clone()),
            operation_requests: vec![record(self.now, -1, event)],
            ..Default::default()
        };
        let (batch, _) = request.into_batch()?;
        let mut result = if let Some(class) = self.classes.get(id.name()) {
            class.execute(batch, String::new())?
        } else {
            self.functions
                .as_ref()
                .context("missing registry")?
                .execute(batch, String::new())?
        };
        ensure!(
            result.results.len() == 1 && result.failure_details.is_none(),
            "invalid entity batch outcome"
        );
        let outcome = result
            .results
            .pop()
            .and_then(|r| r.result_type)
            .context("missing entity outcome")?;
        let locked_by = self.lock_owner(&id.to_string()).map(str::to_owned);
        self.records.insert(
            id.to_string(),
            EntityMetadata {
                instance_id: id.to_string(),
                locked_by,
                serialized_state: result.entity_state,
                last_modified_time: Some(self.now),
                ..Default::default()
            },
        );
        for action in result.actions {
            match action
                .operation_action_type
                .context("missing entity effect")?
            {
                Effect::SendSignal(s) => self.enqueue_signal(SignalEntityRequest {
                    instance_id: s.instance_id,
                    name: s.name,
                    input: s.input,
                    scheduled_time: s.scheduled_time,
                    request_id: Uuid::new_v4().to_string(),
                    ..Default::default()
                })?,
                Effect::StartNewOrchestration(start) => {
                    ensure!(
                        start.scheduled_time.is_none(),
                        "delayed workflow start unsupported"
                    );
                    self.enqueue_start(
                        &start.instance_id,
                        ExecutionStartedEvent {
                            name: start.name,
                            version: start.version,
                            input: start.input,
                            tags: start.tags,
                            ..Default::default()
                        },
                    )?;
                }
            }
        }
        Ok(outcome)
    }

    /// Read the current state, including encoded payloads.
    #[must_use]
    pub fn state(&self, id: &str) -> Option<&OrchestrationState> {
        self.runs.get(id).map(|r| &r.state)
    }

    /// Inspect the original sequence of committed replay records.
    #[must_use]
    pub fn history(&self, id: &str) -> Option<&[HistoryEvent]> {
        self.runs.get(id).map(|r| r.history.as_slice())
    }

    /// Read an entity record, including an empty transient record.
    #[must_use]
    pub fn entity(&self, id: &EntityId) -> Option<&EntityMetadata> {
        self.records.get(&id.to_string())
    }

    /// Read all matching entity pages with Python prefix and projection rules.
    ///
    /// # Errors
    /// Rejects malformed filters and invalid continuation tokens.
    pub async fn query_entities(&self, query: &EntityFilter) -> Result<Vec<EntityMetadata>> {
        let rows: Vec<_> = self.records.values().cloned().collect();
        query
            .execute_all(async |request| memory_query::query_entities(&rows, request))
            .await
    }

    /// Remove empty transient records while preserving deferred signal targets.
    ///
    /// # Errors
    /// Rejects a stopped hub or an unrepresentable removal count.
    pub fn clean_empty(&mut self) -> Result<CleanEntityStorageResponse> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        let pending: HashSet<_> = self
            .future
            .values()
            .flatten()
            .filter_map(|work| match work {
                Work::Signal(signal) => Some(signal.instance_id.as_str()),
                Work::Replay(..) | Work::Call(..) | Work::Grant(_) => None,
            })
            .collect();
        let keep = |row: &EntityMetadata| {
            row.locked_by.is_some()
                || row.serialized_state.is_some()
                || pending.contains(row.instance_id.as_str())
        };
        let count = i32::try_from(self.records.values().filter(|r| !keep(r)).count())?;
        self.records.retain(|_, row| keep(row));
        Ok(CleanEntityStorageResponse {
            empty_entities_removed: count,
            ..Default::default()
        })
    }

    /// Collect matching states from every local page.
    ///
    /// # Errors
    /// Rejects unsupported hub scoping, invalid timestamps and malformed cursors.
    pub async fn query(&self, query: &OrchestrationQuery) -> Result<Vec<OrchestrationState>> {
        self.query_with(query, |_| {}).await
    }

    /// Collect states and report each nonempty continuation token to an observer.
    ///
    /// # Errors
    /// Propagates the same filter and cursor errors as [Self::query].
    pub async fn query_with(
        &self,
        query: &OrchestrationQuery,
        mut cursor: impl FnMut(&str),
    ) -> Result<Vec<OrchestrationState>> {
        // The Python backend excludes the upper endpoint. The shared pager includes it.
        let rows: Vec<_> = self
            .runs
            .values()
            .filter(|r| {
                query.created_time_to.is_none_or(|to| {
                    r.state
                        .created_timestamp
                        .is_some_and(|t| time(t) < time(to))
                })
            })
            .map(|r| r.state.clone())
            .collect();
        query
            .execute_all(async |request| {
                let page = memory_query::query_instances(&rows, request)?;
                if let Some(token) = page.continuation_token.as_deref() {
                    cursor(token);
                }
                Ok(page)
            })
            .await
    }

    /// List terminal IDs in completion order with the Python ISO timestamp and ID cursor.
    ///
    /// # Errors
    /// Rejects invalid filters, malformed cursors and out-of-range completion times.
    pub async fn list_ids(&self, query: &InstanceIdQuery) -> Result<ListInstanceIdsResponse> {
        query
            .execute(async |request| {
                let cursor = request
                    .last_instance_key
                    .as_deref()
                    .map(|key| -> Result<_> {
                        let (stamp, id) =
                            key.split_once('|').context("invalid completion cursor")?;
                        ensure!(!id.is_empty(), "empty cursor ID");
                        let dt = DateTime::parse_from_rfc3339(stamp)?;
                        Ok((
                            (dt.timestamp(), i32::try_from(dt.timestamp_subsec_nanos())?),
                            id,
                        ))
                    })
                    .transpose()?;
                let mut rows: Vec<_> = self
                    .runs
                    .values()
                    .filter_map(|run| {
                        let s = &run.state;
                        let key = (time(s.completed_timestamp?), s.instance_id.as_str());
                        ((request.runtime_status.is_empty()
                            || request.runtime_status.contains(&s.orchestration_status))
                            && request.completed_time_from.is_none_or(|t| key.0 >= time(t))
                            && request.completed_time_to.is_none_or(|t| key.0 < time(t))
                            && cursor.is_none_or(|prev| key > prev))
                        .then_some(key)
                    })
                    .collect();
                rows.sort_unstable();
                let limit = usize::try_from(request.page_size)?;
                let last_instance_key = if rows.len() > limit {
                    let ((seconds, nanos), id) = rows[limit - 1];
                    let dt = DateTime::from_timestamp(seconds, u32::try_from(nanos)?)
                        .context("invalid completion time")?;
                    Some(format!(
                        "{}|{id}",
                        dt.to_rfc3339_opts(
                            if nanos == 0 {
                                SecondsFormat::Secs
                            } else {
                                SecondsFormat::Micros
                            },
                            false
                        )
                    ))
                } else {
                    None
                };
                let instance_ids = rows
                    .into_iter()
                    .take(limit)
                    .map(|(_, id)| id.to_owned())
                    .collect();
                Ok(ListInstanceIdsResponse {
                    instance_ids,
                    last_instance_key,
                })
            })
            .await
    }

    /// Delete terminal instances matching a single ID or half-open creation window.
    ///
    /// # Errors
    /// Rejects invalid selections, timeouts, reversed windows and count overflow.
    pub fn purge(&mut self, selection: Purge) -> Result<PurgeResult> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        let request = selection.into_request()?;
        let filter = request.request.context("missing purge selection")?;
        if let Selection::PurgeInstanceFilter(f) = &filter {
            ensure!(f.timeout.is_none(), "local purge timeouts unsupported");
            for stamp in [f.created_time_from, f.created_time_to]
                .into_iter()
                .flatten()
            {
                valid(stamp)?;
            }
            if let (Some(from), Some(to)) = (f.created_time_from, f.created_time_to) {
                ensure!(time(from) <= time(to), "reversed purge window");
            }
        }
        let mut selected = HashSet::new();
        for (id, run) in &self.runs {
            let s = &run.state;
            if s.completed_timestamp.is_none() {
                continue;
            }
            let created = time(s.created_timestamp.context("missing creation timestamp")?);
            let matches = match &filter {
                Selection::InstanceId(key) => key == id,
                Selection::PurgeInstanceFilter(f) => {
                    (f.runtime_status.is_empty()
                        || f.runtime_status.contains(&s.orchestration_status))
                        && f.created_time_from.is_none_or(|t| created >= time(t))
                        && f.created_time_to.is_none_or(|t| created < time(t))
                }
                _ => bail!("unsupported purge selection"),
            };
            if matches {
                selected.insert(id.clone());
            }
        }
        if request.recursive {
            let mut children: HashMap<Uuid, Vec<&str>> = HashMap::new();
            for (id, run) in &self.runs {
                if let Some(parent) = run.parent_first_execution
                    && run.state.completed_timestamp.is_some()
                {
                    children.entry(parent).or_default().push(id);
                }
            }
            let mut pending: Vec<_> = selected.iter().cloned().collect();
            while let Some(id) = pending.pop() {
                if let Some(descendants) = children.remove(&self.runs[&id].first_execution) {
                    for child in descendants {
                        if selected.insert(child.into()) {
                            pending.push(child.into());
                        }
                    }
                }
            }
        }
        let deleted_instance_count = i32::try_from(selected.len())?;
        self.runs.retain(|id, _| !selected.contains(id));
        Ok(PurgeResult {
            deleted_instance_count,
            is_complete: Some(true),
        })
    }
}

impl LocalHub {
    /// Rewind a failed root and its failed child chain. Completed activities
    /// keep their results. A purged failed child is scheduled again from its
    /// original creation action. Only sequential activity and child histories
    /// with a single terminal failure are safe to rewrite here.
    ///
    /// # Errors
    /// Rejects missing or nonfailed roots, ambiguous histories, detached
    /// children and unsupported effects before replacing any history.
    /// Dispatch errors stop the hub after the rewrite.
    pub fn rewind(&mut self, root: &str, reason: Option<&str>) -> Result<()> {
        ensure!(!self.stopped, "hub stopped after dispatch failure");
        let mut chain = Vec::new();
        let mut id = root.to_owned();
        let mut parent_execution_id = None;
        let mut seen = HashSet::new();
        loop {
            ensure!(
                seen.insert(id.clone()) && seen.len() <= self.budget,
                "invalid rewind depth"
            );
            let run = self.runs.get(&id).context("missing rewind instance")?;
            ensure!(
                run.state.orchestration_status == i32::from(OrchestrationStatus::Failed)
                    && run.state.parent_instance_id.is_some() == parent_execution_id.is_some(),
                "expected failed root or linked child"
            );
            let (failed_task, child) = terminal_failure(&run.history)?;
            let execution = Uuid::new_v4().to_string();
            let request = OrchestratorRequest {
                instance_id: id.clone(),
                execution_id: run.state.execution_id.clone(),
                past_events: run.history.clone(),
                new_events: vec![
                    record(self.now, -1, Event::OrchestratorStarted(Default::default())),
                    record(
                        self.now,
                        -1,
                        Event::ExecutionRewound(ExecutionRewoundEvent {
                            reason: reason.map(str::to_owned),
                            parent_execution_id,
                            ..Default::default()
                        }),
                    ),
                ],
                ..Default::default()
            };
            let mut response = crate::build_rewind_result(&request, &execution)?;
            let Some(Action::RewindOrchestration(mut rewrite)) = response
                .actions
                .pop()
                .and_then(|a| a.orchestrator_action_type)
            else {
                bail!("expected a history replacement")
            };
            let mut next = None;
            if let Some(child_id) = child {
                if let Some(nested) = self.runs.get(child_id) {
                    ensure!(
                        nested.current_parent(&self.runs) == Some((id.as_str(), failed_task)),
                        "unrelated child instance"
                    );
                    next = Some(child_id.to_owned());
                } else {
                    rewrite.new_history.retain(|e| {
                        !matches!(
                            e.event_type,
                            Some(Event::SubOrchestrationInstanceCreated(_))
                        ) || e.event_id != failed_task
                    });
                }
            }
            parent_execution_id = Some(execution.clone());
            chain.push((id.clone(), execution, rewrite.new_history));
            let Some(next) = next else { break };
            id = next;
        }
        for (owner, execution, history) in chain {
            let run = self.runs.get_mut(&owner).context("missing rewind owner")?;
            run.history = history;
            run.state.execution_id = Some(execution);
            run.state.orchestration_status = OrchestrationStatus::Running.into();
            run.state.failure_details = None;
            run.state.completed_timestamp = None;
            run.state.custom_status = None;
            run.state.output = None;
            run.state.last_updated_timestamp = Some(self.now);
        }
        self.ready.push_back(Work::Replay(id, Vec::new()));
        self.drive(self.now)
    }
}

fn terminal_failure(history: &[HistoryEvent]) -> Result<(i32, Option<&str>)> {
    let mut pending = None;
    let mut failure = None;
    for record in history {
        let event = record
            .event_type
            .as_ref()
            .context("missing history event")?;
        match event {
            Event::ExecutionStarted(_)
            | Event::ExecutionRewound(_)
            | Event::OrchestratorStarted(_)
            | Event::ExecutionCompleted(_) => continue,
            _ => ensure!(failure.is_none(), "work after failure cannot be rewound"),
        }
        match event {
            Event::TaskScheduled(_) | Event::SubOrchestrationInstanceCreated(_) => {
                ensure!(pending.is_none(), "parallel rewind unsupported");
                let child = if let Event::SubOrchestrationInstanceCreated(c) = event {
                    Some(c.instance_id.as_str())
                } else {
                    None
                };
                pending = Some((record.event_id, child));
            }
            Event::TaskCompleted(t) => ensure!(
                pending.take() == Some((t.task_scheduled_id, None)),
                "invalid activity completion"
            ),
            Event::SubOrchestrationInstanceCompleted(c) => ensure!(
                matches!(pending.take(),Some((id,Some(_))) if id==c.task_scheduled_id),
                "invalid child completion"
            ),
            Event::TaskFailed(t) => {
                ensure!(
                    pending == Some((t.task_scheduled_id, None)),
                    "invalid activity failure"
                );
                failure = pending.take();
            }
            Event::SubOrchestrationInstanceFailed(c) => {
                ensure!(
                    matches!(pending,Some((id,Some(_))) if id==c.task_scheduled_id),
                    "invalid child failure"
                );
                failure = pending.take();
            }
            _ => bail!("unsupported rewind effect"),
        }
    }
    failure.context("no terminal task failure")
}

/// Attach structured details at the entity handler boundary before the
/// dispatcher rolls back the operation. Preserve prior structured failures.
///
/// # Errors
/// Converts handler errors to durable errors. Invalid properties are reported
/// to the warning callback and dropped by the SDK property converter.
pub fn with_failure_properties<T>(
    result: Result<T>,
    provider: impl FnMut(&(dyn std::error::Error + 'static)) -> Result<Value>,
    warn: impl FnMut(&str),
) -> Result<T> {
    result.map_err(|error| {
        if error.is::<crate::entity_dispatch::OperationFailure>() {
            return error;
        }
        crate::entity_dispatch::OperationFailure(TaskFailureDetails::from_error_with_properties(
            &error, provider, warn,
        ))
        .into()
    })
}

/// Include the failing Rust expression and source location in a Python task
/// failure. Apply only to expressions whose source text is safe to disclose
/// in durable history. The expression runs once. Arguments are never formatted.
#[macro_export]
macro_rules! python_task_site {
    ($call:expr $(,)?) => {
        $crate::python_workflows::record_site(
            $call,
            concat!(
                file!(),
                ":",
                line!(),
                ":",
                column!(),
                " ",
                stringify!($call)
            ),
        )
    };
}

#[doc(hidden)]
pub fn record_site<T>(result: Result<T>, site: &'static str) -> Result<T> {
    result.map_err(|mut error| {
        if let Some(wrapper) = error.downcast_mut::<crate::entity_dispatch::OperationFailure>()
            && wrapper.0.error_type == "durabletask.task.TaskFailedError"
        {
            let trace = wrapper.0.stack_trace.get_or_insert_default();
            if !trace.is_empty() {
                trace.push('\n');
            }
            trace.push_str(site);
        }
        error
    })
}

impl LocalHub {
    fn lock_owner(&self, target: &str) -> Option<&str> {
        self.records.get(target)?.locked_by.as_deref()
    }

    fn sent(&mut self, owner: &str, task: i32, target: &str, key: Option<&str>) -> Result<()> {
        self.marker(owner, task, entity_marker(target, key))
    }

    fn grant(&mut self, request: EntityLockRequestedEvent) -> Result<()> {
        let owner = request
            .parent_instance_id
            .as_deref()
            .context("missing requester")?;
        ensure!(
            self.state(owner)
                .is_some_and(|s| s.completed_timestamp.is_none()),
            "inactive requester"
        );
        Uuid::parse_str(&request.critical_section_id)?;
        let mut unique = HashSet::new();
        for target in &request.lock_set {
            let id = EntityId::parse_python(target)?;
            ensure!(
                self.registered(id.name()) && id.to_string() == *target && unique.insert(target),
                "invalid lock member"
            );
            ensure!(self.lock_owner(target) != Some(owner), "nested acquisition");
        }
        if request
            .lock_set
            .iter()
            .any(|target| self.sections.contains_key(target))
        {
            self.blocked.push_back(Work::Grant(request));
            return Ok(());
        }
        for target in request.lock_set {
            let row = self
                .records
                .entry(target.clone())
                .or_insert_with(|| EntityMetadata {
                    instance_id: target.clone(),
                    last_modified_time: Some(self.now),
                    ..Default::default()
                });
            row.locked_by = Some(owner.into());
            self.sections
                .insert(target, request.critical_section_id.clone());
        }
        self.ready.push_back(Work::Replay(
            owner.into(),
            vec![record(
                self.now,
                -1,
                Event::EventRaised(EventRaisedEvent {
                    name: request.critical_section_id,
                    input: None,
                }),
            )],
        ));
        Ok(())
    }

    fn deliver_call(
        &mut self,
        owner: String,
        task: i32,
        call: EntityOperationCalledEvent,
        legacy: bool,
    ) -> Result<()> {
        let target = call
            .target_instance_id
            .clone()
            .context("missing call target")?;
        ensure!(
            EntityId::parse_python(&target)?.to_string() == target,
            "noncanonical call target"
        );
        if self.lock_owner(&target).is_some_and(|held| held != owner) {
            self.blocked
                .push_back(Work::Call(owner, task, Box::new(call), legacy));
            return Ok(());
        }
        let request_id = call.request_id.clone();
        let outcome = self.operation(&target, Event::EntityOperationCalled(call))?;
        let event = if legacy {
            entity_reply(
                request_id,
                match outcome {
                    Outcome::Success(ok) => Ok(ok.result),
                    Outcome::Failure(failed) => {
                        Err(failed.failure_details.context("missing failure details")?)
                    }
                },
            )?
        } else {
            match outcome {
                Outcome::Success(ok) => {
                    Event::EntityOperationCompleted(EntityOperationCompletedEvent {
                        request_id,
                        output: ok.result,
                    })
                }
                Outcome::Failure(failed) => {
                    let cause = failed.failure_details.context("missing entity failure")?;
                    let details = TaskFailureDetails {
                        error_type: "durabletask.task.TaskFailedError".into(),
                        error_message: format!(
                            "Entity task #{task} failed: {}",
                            cause.error_message
                        ),
                        inner_failure: Some(Box::new(cause)),
                        ..Default::default()
                    };
                    Event::EntityOperationFailed(EntityOperationFailedEvent {
                        request_id,
                        failure_details: Some(details),
                    })
                }
            }
        };
        self.ready
            .push_back(Work::Replay(owner, vec![record(self.now, -1, event)]));
        Ok(())
    }
}

use crate::composition::{Progress, Semantics, State, Task, TaskCollection};
use std::{fmt, sync::Arc};

/// One callback failure. Clones retain the original diagnostic frame.
#[derive(Clone, Debug)]
pub struct CallbackFailure(Arc<TaskFailureDetails>);
impl CallbackFailure {
    /// Record the originating Rust source location without formatting arguments.
    #[track_caller]
    #[must_use]
    pub fn new(kind: &str, message: &str) -> Self {
        let site = std::panic::Location::caller();
        Self(Arc::new(TaskFailureDetails {
            error_type: kind.into(),
            error_message: message.into(),
            stack_trace: Some(format!("{site}\n{kind}: {message}")),
            ..Default::default()
        }))
    }
    /// Borrow the original durable failure.
    #[must_use]
    pub fn details(&self) -> &TaskFailureDetails {
        &self.0
    }
}
impl fmt::Display for CallbackFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.error_message)
    }
}
impl std::error::Error for CallbackFailure {}

/// Ordered callback errors with the first cause preserved for legacy replay.
#[derive(Debug)]
pub struct CallbackErrors(Vec<CallbackFailure>);
impl CallbackErrors {
    /// All failures in delivery order.
    #[must_use]
    pub fn errors(&self) -> &[CallbackFailure] {
        &self.0
    }
    /// The original cause, also used for the durable inner failure.
    #[must_use]
    pub fn first(&self) -> &CallbackFailure {
        &self.0[0]
    }
    /// Multiple failures require an exception group.
    #[must_use]
    pub fn is_group(&self) -> bool {
        self.0.len() > 1
    }
    /// Partition by exception type without replacing the original errors.
    #[must_use]
    pub fn split(&self, kind: &str) -> (Vec<&CallbackFailure>, Vec<&CallbackFailure>) {
        self.0.iter().partition(|e| e.details().is_error_type(kind))
    }
    /// Render the group with the first cause and all original frames.
    #[must_use]
    pub fn details(&self) -> TaskFailureDetails {
        if !self.is_group() {
            return self.first().details().clone();
        }
        let frames: Vec<_> = self
            .0
            .iter()
            .filter_map(|e| e.details().stack_trace.as_deref())
            .collect();
        TaskFailureDetails {
            error_type: "builtins.ExceptionGroup".into(),
            error_message: self.to_string(),
            stack_trace: Some(frames.join("\n")),
            inner_failure: Some(Box::new(self.first().details().clone())),
            ..Default::default()
        }
    }
}
impl fmt::Display for CallbackErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_group() {
            write!(f, "{} task callbacks failed", self.0.len())
        } else {
            fmt::Display::fmt(self.first(), f)
        }
    }
}
impl std::error::Error for CallbackErrors {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.first())
    }
}

type Observer = Box<dyn FnOnce() -> Result<(), CallbackFailure>>;
/// Python callback and cancellation semantics on the SDK composition graph.
/// Keep the graph and handles within one replay turn.
pub struct PythonTasks {
    graph: TaskCollection<Value, CallbackFailure>,
    callbacks: Vec<(Task, Observer)>,
}
impl Default for PythonTasks {
    fn default() -> Self {
        Self {
            graph: TaskCollection::new(Semantics::Python),
            callbacks: Vec::new(),
        }
    }
}

impl PythonTasks {
    /// Reserve a plain completion handle.
    pub fn leaf(&mut self) -> Task {
        self.graph.leaf()
    }
    /// Reserve a handle with the additional authority to cancel the leaf.
    pub fn cancellable(&mut self) -> Cancellable {
        Cancellable(self.leaf())
    }
    /// Join all child positions, including duplicates.
    ///
    /// # Errors
    /// Rejects foreign handles.
    pub fn when_all(&mut self, children: &[Task]) -> Result<Task> {
        Ok(self.graph.when_all(children)?)
    }
    /// Observe the first completed child without consuming it.
    ///
    /// # Errors
    /// Rejects foreign handles.
    pub fn when_any(&mut self, children: &[Task]) -> Result<Task> {
        Ok(self.graph.when_any(children)?)
    }
    /// Inspect a task in the current graph.
    ///
    /// # Errors
    /// Rejects foreign handles.
    pub fn state(&self, task: &Task) -> Result<State<'_, Value, CallbackFailure>> {
        Ok(self.graph.state(task)?)
    }
    /// Count completed and pending join positions.
    ///
    /// # Errors
    /// Rejects foreign tasks and non-joins.
    pub fn progress(&self, task: &Task) -> Result<Progress> {
        Ok(self.graph.progress(task)?)
    }
    /// Inspect outstanding subscriptions.
    ///
    /// # Errors
    /// Rejects foreign handles.
    pub fn dependents(&self, task: &Task) -> Result<usize> {
        Ok(self.graph.dependents(task)?)
    }
    /// Redeliver a child notification. Consumed subscriptions return false.
    ///
    /// # Errors
    /// Rejects foreign handles.
    pub fn notify(&mut self, parent: &Task, child: &Task) -> Result<bool> {
        Ok(self.graph.notify(parent, child)?)
    }
    /// Attach a fallible completion callback to a pending join.
    ///
    /// # Errors
    /// Rejects foreign, completed, non-join and already observed tasks.
    pub fn on_complete(
        &mut self,
        join: &Task,
        observer: impl FnOnce() -> Result<(), CallbackFailure> + 'static,
    ) -> Result<()> {
        ensure!(
            self.progress(join)?.pending > 0 && !self.callbacks.iter().any(|(t, _)| t == join),
            "expected unobserved pending join"
        );
        self.callbacks.push((join.clone(), Box::new(observer)));
        Ok(())
    }
    /// Deliver a successful leaf and run all subscribed observers.
    ///
    /// # Errors
    /// Rejects duplicate or invalid completions. Returns callback errors after delivery.
    pub fn complete(&mut self, task: &Task, value: Value) -> Result<()> {
        self.resolve(task, Ok(value))
    }
    fn resolve(&mut self, task: &Task, result: Result<Value, CallbackFailure>) -> Result<()> {
        let callbacks = &mut self.callbacks;
        let mut failures = Vec::new();
        let changed = self.graph.record_with(task, result, |parent, failure| {
            let observer = callbacks
                .iter()
                .position(|(t, _)| t == parent)
                .map(|at| callbacks.swap_remove(at).1);
            if let Some(error) = failure {
                // Reading a cancelled child raises while the join builds its
                // result. Its own parents have not received a notification.
                failures.push(error.clone());
                return false;
            }
            if let Some(callback) = observer
                && let Err(error) = callback()
            {
                failures.push(error);
            }
            true
        })?;
        ensure!(changed, "task already completed");
        if let [single] = failures.as_slice() {
            return Err(single.clone().into());
        }
        if !failures.is_empty() {
            return Err(CallbackErrors(failures).into());
        }
        Ok(())
    }
    /// Collect nested values in child order. A race returns its winning value.
    ///
    /// # Errors
    /// Rejects unfinished, foreign and cancelled tasks.
    pub fn result(&self, task: &Task) -> Result<Value> {
        match self.state(task)? {
            State::Value(value) => Ok(value.clone()),
            State::Winner(winner) => self.result(winner),
            State::All(children) => Ok(Value::Array(
                children
                    .iter()
                    .map(|child| self.result(child))
                    .collect::<Result<_>>()?,
            )),
            State::Failed(error) => Err(error.clone().into()),
            _ => bail!("unfinished task"),
        }
    }
}

/// Cancellation capability for a single leaf, distinct from a plain task.
#[must_use]
pub struct Cancellable(Task);
impl Cancellable {
    /// Borrow the task for subscriptions and normal completion.
    pub fn task(&self) -> &Task {
        &self.0
    }
    /// Check whether cancellation has committed.
    ///
    /// # Errors
    /// Rejects a handle from another graph.
    pub fn is_cancelled(&self, tasks: &PythonTasks) -> Result<bool> {
        Ok(
            matches!(tasks.state(&self.0)?,State::Failed(error) if error.details().is_error_type("TaskCancelledError")),
        )
    }
    /// Run the underlying cancellation operation before committing the result.
    /// A handler error or refusal leaves the task pending.
    ///
    /// # Errors
    /// Propagates handler errors unchanged. Observer failures follow commitment.
    #[track_caller]
    pub fn cancel(
        &self,
        tasks: &mut PythonTasks,
        handler: impl FnOnce() -> Result<bool>,
    ) -> Result<bool> {
        if !matches!(tasks.state(&self.0)?, State::Pending) || !handler()? {
            return Ok(false);
        }
        tasks.resolve(
            &self.0,
            Err(CallbackFailure::new(
                "durabletask.task.TaskCancelledError",
                "The task was cancelled.",
            )),
        )?;
        Ok(true)
    }
}

impl PythonEntityExecutor {
    /// Dispatch a scheduler V2 entity request through the Python class binder.
    /// Retain one response destination per operation, including absent destinations
    /// for signals. The caller owns lease settlement.
    ///
    /// # Errors
    /// Rejects invalid entity IDs, requests, routing and batch dispatch errors.
    pub fn execute_v2(&self, request: EntityRequest, token: String) -> Result<EntityBatchResult> {
        let (batch, infos) = request.into_batch()?;
        let mut result = self.execute(batch, token)?;
        ensure!(
            result.results.len() == infos.len(),
            "incomplete class operation results"
        );
        result.operation_infos = infos;
        Ok(result)
    }
}

/// Process a hydrated Python workflow delivery, including a terminal rewind.
/// A later wake-up with a rewind marker and no terminal event replays normally.
/// The caller must attach the current lease token before settlement.
///
/// # Errors
/// Rejects malformed rewind envelopes, mismatched registrations and replay faults.
pub fn replay_dts_workflow<W: Workflow>(
    workflow: &W,
    mut request: OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    let rewinding = request
        .new_events
        .iter()
        .any(|e| matches!(e.event_type, Some(Event::ExecutionRewound(_))))
        && request
            .past_events
            .iter()
            .any(|e| matches!(e.event_type, Some(Event::ExecutionCompleted(_))));
    if !rewinding {
        return PythonExecutor::default().execute(workflow, request);
    }
    ensure!(
        !request.requires_history_streaming,
        "hydrate history before rewinding"
    );
    // The shared rewind validator expects an explicit version. Preserve the
    // original absence on the outgoing replacement history.
    let mut omitted = false;
    if W::VERSION.is_empty() {
        for event in &mut request.past_events {
            if let Some(Event::ExecutionStarted(start)) = &mut event.event_type
                && start.version.is_none()
            {
                start.version = Some(String::new());
                omitted = true;
            }
        }
    }
    let mut response =
        crate::rewind::terminal_rewind::<W>(&request)?.context("missing rewind decision")?;
    if omitted {
        for action in &mut response.actions {
            if let Some(Action::RewindOrchestration(rewind)) = &mut action.orchestrator_action_type
            {
                for record in &mut rewind.new_history {
                    if let Some(Event::ExecutionStarted(start)) = &mut record.event_type {
                        start.version = None;
                    }
                }
            }
        }
    }
    Ok(response)
}

fn entity_marker(target: &str, key: Option<&str>) -> Event {
    Event::EventSent(EventSentEvent {
        instance_id: target.into(),
        name: if key.is_some() { "op" } else { "release" }.into(),
        input: key.map(|id| serde_json::json!({"id":id}).to_string()),
    })
}
fn entity_reply(
    request_id: String,
    result: Result<Option<String>, TaskFailureDetails>,
) -> Result<Event> {
    let body = match result {
        Ok(output) => serde_json::json!({"result":output}),
        Err(cause) => {
            serde_json::json!({"failureDetails":{"ErrorType":cause.error_type,"ErrorMessage":cause.error_message}})
        }
    };
    Ok(Event::EventRaised(EventRaisedEvent {
        name: request_id,
        input: Some(to_json(&body)?),
    }))
}

/// Replay native DTS lock and entity call records using the Python entity
/// workflow API. Call and lock correlations are private to this delivery.
/// Entity errors use the WebJobs error type and message projection.
/// Only the in-memory replay view changes. Outgoing actions retain native
/// scheduler message types. Use EntityTurn for calls and lock management.
///
/// # Errors
/// Rejects streamed requests, missing destinations, duplicate or unmatched
/// correlations, externally supplied replies and inconsistent lock ownership.
pub fn replay_dts_entities(
    workflow: &impl EntityWorkflow,
    mut request: OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    ensure!(
        !request.requires_history_streaming,
        "hydrate entity history before replay"
    );
    let mut reserved = HashSet::new();
    let mut calls = HashSet::new();
    let mut pending = HashMap::new();
    let mut held = HashMap::new();
    let mut external = HashSet::new();
    for record in request
        .past_events
        .iter_mut()
        .chain(&mut request.new_events)
    {
        let event = record
            .event_type
            .take()
            .context("unknown entity history event")?;
        record.event_type = Some(match event {
            Event::EntityOperationCalled(call) => {
                let target = call.target_instance_id.context("missing call target")?;
                EntityId::parse_python(&target)?;
                let key = Uuid::parse_str(&call.request_id)?;
                ensure!(
                    !call.operation.is_empty() && reserved.insert(key) && !external.contains(&key),
                    "duplicate or shadowed entity request"
                );
                calls.insert(key);
                entity_marker(&target, Some(&call.request_id))
            }
            Event::EntityOperationCompleted(reply) => {
                ensure!(
                    calls.remove(&Uuid::parse_str(&reply.request_id)?),
                    "unmatched entity result"
                );
                entity_reply(reply.request_id, Ok(reply.output))?
            }
            Event::EntityOperationFailed(reply) => {
                ensure!(
                    calls.remove(&Uuid::parse_str(&reply.request_id)?),
                    "unmatched entity failure"
                );
                entity_reply(
                    reply.request_id,
                    Err(reply.failure_details.context("missing entity failure")?),
                )?
            }
            Event::EntityLockRequested(lock) => {
                let key = Uuid::parse_str(&lock.critical_section_id)?;
                ensure!(
                    lock.position == 0 && reserved.insert(key) && !external.contains(&key),
                    "invalid lock correlation"
                );
                let first = lock.lock_set.first().context("empty lock set")?;
                let marker = entity_marker(first, Some(&lock.critical_section_id));
                let mut members = HashSet::new();
                for target in lock.lock_set {
                    EntityId::parse_python(&target)?;
                    ensure!(members.insert(target), "duplicate lock member");
                }
                pending.insert(key, members);
                marker
            }
            Event::EntityLockGranted(grant) => {
                let key = Uuid::parse_str(&grant.critical_section_id)?;
                held.insert(key, pending.remove(&key).context("unmatched lock grant")?);
                Event::EventRaised(EventRaisedEvent {
                    name: grant.critical_section_id,
                    input: None,
                })
            }
            Event::EntityUnlockSent(unlock) => {
                let target = unlock
                    .target_instance_id
                    .context("missing release target")?;
                let key = Uuid::parse_str(&unlock.critical_section_id)?;
                ensure!(
                    held.get_mut(&key)
                        .is_some_and(|members| members.remove(&target)),
                    "unmatched lock release"
                );
                entity_marker(&target, None)
            }
            Event::EventRaised(raised) => {
                if let Ok(key) = Uuid::parse_str(&raised.name) {
                    ensure!(
                        !reserved.contains(&key),
                        "external event shadows an entity response"
                    );
                    external.insert(key);
                }
                Event::EventRaised(raised)
            }
            other => other,
        });
    }
    replay_entities(workflow, request, || Ok(()), &mut |_, _| {})
}

impl OrchestrationQuery {
    /// Construct the original five positional Python query arguments.
    /// An absent count selects this SDK's default page size (zero), which
    /// requests the maximum count when collecting all pages. Set optional
    /// prefix and hub filters on the returned query by name.
    #[must_use]
    pub fn python(
        created_time_from: Option<Timestamp>,
        created_time_to: Option<Timestamp>,
        runtime_status: Option<Vec<OrchestrationStatus>>,
        max_instance_count: Option<i32>,
        fetch_inputs_and_outputs: bool,
    ) -> Self {
        Self {
            created_time_from,
            created_time_to,
            runtime_status: runtime_status.unwrap_or_default(),
            page_size: max_instance_count.unwrap_or_default(),
            fetch_inputs_and_outputs,
            ..Default::default()
        }
    }
}
