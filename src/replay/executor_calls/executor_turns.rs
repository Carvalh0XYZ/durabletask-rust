//! Python orchestration groups, resumable timers and legacy entity deliveries.
//! The parent replay engine owns the clock, action IDs and history traversal.
use crate::{
    Context, EntityId, EventWait, PythonRetryPolicy, Workflow,
    composition::{Semantics, State, Task, TaskCollection},
    dispatch_recovery::{self, Settlement},
    entity_dispatch::OperationFailure,
    python_codec::{DEFAULT_DATA_CONVERTER, from_json},
    replay::{Chain, Settles, add_ns, json_payload, matches_schedule},
    rollover::RolloverProtocol,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, *,
    },
};
use anyhow::{Context as _, Error, Result, bail, ensure};
use prost_types::Timestamp;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError, atomic::AtomicBool},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc, oneshot};

fn active(ctx: &Context<'_>) -> Result<()> {
    ensure!(
        ctx.protocol == RolloverProtocol::Python && !ctx.waiting && !ctx.rollover_is_terminal(),
        "inactive Python orchestration"
    );
    Ok(())
}
fn allocate(ctx: &mut Context<'_>) -> Result<i32> {
    let id = ctx.next_id;
    ctx.next_id = id.checked_add(1).context("action ID overflow")?;
    Ok(id)
}
fn suspend<T>(ctx: &mut Context<'_>) -> Result<T> {
    ctx.waiting = true;
    bail!("waiting for orchestration work")
}
fn timer_action(at: Timestamp) -> Action {
    Action::CreateTimer(CreateTimerAction { fire_at: Some(at) })
}

/// The timer side of a Python event race. A losing timer remains scheduled
/// unless explicitly cancelled. Keep the handle within its replay turn.
#[must_use]
pub struct TimerRace {
    turn: Arc<AtomicBool>,
    event: Option<Value>,
    timer: Arc<Mutex<KeptTimer>>,
    cancelled: bool,
}

/// A timer that lost its race and stays scheduled. Its records settle it while
/// the workflow awaits other work, as for the losing task of a group.
struct KeptTimer {
    // The current chunk of a long delay.
    id: i32,
    chain: Chain,
    recorded: bool,
    fired: bool,
}
struct TimerWait<'a>(&'a Mutex<KeptTimer>);
impl Settles for TimerWait<'_> {
    fn is_settled(&self) -> bool {
        lock(self.0).fired
    }
}

impl Context<'_> {
    /// Race an external event against a durable timer, keeping the next chunk
    /// available for explicit cancellation after the event wins.
    ///
    /// # Errors
    /// Propagates invalid time, inactive context, suspension and replay errors.
    pub fn race_timer(&mut self, name: &str, delay: Duration) -> Result<TimerRace> {
        active(self)?;
        let start = self.step_clock()?;
        let ns = i64::try_from(delay.as_nanos())?;
        let deadline = add_ns(start, ns)?;
        ensure!(!name.is_empty(), "missing event name");
        let mut kept = None;
        let event = self
            .race_events(&[name], delay, None, Some(&mut kept))?
            .map(|(_, value)| value);
        let (id, chain) = match kept {
            Some(timer) => timer,
            // The event was already in the inbox. The timer still starts.
            None => {
                let chain = Chain::new(start, deadline, self.timer_interval_ns());
                let id = allocate(self)?;
                self.queue_python(id, timer_action(chain.at));
                (id, chain)
            }
        };
        let timer = Arc::new(Mutex::new(KeptTimer {
            id,
            chain,
            recorded: self.lifecycle.losing_timers.remove(&id),
            fired: event.is_none(),
        }));
        if event.is_some() {
            self.groups.kept.push(Arc::clone(&timer));
        }
        Ok(TimerRace {
            turn: Arc::clone(&self.replaying),
            event,
            timer,
            cancelled: false,
        })
    }
}
impl TimerRace {
    /// Whether this handle cancelled the outstanding timer.
    /// Activity handles do not expose cancellation.
    ///
    /// ```compile_fail
    /// let mut group = durabletask::executor_turns::Activities::new();
    /// let task = group.schedule("settle", serde_json::Value::Null, None);
    /// task.cancel();
    /// ```
    ///
    /// ```compile_fail
    /// let mut group = durabletask::executor_turns::Activities::new();
    /// let task = group.schedule("settle", serde_json::Value::Null, None);
    /// task.is_cancelled();
    /// ```
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// The winning event payload, or None if the timer won.
    #[must_use]
    pub fn event(&self) -> Option<&Value> {
        self.event.as_ref()
    }

    /// Cancel an outstanding timer once. Recorded timers can still deliver
    /// their final acknowledgement, which the replay engine consumes.
    pub fn cancel(&mut self, ctx: &mut Context<'_>) -> bool {
        if self.cancelled
            || self.event.is_none()
            || !Arc::ptr_eq(&self.turn, &ctx.replaying)
            || active(ctx).is_err()
        {
            return false;
        }
        let timer = lock(&self.timer);
        if timer.fired {
            return false;
        }
        ctx.groups
            .kept
            .retain(|kept| !Arc::ptr_eq(kept, &self.timer));
        if timer.recorded {
            ctx.lifecycle.losing_timers.insert(timer.id);
        } else {
            ctx.acknowledge_python(timer.id);
        }
        self.cancelled = true;
        true
    }

    /// Await the original timer after another branch won the race.
    ///
    /// # Errors
    /// Rejects a cancelled timer or terminal workflow and propagates suspension,
    /// missing schedule markers and unexpected deliveries.
    pub fn wait(self, ctx: &mut Context<'_>) -> Result<()> {
        active(ctx)?;
        ensure!(
            Arc::ptr_eq(&self.turn, &ctx.replaying) && !self.cancelled,
            "inactive timer"
        );
        let wait = TimerWait(&self.timer);
        if wait.is_settled() {
            return Ok(());
        }
        if let Some((recorded, event)) = ctx.next_event_until(&[], Some(&wait))? {
            let message = format!("unexpected timer history at {recorded}");
            return ctx.changed(recorded, &event, message);
        }
        if wait.is_settled() {
            Ok(())
        } else {
            suspend(ctx)
        }
    }
}

impl Context<'_> {
    /// Race external events without a timer. Return the winner's index and
    /// the live subscriptions in declaration order. Cancel unused handles
    /// before awaiting another event of the same name.
    ///
    /// # Errors
    /// Propagates suspension, inactive turns, empty names and history errors.
    pub fn race_external_events(&mut self, names: &[&str]) -> Result<(usize, Vec<EventWait>)> {
        active(self)?;
        ensure!(
            !names.is_empty() && names.iter().all(|name| !name.is_empty()),
            "missing event name"
        );
        let protocol = self.protocol;
        let matching = |name: &str| {
            names
                .iter()
                .position(|candidate| protocol.event_matches(name, candidate))
        };
        let buffered = self
            .buffered
            .iter()
            .find_map(|event| matching(&event.raised.name));
        // Stop at the first matching arrival. Advancing to the end of this
        // turn could deliver a second event before the caller cancels it.
        let mut incoming = if buffered.is_none() {
            match self.next_event(names)? {
                Some((_, Event::EventRaised(event))) => Some(event),
                Some((id, event)) => {
                    let message = format!("unexpected event race history at {id}");
                    return self.changed(id, &event, message);
                }
                None => return suspend(self),
            }
        } else {
            None
        };
        let waits = names
            .iter()
            .map(|name| self.register_event(name))
            .collect::<Result<Vec<_>>>()?;
        if let Some(event) = &mut incoming {
            ensure!(
                self.subscriptions.deliver(event),
                "unmatched event delivery"
            );
        }
        let winner = buffered
            .or_else(|| waits.iter().position(EventWait::is_complete))
            .context("event race has no winner")?;
        Ok((winner, waits))
    }
}

struct Call {
    task: Task,
    child_id: Option<String>,
    name: String,
    input: Value,
    retry: Option<PythonRetryPolicy>,
    attempts: u32,
}

/// A group of parallel Python activities and child orchestrations. Each leaf has a stable task ID
/// across attempts. Join and race handles share the SDK task collection.
pub struct Activities {
    tasks: TaskCollection<Value, TaskFailureDetails>,
    calls: Vec<Call>,
}
impl Default for Activities {
    fn default() -> Self {
        Self::new()
    }
}
impl Activities {
    /// Build a group for one replay turn.
    #[must_use]
    pub fn new() -> Self {
        Self {
            tasks: TaskCollection::new(Semantics::Python),
            calls: Vec::new(),
        }
    }

    /// Reserve an activity in scheduling order.
    pub fn schedule(&mut self, name: &str, input: Value, retry: Option<PythonRetryPolicy>) -> Task {
        self.reserve(name, None, input, retry)
    }

    /// Reserve a child with a deterministic instance ID.
    ///
    /// # Errors
    /// Rejects missing names, empty IDs and duplicate children in the group.
    pub fn schedule_child(
        &mut self,
        name: &str,
        instance_id: &str,
        input: Value,
        retry: Option<PythonRetryPolicy>,
    ) -> Result<Task> {
        ensure!(
            !name.is_empty() && !instance_id.is_empty(),
            "missing child name or instance"
        );
        ensure!(
            !self
                .calls
                .iter()
                .any(|call| call.child_id.as_deref() == Some(instance_id)),
            "duplicate child instance"
        );
        Ok(self.reserve(name, Some(instance_id.into()), input, retry))
    }

    fn reserve(
        &mut self,
        name: &str,
        child_id: Option<String>,
        input: Value,
        retry: Option<PythonRetryPolicy>,
    ) -> Task {
        let task = self.tasks.leaf();
        self.calls.push(Call {
            child_id,
            task: task.clone(),
            name: name.into(),
            input,
            retry,
            attempts: 0,
        });
        task
    }

    /// Join all positions, including duplicate and nested task references.
    ///
    /// # Errors
    /// Rejects handles from another group.
    pub fn when_all(&mut self, tasks: &[Task]) -> Result<Task> {
        Ok(self.tasks.when_all(tasks)?)
    }

    /// Race children in history delivery order.
    ///
    /// # Errors
    /// Rejects handles from another group.
    pub fn when_any(&mut self, tasks: &[Task]) -> Result<Task> {
        Ok(self.tasks.when_any(tasks)?)
    }

    fn value(&self, task: &Task) -> Result<Value> {
        match self.tasks.state(task)? {
            State::Value(value) => Ok(value.clone()),
            State::Winner(winner) => self.value(winner),
            State::All(tasks) => Ok(Value::Array(
                tasks.iter().map(|t| self.value(t)).collect::<Result<_>>()?,
            )),
            State::Failed(details) => Err(OperationFailure(details.clone()).into()),
            _ => bail!("unfinished activity group"),
        }
    }

    /// Schedule the group, deliver results in history order and return its root.
    /// A retry timer reschedules its leaf or reports an expired retry budget.
    /// Replay the same group on suspension.
    ///
    /// # Errors
    /// Propagate suspension and task failures with `?`. Rejects unregistered
    /// names, foreign handles, invalid policies, conversion and history errors.
    pub fn wait(self, ctx: &mut Context<'_>, root: &Task) -> Result<Value> {
        self.tasks.state(root)?;
        self.start(ctx)?.wait(ctx, root)
    }

    /// Start the group once and retain its handles for subsequent joins.
    ///
    /// # Errors
    /// Rejects inactive turns, missing registrations, invalid policies,
    /// payload conversion failures and exhausted action IDs.
    pub fn start(self, ctx: &mut Context<'_>) -> Result<RunningGroup> {
        active(ctx)?;
        let start = ctx.current_utc_datetime().ok();
        let first = ctx.next_id;
        let mut actions = Vec::with_capacity(self.calls.len());
        for call in &self.calls {
            ensure!(
                call.child_id.is_some() || ctx.activities.contains(&call.name.as_str()),
                "unregistered activity"
            );
            if let Some(policy) = &call.retry {
                ensure!(
                    policy.max_attempts > 0
                        && policy.backoff_coefficient.is_finite()
                        && policy.backoff_coefficient >= 1.0,
                    "invalid Python retry policy"
                );
            }
            let input = ctx
                .converter
                .unwrap_or(&DEFAULT_DATA_CONVERTER)
                .serialize((!call.input.is_null()).then_some(&call.input))?;
            let action = match &call.child_id {
                Some(id) => Action::CreateSubOrchestration(CreateSubOrchestrationAction {
                    name: call.name.clone(),
                    instance_id: id.clone(),
                    input,
                    ..Default::default()
                }),
                None => Action::ScheduleTask(ScheduleTaskAction {
                    name: call.name.clone(),
                    input,
                    ..Default::default()
                }),
            };
            actions.push(action);
        }
        first
            .checked_add(i32::try_from(actions.len())?)
            .context("action ID overflow")?;
        for action in &actions {
            let id = allocate(ctx)?;
            ctx.queue_python(id, action.clone());
        }
        let empty = actions.is_empty();
        let state = Arc::new(Mutex::new(GroupState {
            start,
            confirmed: vec![false; actions.len()],
            actions,
            group: self,
        }));
        // An empty group has no tasks and must not displace the next range.
        if !empty {
            ctx.groups.started.insert(first, Arc::clone(&state));
        }
        Ok(RunningGroup {
            turn: Arc::clone(&ctx.replaying),
            state,
        })
    }
}

struct RetryTimer {
    task: i32,
    chain: Chain,
    cause: TaskFailureDetails,
}

/// Groups started in this turn. Python settles each scheduled task as history
/// arrives, whichever task the workflow awaits. A race never cancels its losers.
#[derive(Default)]
pub(in crate::replay) struct Groups {
    // Keyed by the first task ID. Each group owns a contiguous range.
    started: BTreeMap<i32, Arc<Mutex<GroupState>>>,
    timers: BTreeMap<i32, RetryTimer>,
    kept: Vec<Arc<Mutex<KeptTimer>>>,
}
impl Groups {
    fn find(&self, id: i32) -> Option<(Arc<Mutex<GroupState>>, usize)> {
        let (first, state) = self.started.range(..=id).next_back()?;
        let index = usize::try_from(id.checked_sub(*first)?).ok()?;
        let size = lock(state).actions.len();
        (index < size).then(|| (Arc::clone(state), index))
    }
}

struct GroupState {
    // Absent for a bad clock.
    start: Option<Timestamp>,
    group: Activities,
    actions: Vec<Action>,
    confirmed: Vec<bool>,
}
impl GroupState {
    fn is_pending(&self, task: &Task) -> Result<bool> {
        Ok(matches!(self.group.tasks.state(task)?, State::Pending))
    }
}
fn lock<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

struct GroupWait<'a> {
    state: &'a Mutex<GroupState>,
    root: &'a Task,
}
impl Settles for GroupWait<'_> {
    fn is_settled(&self) -> bool {
        lock(self.state)
            .is_pending(self.root)
            .is_ok_and(|pending| !pending)
    }
}

/// An already scheduled Python task group. Wait on individual leaves or
/// compose them again without emitting duplicate schedules in this turn.
/// A task that loses a race keeps running. Its result settles during later
/// work, even after this handle is dropped, and stays available to [Self::wait].
pub struct RunningGroup {
    turn: Arc<AtomicBool>,
    state: Arc<Mutex<GroupState>>,
}

impl RunningGroup {
    /// Join positions, including tasks already completed by a prior wait.
    ///
    /// # Errors
    /// Rejects handles belonging to another group.
    pub fn when_all(&mut self, tasks: &[Task]) -> Result<Task> {
        lock(&self.state).group.when_all(tasks)
    }

    /// Race positions including tasks already completed by a prior wait.
    ///
    /// # Errors
    /// Rejects handles belonging to another group.
    pub fn when_any(&mut self, tasks: &[Task]) -> Result<Task> {
        lock(&self.state).group.when_any(tasks)
    }

    /// Advance through the root's outcome, retaining completed leaves.
    ///
    /// # Errors
    /// Propagates suspension, task failures, malformed history, invalid
    /// results, foreign handles and attempts to reuse a previous turn.
    pub fn wait(&mut self, ctx: &mut Context<'_>, root: &Task) -> Result<Value> {
        active(ctx)?;
        ensure!(Arc::ptr_eq(&self.turn, &ctx.replaying), "stale task group");
        let pending = lock(&self.state).is_pending(root)?;
        if pending {
            let wait = GroupWait {
                state: &self.state,
                root,
            };
            if let Some((recorded, event)) = ctx.next_event_until(&[], Some(&wait))? {
                let message = format!("unexpected group event at {recorded}");
                return ctx.changed(recorded, &event, message);
            }
            if !wait.is_settled() {
                return suspend(ctx);
            }
        }
        lock(&self.state).group.value(root)
    }
}

impl Context<'_> {
    /// Settle a group task from its next record. Return records of other owners.
    /// Identity checks still apply after the workflow decides, but a late
    /// result is then discarded without decoding it or scheduling a retry.
    /// A result that fits no open attempt leaves the cause open. Python accepts
    /// or ignores it, so reject the turn without a failed workflow.
    pub(in crate::replay) fn deliver_task(
        &mut self,
        recorded: i32,
        event: Event,
    ) -> Result<Option<Event>> {
        let decided = self.lifecycle.finished || self.rollover_is_terminal();
        if self.deliver_kept_timer(recorded, &event, decided)? {
            return Ok(None);
        }
        let id = match &event {
            Event::TaskScheduled(_) | Event::SubOrchestrationInstanceCreated(_) => recorded,
            Event::TaskCompleted(e) => e.task_scheduled_id,
            Event::TaskFailed(e) => e.task_scheduled_id,
            Event::SubOrchestrationInstanceCompleted(e) => e.task_scheduled_id,
            Event::SubOrchestrationInstanceFailed(e) => e.task_scheduled_id,
            Event::TimerCreated(_)
                if self.groups.timers.contains_key(&recorded)
                    && self.acknowledge_python(recorded) =>
            {
                return Ok(None);
            }
            Event::TimerFired(timer) => {
                let Some(mut retry) = self.groups.timers.remove(&timer.timer_id) else {
                    return Ok(Some(event));
                };
                if decided {
                    return Ok(None);
                }
                if self.chunk_fired(&mut retry.chain, timer.fire_at)? {
                    self.retry_task(retry)?;
                } else {
                    let id = allocate(self)?;
                    self.queue_python(id, timer_action(retry.chain.at));
                    self.groups.timers.insert(id, retry);
                }
                return Ok(None);
            }
            _ => return Ok(Some(event)),
        };
        let Some((state, index)) = self.groups.find(id) else {
            return Ok(Some(event));
        };
        let mut guard = lock(&state);
        let state = &mut *guard;
        if matches!(
            &event,
            Event::TaskScheduled(_) | Event::SubOrchestrationInstanceCreated(_)
        ) {
            if !matches_schedule(&state.actions[index], &event) || !self.acknowledge_python(id) {
                return self.mismatch(format!("task schedule changed at {id}"));
            }
            state.confirmed[index] = true;
            return Ok(None);
        }
        let task = state.group.calls[index].task.clone();
        if !state.confirmed[index]
            || self.groups.timers.values().any(|timer| timer.task == id)
            || !state.is_pending(&task)?
        {
            return self.reject(format!("unexpected task result at {id}"), false);
        }
        let activity = state.group.calls[index].child_id.is_none();
        let outcome = match (activity, event) {
            (true, Event::TaskCompleted(done)) => Ok(done.result),
            (true, Event::TaskFailed(failed)) => Err(failed.failure_details),
            (false, Event::SubOrchestrationInstanceCompleted(done)) => Ok(done.result),
            (false, Event::SubOrchestrationInstanceFailed(failed)) => Err(failed.failure_details),
            _ => return self.reject(format!("wrong task kind at {id}"), false),
        };
        if decided {
            return Ok(None);
        }
        let result = match outcome {
            Ok(raw) => Ok(serde_json::from_str(json_payload(raw.as_deref()))?),
            Err(details) => {
                let cause = self.required(details, "missing task failure")?;
                let start = state.start;
                let call = &mut state.group.calls[index];
                if let Some(policy) = &call.retry
                    && policy.can_retry(call.attempts, &cause)
                    && let now = self.step_clock()?
                    && let first = self.first_attempt(start, policy.timeout.is_some(), now)?
                    && let Some(delay) = policy.delay(call.attempts, first, now)?
                {
                    let deadline = add_ns(now, i64::try_from(delay.as_nanos())?)?;
                    let chain = Chain::new(now, deadline, self.timer_interval_ns());
                    let timer = allocate(self)?;
                    self.queue_python(timer, timer_action(chain.at));
                    self.groups.timers.insert(
                        timer,
                        RetryTimer {
                            task: id,
                            chain,
                            cause,
                        },
                    );
                    call.attempts += 1;
                    return Ok(None);
                }
                Err(super::task_failure(activity, id, cause))
            }
        };
        state.group.tasks.complete(&task, result)?;
        Ok(None)
    }

    // Follow a timer that lost its race. As in Python, a long delay continues
    // with its next chunk while the workflow awaits other work.
    fn deliver_kept_timer(&mut self, recorded: i32, event: &Event, decided: bool) -> Result<bool> {
        let id = match event {
            Event::TimerCreated(_) => recorded,
            Event::TimerFired(fired) => fired.timer_id,
            _ => return Ok(false),
        };
        let Some(kept) = self.groups.kept.iter().find(|kept| {
            let kept = lock(kept);
            kept.id == id && !kept.fired
        }) else {
            return Ok(false);
        };
        let kept = Arc::clone(kept);
        let mut kept = lock(&kept);
        match event {
            Event::TimerCreated(_) if self.acknowledge_python(id) => kept.recorded = true,
            Event::TimerFired(_) if !kept.recorded && !decided => {
                return self.reject(format!("timer {id} was never recorded"), false);
            }
            Event::TimerFired(fired) => {
                if decided || self.chunk_fired(&mut kept.chain, fired.fire_at)? {
                    kept.fired = true;
                    return Ok(true);
                }
                kept.id = allocate(self)?;
                kept.recorded = false;
                self.queue_python(kept.id, timer_action(kept.chain.at));
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn retry_task(&mut self, retry: RetryTimer) -> Result<()> {
        let id = retry.task;
        let (state, index) = self.groups.find(id).context("missing retried task")?;
        let mut state = lock(&state);
        let call = &state.group.calls[index];
        let (task, activity) = (call.task.clone(), call.child_id.is_none());
        let expired = match (&call.retry, state.start) {
            (Some(policy), Some(first)) if policy.timeout.is_some() => {
                policy.expired(first, self.step_clock()?)
                    || policy.expired(first, retry.chain.deadline)
            }
            _ => false,
        };
        if expired && !self.committed_retry(id, &state.actions[index]) {
            let details = super::task_failure(activity, id, retry.cause);
            state.group.tasks.complete(&task, Err(details))?;
        } else {
            self.queue_python(id, state.actions[index].clone());
        }
        Ok(())
    }
}

/// A WebJobs entity call. The response envelope and its serialized result
/// are different JSON layers. Only the latter uses the requested result type.
#[must_use]
pub struct EntityCall {
    turn: Arc<AtomicBool>,
    target: String,
    operation: String,
    delivery: EventWait,
}
impl EntityCall {
    /// Inspect delivery without advancing the orchestration.
    #[must_use]
    pub fn delivery(&self) -> &EventWait {
        &self.delivery
    }

    /// Await and deserialize the nested result, preserving task failure details.
    ///
    /// # Errors
    /// Propagates suspension, invalid payloads and failed operations. Inspect
    /// the cause with [Context::python_task_failure].
    pub fn wait<T: DeserializeOwned>(&self, ctx: &mut Context<'_>) -> Result<T> {
        let response = ctx.await_event(&self.delivery)?;
        let result = response.get("result").unwrap_or(&Value::Null);
        let structured = response.get("failureDetails").filter(|v| v.is_object());
        if structured.is_some() || response.get("exceptionType").is_some() {
            let (kind, message) = if let Some(details) = structured {
                (
                    details["ErrorType"].as_str().unwrap_or_default(),
                    details["ErrorMessage"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                )
            } else {
                let content = match result.as_str() {
                    Some(raw) => from_json::<Value>(raw)?.unwrap_or_default(),
                    None => result.clone(),
                };
                let message = match content {
                    Value::String(text) => text,
                    Value::Null => String::new(),
                    other => other.to_string(),
                };
                (
                    response["exceptionType"].as_str().unwrap_or_default(),
                    message,
                )
            };
            let error_message = format!(
                "Operation '{}' on entity '{}' failed with error: {message}",
                self.operation, self.target
            );
            let details = TaskFailureDetails {
                error_type: kind.into(),
                error_message: error_message.clone(),
                ..Default::default()
            };
            return Err(OperationFailure(TaskFailureDetails {
                error_type: "durabletask.task.TaskFailedError".into(),
                error_message,
                inner_failure: Some(Box::new(details)),
                ..Default::default()
            })
            .into());
        }
        ensure!(
            response.is_null() || response.get("result").is_some(),
            "missing entity result"
        );
        ensure!(
            result.is_null() || result.is_string(),
            "expected serialized entity result"
        );
        let value = from_json::<Value>(json_payload(result.as_str()))?.unwrap_or_default();
        Ok(serde_json::from_value(value)?)
    }

    /// Stop at the call response or a named event. True means the call won.
    /// A timeout leaves the call outstanding for lock accounting.
    ///
    /// # Errors
    /// Propagates suspension and rejects inactive turns and unexpected history.
    pub fn wait_or_event(&self, ctx: &mut Context<'_>, name: &str) -> Result<bool> {
        active(ctx)?;
        ensure!(
            Arc::ptr_eq(&self.turn, &ctx.replaying),
            "inactive entity call"
        );
        ensure!(!name.is_empty(), "missing timeout event name");
        if self.delivery.is_complete() {
            return Ok(true);
        }
        if let Some(index) = ctx
            .buffered
            .iter()
            .position(|e| ctx.protocol.event_matches(&e.raised.name, name))
        {
            ctx.buffered.remove(index);
            return Ok(false);
        }
        match ctx.next_event_until(&[name], Some(&self.delivery))? {
            Some((_, Event::EventRaised(_))) => Ok(false),
            None if self.delivery.is_complete() => Ok(true),
            None => suspend(ctx),
            _ => ctx.mismatch("unexpected history during entity race".into()),
        }
    }
}

fn entity_action(message: Message) -> Action {
    Action::SendEntityMessage(SendEntityMessageAction {
        entity_message_type: Some(message),
    })
}

// Legacy send records carry the generated request ID in their serialized body.
// A missing marker means the send must be returned to the worker on this turn.
fn emit(
    ctx: &mut Context<'_>,
    target: &str,
    correlation: Option<&str>,
    message: Message,
) -> Result<bool> {
    active(ctx)?;
    let id = allocate(ctx)?;
    let next = ctx.event()?;
    if let Some(expected) = correlation
        && ctx
            .buffered
            .iter()
            .any(|pending| ctx.protocol.event_matches(&pending.raised.name, expected))
    {
        return ctx.mismatch(format!("entity response preceded its send at {id}"));
    }
    let Some((recorded, event)) = next else {
        ctx.queue_python(id, entity_action(message));
        return Ok(false);
    };
    if let Event::EventSent(sent) = event
        && recorded == id
        && sent.instance_id == target
    {
        if let Some(expected) = correlation {
            let body = serde_json::from_str::<Value>(json_payload(sent.input.as_deref()))?;
            if body["id"].as_str() != Some(expected) {
                return ctx.mismatch(format!("entity request changed at {id}"));
            }
        }
        return Ok(true);
    }
    ctx.mismatch(format!("entity send changed at {id}"))
}

struct Section {
    id: String,
    grant: EventWait,
    available: Vec<String>,
    busy: Vec<(String, EventWait)>,
}
impl Section {
    fn recover(&mut self) {
        self.busy.retain(|(target, wait)| {
            if wait.is_complete() {
                self.available.push(target.clone());
                false
            } else {
                true
            }
        });
    }
    fn release(&self, owner: &str, target: &str) -> EntityUnlockSentEvent {
        EntityUnlockSentEvent {
            critical_section_id: self.id.clone(),
            target_instance_id: Some(target.into()),
            parent_instance_id: Some(owner.into()),
        }
    }
}

/// Entity resources held by a single Python workflow turn. WebJobs uses
/// Python UUIDs and release order, unlike the Go DTS lock protocol.
#[derive(Default)]
pub struct EntityTurn {
    section: Option<Section>,
    outstanding: Vec<EntityUnlockSentEvent>,
    next_id: i32,
}
impl EntityTurn {
    /// Request locks in canonical order. Await the grant before calling a member.
    ///
    /// # Errors
    /// Rejects nested or empty lock sets, invalid replay state and changed markers.
    pub fn acquire(&mut self, ctx: &mut Context<'_>, targets: &[EntityId]) -> Result<EventWait> {
        active(ctx)?;
        ensure!(
            self.section.is_none() && !targets.is_empty(),
            "invalid entity lock request"
        );
        let mut sorted = targets.to_vec();
        sorted.sort_by(|a, b| (a.name(), a.key()).cmp(&(b.name(), b.key())));
        sorted.dedup();
        let members: Vec<_> = sorted.iter().map(ToString::to_string).collect();
        let id = ctx.request_id()?;
        let request = EntityLockRequestedEvent {
            critical_section_id: id.clone(),
            parent_instance_id: Some(ctx.instance_id.into()),
            lock_set: members.clone(),
            ..Default::default()
        };
        emit(
            ctx,
            &members[0],
            Some(&id),
            Message::EntityLockRequested(request),
        )?;
        let grant = ctx.register_event(&id)?;
        ctx.lifecycle.python_lock_members.clone_from(&members);
        self.section = Some(Section {
            id,
            grant: grant.clone(),
            available: members,
            busy: Vec::new(),
        });
        Ok(grant)
    }

    /// Start a correlated WebJobs operation. Calls in a critical section must
    /// target an available member. A response restores that member at the end.
    ///
    /// # Errors
    /// Rejects invalid state, busy targets, bad payloads and mismatched markers.
    pub fn call(
        &mut self,
        ctx: &mut Context<'_>,
        entity: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<EntityCall> {
        active(ctx)?;
        ensure!(!operation.is_empty(), "missing operation");
        let target = entity.to_string();
        if let Some(section) = &mut self.section {
            section.recover();
            ensure!(
                section.grant.is_complete()
                    && !section.grant.is_cancelled()
                    && section.available.contains(&target),
                "unavailable lock member"
            );
        }
        let id = ctx.request_id()?;
        let request = EntityOperationCalledEvent {
            request_id: id.clone(),
            operation: operation.into(),
            parent_instance_id: Some(ctx.instance_id.into()),
            target_instance_id: Some(target.clone()),
            input: ctx
                .converter
                .unwrap_or(&DEFAULT_DATA_CONVERTER)
                .serialize(input)?,
            ..Default::default()
        };
        emit(
            ctx,
            &target,
            Some(&id),
            Message::EntityOperationCalled(request),
        )?;
        let delivery = ctx.register_event(&id)?;
        if let Some(section) = &mut self.section {
            section.available.retain(|key| key != &target);
            section.busy.push((target.clone(), delivery.clone()));
        }
        Ok(EntityCall {
            turn: Arc::clone(&ctx.replaying),
            target,
            operation: operation.into(),
            delivery,
        })
    }

    /// Emit available releases. Retain busy members for terminal recovery
    /// without consuming historical action IDs for them.
    ///
    /// # Errors
    /// Rejects ungranted sections and inconsistent unlock markers.
    pub fn release(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        active(ctx)?;
        let Some(mut section) = self.section.take() else {
            return Ok(());
        };
        ensure!(
            section.grant.is_complete() && !section.grant.is_cancelled(),
            "lock not granted"
        );
        section.recover();
        ctx.lifecycle.python_lock_members.clear();
        for target in &section.available {
            let unlock = section.release(ctx.instance_id, target);
            if !emit(ctx, target, None, Message::EntityUnlockSent(unlock.clone()))? {
                self.outstanding.push(unlock);
            }
        }
        for (target, _) in &section.busy {
            self.outstanding
                .push(section.release(ctx.instance_id, target));
        }
        Ok(())
    }

    fn finish(mut self, response: &mut OrchestratorResponse) -> Result<()> {
        let Some(last) = response.actions.last() else {
            return Ok(());
        };
        let Some(Action::CompleteOrchestration(end)) = &last.orchestrator_action_type else {
            return Ok(());
        };
        let failed = end.orchestration_status == i32::from(OrchestrationStatus::Failed);
        if !failed {
            self.outstanding.clear();
        }
        if let Some(mut section) = self.section.take()
            && section.grant.is_complete()
            && !section.grant.is_cancelled()
        {
            section.recover();
            for target in section
                .available
                .iter()
                .chain(section.busy.iter().map(|(target, _)| target))
            {
                self.outstanding
                    .push(section.release(&response.instance_id, target));
            }
        }
        if self.outstanding.is_empty() {
            return Ok(());
        }
        let mut completion = response.actions.pop().context("missing completion")?;
        if failed {
            // A failing close discards ordinary pending work, including calls.
            response.actions.clear();
            response.custom_status = None;
        }
        let mut id = self.next_id.max(1);
        for unlock in self.outstanding {
            response.actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(entity_action(Message::EntityUnlockSent(unlock))),
            });
            id = id.checked_add(1).context("unlock ID overflow")?;
        }
        completion.id = id;
        response.actions.push(completion);
        Ok(())
    }
}

/// Python workflow with WebJobs entity calls and critical sections.
pub trait EntityWorkflow {
    const NAME: &'static str;
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    /// Execute the registered orchestration.
    ///
    /// # Errors
    /// Propagate suspension and failures from the replay context.
    fn run(&self, ctx: &mut Context<'_>, entities: &mut EntityTurn, input: Value) -> Result<Value>;
}
struct Owner<'a, W> {
    workflow: &'a W,
    entities: RefCell<EntityTurn>,
}
impl<W: EntityWorkflow> Workflow for Owner<'_, W> {
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let mut entities = self.entities.borrow_mut();
        let result = self.workflow.run(ctx, &mut entities, input);
        entities.next_id = ctx.next_id;
        // Route responses that followed a deciding timer before ordinary
        // subscriptions close. Only unrelated events belong to the next run.
        if ctx.rollover.is_some()
            && !ctx.waiting
            && ctx.mismatch.is_none()
            && ctx.event()?.is_some()
        {
            return ctx.mismatch("unconsumed history at entity rollover".into());
        }
        result
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("entity replay does not host activities")
    }
}

/// Replay a single inline Python entity turn, preserving lock obligations
/// through generator close and failed output conversion.
///
/// # Errors
/// Propagates control signals, inconsistent histories and action ID overflow.
pub fn replay_entities(
    workflow: &impl EntityWorkflow,
    request: OrchestratorRequest,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &Error),
) -> Result<OrchestratorResponse> {
    let owner = Owner {
        workflow,
        entities: RefCell::default(),
    };
    let mut response = dispatch_recovery::replay(&owner, request, close, log)?;
    owner.entities.into_inner().finish(&mut response)?;
    Ok(response)
}

struct Receipt(Option<oneshot::Sender<()>>);
impl Drop for Receipt {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}
type Delivery = (WorkItem, oneshot::Sender<()>);

/// Bounded intake for synchronous workflow code with asynchronous settlement.
/// Cancelling the awaiter releases intake capacity. The blocking worker keeps
/// ownership of the lease and settles it once, even after the awaiter exits.
pub struct DispatchQueue {
    permits: Semaphore,
    sender: mpsc::Sender<Delivery>,
    receiver: tokio::sync::Mutex<mpsc::Receiver<Delivery>>,
}
impl DispatchQueue {
    /// Create a queue with the specified intake and concurrency limit.
    ///
    /// # Errors
    /// Rejects zero or a limit larger than Tokio supports.
    pub fn new(limit: usize) -> Result<Self> {
        ensure!(
            (1..=Semaphore::MAX_PERMITS).contains(&limit),
            "invalid dispatch limit"
        );
        let (sender, receiver) = mpsc::channel(limit);
        Ok(Self {
            permits: Semaphore::new(limit),
            sender,
            receiver: tokio::sync::Mutex::new(receiver),
        })
    }

    /// Number of available intake permits.
    #[must_use]
    pub fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }

    /// Enqueue a routed lease and return its intake acknowledgement.
    /// The acknowledgement is independent of scheduler settlement.
    ///
    /// # Errors
    /// Returns an error if intake closes before the send.
    pub async fn enqueue(&self, item: WorkItem) -> Result<oneshot::Receiver<()>> {
        let (done, ack) = oneshot::channel();
        self.sender
            .send((item, done))
            .await
            .map_err(|_| anyhow::anyhow!("dispatch queue closed"))?;
        Ok(ack)
    }

    /// Dispatch the next lease for the registered workflow. The observer runs
    /// on the worker after settlement, including after cancellation of this future.
    ///
    /// # Errors
    /// Propagates closed intake, join errors and dispatch control signals.
    pub async fn process_next(
        &self,
        mut sink: impl Settlement + Send + 'static,
        workflow: impl Workflow + Send + 'static,
        reset: impl FnOnce() -> Result<()> + Send + 'static,
        settled: impl FnOnce(&Result<()>) + Send + 'static,
    ) -> Result<()> {
        let _permit = self.permits.acquire().await?;
        let (item, done) = self
            .receiver
            .lock()
            .await
            .recv()
            .await
            .context("dispatch queue closed")?;
        let _receipt = Receipt(Some(done));
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let result = runtime.block_on(dispatch_recovery::dispatch(
                &mut sink,
                item,
                |request, log| {
                    dispatch_recovery::replay(&workflow, request, || Ok(()), log).map(Some)
                },
                reset,
                |message, error| eprintln!("{message}: {error}"),
            ));
            settled(&result);
            result
        })
        .await?
    }
}

/// Bind an orchestration input decoder to the callback's declared argument type.
/// Use the returned closure as the workflow body.
pub fn typed_orchestrator<I: DeserializeOwned>(
    run: impl Fn(&mut Context<'_>, I) -> Result<Value>,
) -> impl Fn(&mut Context<'_>, Value) -> Result<Value> {
    move |ctx, input| run(ctx, serde_json::from_value(input)?)
}

/// A registration shared by an activity host and replay callers. The callback
/// signature supplies the default result type without executing it on replay.
pub struct TypedActivity<T> {
    name: &'static str,
    handler: fn(&crate::activity_context::ActivityContext<'_>, Value) -> Result<T>,
}
impl<T> TypedActivity<T> {
    /// Infer the output type from the registered activity function.
    #[must_use]
    pub fn new(
        name: &'static str,
        handler: fn(&crate::activity_context::ActivityContext<'_>, Value) -> Result<T>,
    ) -> Self {
        Self { name, handler }
    }

    /// Run the registered handler on an activity worker.
    ///
    /// # Errors
    /// Rejects incorrect routing and propagates host validation errors.
    pub fn execute(
        &self,
        host: &crate::activity_context::ActivityHost<'_>,
        request: ActivityRequest,
    ) -> Result<ActivityResponse>
    where
        T: serde::Serialize,
    {
        ensure!(request.name == self.name, "activity registration mismatch");
        host.execute(request, |ctx, input| {
            Ok(serde_json::to_value((self.handler)(ctx, input)?)?)
        })
    }

    /// Replay with the handler's declared return type.
    ///
    /// # Errors
    /// Propagates suspension, task failures, mismatched history and codec errors.
    pub fn call(&self, ctx: &mut Context<'_>, input: Option<&Value>) -> Result<T>
    where
        T: DeserializeOwned,
    {
        self.call_as(ctx, input)
    }

    /// Override the return type for this call only.
    ///
    /// # Errors
    /// Propagates suspension, task failures, mismatched history and codec errors.
    pub fn call_as<U: DeserializeOwned>(
        &self,
        ctx: &mut Context<'_>,
        input: Option<&Value>,
    ) -> Result<U> {
        let input = ctx
            .converter
            .unwrap_or(&DEFAULT_DATA_CONVERTER)
            .serialize(input)?;
        let action = Action::ScheduleTask(ScheduleTaskAction {
            name: self.name.into(),
            input,
            ..Default::default()
        });
        ctx.python_call(action, None, None, None)?
            .context("activity interrupted")
    }
}
