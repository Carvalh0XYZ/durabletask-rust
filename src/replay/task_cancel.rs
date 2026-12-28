//! Go-style cancellation boundaries in an inline replay turn.
//!
//! Adapted from durabletask-go/task/{cancel,select,orchestrator}.go (licenses/go.txt).
//! Keep one [`Scopes`] for the turn. Register event waits and timers before
//! awaiting them. A blocking wait first runs queued siblings as nested
//! calls. They must return before the interrupted callback resumes. This
//! supports small, nested branches, not arbitrary coroutine interleavings.
//! Propagate replay suspension to the workflow.

use super::{Chain, ChildCall, Context, Retry, add_ns, decode, earlier};
use crate::{
    EntityId,
    activity_context::ActivityCall,
    channels::{Case, Channels},
    composition::{State, Task},
    entity_locks::{EntityLocks, LockPhase, SectionId},
    failure_properties::DurableError,
    rollover::RolloverProtocol,
    wire::{
        CreateTimerAction, OrchestratorAction, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    marker::PhantomData,
    sync::Arc,
    time::Duration,
};

/// An applied cancellation. A canceled wait has no payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Canceled;

impl fmt::Display for Canceled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("task canceled")
    }
}

impl std::error::Error for Canceled {}

/// Execution-local handle. A late child of a canceled scope is already canceled.
#[derive(Debug, Clone)]
pub struct Scope {
    owner: Arc<()>,
    index: usize,
}

/// Typed view of a named external event queue.
#[derive(Debug)]
pub struct EventChannel<T> {
    owner: Arc<()>,
    name: String,
    value: PhantomData<fn() -> T>,
}

impl<T> Clone for EventChannel<T> {
    fn clone(&self) -> Self {
        Self {
            owner: Arc::clone(&self.owner),
            name: self.name.clone(),
            value: PhantomData,
        }
    }
}

impl<T> PartialEq for EventChannel<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner) && self.name == other.name
    }
}
impl<T> Eq for EventChannel<T> {}

#[derive(Default)]
struct Node {
    children: Vec<usize>,
    tasks: Vec<Task>,
    canceled: bool,
}

struct Receiver {
    task: Task,
    case: usize,
    multiple: bool,
}

enum TaskError {
    Canceled,
    Remote(Box<DurableError>),
    InvalidInput(String),
}

/// Activities and timers that scopes started and history has not yet settled.
/// As in Go, a result settles its task whichever call reads the record.
/// This outlives the [`Scopes`] value, so a dropped loser may still report.
#[derive(Default)]
pub(super) struct ScopedTasks {
    activities: BTreeSet<i32>,
    timers: BTreeSet<i32>,
    // Results read by another call, for the next scoped wait.
    late: VecDeque<(u64, Event)>,
    arrivals: u64,
}

impl ScopedTasks {
    /// Accept one result of the right kind for each started task.
    pub(super) fn claim(&mut self, event: &Event) -> bool {
        match event {
            Event::TaskCompleted(e) => self.activities.remove(&e.task_scheduled_id),
            Event::TaskFailed(e) => self.activities.remove(&e.task_scheduled_id),
            Event::TimerFired(e) => self.timers.remove(&e.timer_id),
            _ => false,
        }
    }

    pub(super) fn set_aside(&mut self, event: Event) {
        let arrival = self.arrive();
        self.late.push_back((arrival, event));
    }

    /// Number results and buffered events in one history order.
    pub(super) fn arrive(&mut self) -> u64 {
        self.arrivals += 1;
        self.arrivals
    }
}

type Delivery = (usize, Option<String>);
type Callback<'a, 'w> = Box<dyn FnOnce(&mut Scopes<'a, 'w>) -> Result<()> + 'a>;

/// Coordinates one Go replay context with execution-local scopes and tasks.
pub struct Scopes<'a, 'w> {
    ctx: &'a mut Context<'w>,
    owner: Arc<()>,
    current: usize,
    nodes: Vec<Node>,
    requested: Vec<usize>,
    ready: VecDeque<(usize, Callback<'a, 'w>)>,
    outcomes: Channels<(), Delivery, TaskError>,
    activities: BTreeMap<i32, (Task, String)>,
    waits: BTreeMap<String, Vec<Receiver>>,
    timers: BTreeMap<i32, (Task, Chain)>,
}

impl<'a, 'w> Scopes<'a, 'w> {
    /// Borrow the inline context for the rest of this workflow's scoped operations.
    ///
    /// # Errors
    /// Rejects Python replay or a suspended or completing turn.
    pub fn new(ctx: &'a mut Context<'w>) -> Result<Self> {
        ensure!(
            ctx.protocol == RolloverProtocol::Go && !ctx.waiting && !ctx.rollover_is_terminal(),
            "expected active Go replay"
        );
        Ok(Self {
            ctx,
            owner: Arc::new(()),
            current: 0,
            nodes: vec![Node::default()],
            requested: Vec::new(),
            ready: VecDeque::new(),
            outcomes: Channels::new(),
            activities: BTreeMap::new(),
            waits: BTreeMap::new(),
            timers: BTreeMap::new(),
        })
    }

    /// Get the execution root.
    #[must_use]
    pub fn root(&self) -> Scope {
        Scope {
            owner: Arc::clone(&self.owner),
            index: 0,
        }
    }

    fn index(&self, scope: &Scope) -> Result<usize> {
        ensure!(
            Arc::ptr_eq(&self.owner, &scope.owner),
            "foreign cancellation scope"
        );
        Ok(scope.index)
    }

    fn active(&self, scope: &Scope) -> Result<usize> {
        let index = self.index(scope)?;
        if self.nodes[index].canceled || self.nodes[self.current].canceled {
            return Err(Canceled.into());
        }
        ensure!(
            !self.ctx.waiting && !self.ctx.rollover_is_terminal(),
            "inactive workflow"
        );
        Ok(index)
    }

    /// Derive a scope. A queued request is inherited at the next boundary.
    ///
    /// # Errors
    /// Rejects a foreign parent.
    pub fn child(&mut self, parent: &Scope) -> Result<Scope> {
        let index = self.index(parent)?;
        if self.nodes[index].canceled {
            return Ok(parent.clone());
        }
        let child = self.nodes.len();
        self.nodes[index].children.push(child);
        self.nodes.push(Node::default());
        Ok(Scope {
            owner: Arc::clone(&self.owner),
            index: child,
        })
    }

    /// Number of allocated scope records, including the root.
    #[must_use]
    pub fn scope_count(&self) -> usize {
        self.nodes.len()
    }

    /// Queue cancellation for a blocking wait or callback dispatch.
    ///
    /// # Errors
    /// Rejects a foreign scope.
    pub fn cancel(&mut self, scope: &Scope) -> Result<()> {
        let index = self.index(scope)?;
        self.requested.push(index);
        Ok(())
    }

    /// Inspect applied cancellation without advancing replay.
    ///
    /// # Errors
    /// Rejects a foreign scope.
    pub fn is_canceled(&self, scope: &Scope) -> Result<bool> {
        Ok(self.nodes[self.index(scope)?].canceled)
    }

    fn boundary(&mut self) -> Result<()> {
        if self.requested.is_empty() {
            return Ok(());
        }
        // Complete descendants before parents and siblings in creation order.
        let mut stack: Vec<_> = self
            .requested
            .drain(..)
            .rev()
            .map(|index| (index, false))
            .collect();
        while let Some((index, finish)) = stack.pop() {
            let node = &mut self.nodes[index];
            if finish {
                for task in node.tasks.drain(..) {
                    self.outcomes.record(&task, Err(TaskError::Canceled))?;
                }
            } else if !node.canceled {
                node.canceled = true;
                stack.push((index, true));
                stack.extend(node.children.drain(..).rev().map(|child| (child, false)));
            }
        }
        let tasks = self.outcomes.tasks();
        self.waits.retain(|_, stack| {
            stack.retain(|receiver| matches!(tasks.state(&receiver.task), Ok(State::Pending)));
            !stack.is_empty()
        });
        self.timers.retain(|id, (task, _)| {
            if matches!(tasks.state(task), Ok(State::Pending)) {
                return true;
            }
            if self.ctx.scoped.timers.remove(id) {
                self.ctx.lifecycle.losing_timers.insert(*id);
            }
            false
        });
        Ok(())
    }

    /// Queue a callback for [`Self::run_ready`]. A canceled branch never starts.
    ///
    /// # Errors
    /// Rejects a foreign scope.
    pub fn enqueue(
        &mut self,
        scope: &Scope,
        f: impl FnOnce(&mut Self) -> Result<()> + 'a,
    ) -> Result<()> {
        let index = self.index(scope)?;
        if !self.nodes[index].canceled {
            self.ready.push_back((index, Box::new(f)));
        }
        Ok(())
    }

    /// Run queued callbacks in order, checking cancellation before each start.
    ///
    /// # Errors
    /// Propagates suspension and all callback errors except [`Canceled`].
    pub fn run_ready(&mut self) -> Result<()> {
        self.boundary()?;
        while let Some((index, callback)) = self.ready.pop_front() {
            if self.nodes[index].canceled {
                continue;
            }
            let previous = std::mem::replace(&mut self.current, index);
            let result = callback(self);
            self.current = previous;
            if let Err(error) = result
                && !error.is::<Canceled>()
            {
                return Err(error);
            }
            self.boundary()?;
        }
        Ok(())
    }

    /// Join local callbacks under the caller's cancellation scope.
    ///
    /// # Errors
    /// Returns Canceled when the caller is stopped. Rejects a local deadlock.
    pub fn wait_group(&mut self, group: &super::task_teardown::WaitGroup) -> Result<()> {
        while !group.is_done() {
            self.boundary()?;
            if self.nodes[self.current].canceled {
                return Err(Canceled.into());
            }
            ensure!(!self.ready.is_empty(), "wait group has no runnable child");
            self.run_ready()?;
        }
        Ok(())
    }

    /// Run a single local send or receive, yielding to siblings if blocked.
    /// A canceled callback withdraws its registration before returning.
    ///
    /// # Errors
    /// Propagates cancellation, deadlock and channel ownership errors.
    pub fn rendezvous<T: Clone>(
        &mut self,
        local: &std::cell::RefCell<crate::channel_selection::Selections<T>>,
        operation: crate::channel_selection::Choice<T>,
    ) -> Result<crate::channels::Selected<T>> {
        use crate::{channel_selection::Choice, channels::Selected};
        ensure!(
            !matches!(operation, Choice::Task(_)),
            "expected a channel operation"
        );
        self.boundary()?;
        if self.nodes[self.current].canceled {
            return Err(Canceled.into());
        }
        let branch = local.borrow().scope();
        let wait = local.borrow_mut().select(&branch, &[operation])?;
        if wait.outcome().is_none() {
            let result = self.run_ready();
            if wait.outcome().is_none() {
                local.borrow_mut().cancel(&branch)?;
                result?;
                if self.nodes[self.current].canceled {
                    return Err(Canceled.into());
                }
                bail!("channel has no runnable peer");
            }
            result?;
        }
        match wait.outcome().context("missing channel result")? {
            Ok((_, Selected::Sent)) => Ok(Selected::Sent),
            Ok((_, Selected::Received(value))) => Ok(Selected::Received(value.clone())),
            Err(error) => Err((*error).into()),
            _ => bail!("expected a channel operation"),
        }
    }

    /// Set the current workflow status.
    pub fn set_status(&mut self, status: Value) {
        self.ctx.set_status(status);
    }

    /// Open a typed channel. Case variants share the same queue.
    ///
    /// # Errors
    /// Rejects empty names.
    pub fn channel<T>(&self, name: &str) -> Result<EventChannel<T>> {
        ensure!(!name.is_empty(), "empty event name");
        Ok(EventChannel {
            owner: Arc::clone(&self.owner),
            name: name.to_ascii_uppercase(),
            value: PhantomData,
        })
    }

    fn buffered(&mut self, names: &[&str]) -> Option<(usize, Option<String>)> {
        let (at, case) = self
            .ctx
            .buffered
            .iter()
            .enumerate()
            .find_map(|(at, event)| {
                let case = names
                    .iter()
                    .position(|name| name.eq_ignore_ascii_case(&event.raised.name))?;
                Some((at, case))
            })?;
        Some((case, self.ctx.buffered.remove(at)?.raised.input))
    }

    /// Consume a buffered payload without advancing history.
    ///
    /// # Errors
    /// Returns [`Canceled`] before touching the queue. Rejects foreign handles
    /// and returns a decoding error after consuming malformed input.
    pub fn try_receive<T: DeserializeOwned>(
        &mut self,
        scope: &Scope,
        channel: &EventChannel<T>,
    ) -> Result<Option<T>> {
        self.active(scope)?;
        ensure!(
            Arc::ptr_eq(&self.owner, &channel.owner),
            "foreign event channel"
        );
        self.buffered(&[&channel.name])
            .map(|(_, raw)| parse(raw))
            .transpose()
    }

    /// Wait for the next event and decode its payload.
    ///
    /// # Errors
    /// Propagates [`Self::select_event`] errors.
    pub fn receive<T: DeserializeOwned>(
        &mut self,
        scope: &Scope,
        channel: &EventChannel<T>,
    ) -> Result<T> {
        Ok(self.select_event(scope, std::slice::from_ref(channel))?.1)
    }

    /// Select the first matching event in history order. An already buffered
    /// event wins before queued cancellation. Applied cancellation wins first.
    ///
    /// # Errors
    /// Rejects empty cases, foreign handles and canceled scopes. Propagates
    /// replay suspension, history and payload errors.
    pub fn select_event<T: DeserializeOwned>(
        &mut self,
        scope: &Scope,
        cases: &[EventChannel<T>],
    ) -> Result<(usize, T)> {
        self.active(scope)?;
        ensure!(!cases.is_empty(), "selection requires an event");
        ensure!(
            cases
                .iter()
                .all(|case| Arc::ptr_eq(&self.owner, &case.owner)),
            "foreign event channel"
        );
        let names: Vec<_> = cases.iter().map(|case| case.name.as_str()).collect();
        if let Some((index, raw)) = self.buffered(&names) {
            return Ok((index, parse(raw)?));
        }
        let task = self.outcomes.leaf();
        self.nodes[scope.index].tasks.push(task.clone());
        if scope.index != self.current {
            self.nodes[self.current].tasks.push(task.clone());
        }
        for (case, name) in names.iter().enumerate() {
            let stack = self.waits.entry((*name).to_owned()).or_default();
            if stack.last().is_none_or(|receiver| receiver.task != task) {
                stack.push(Receiver {
                    task: task.clone(),
                    case,
                    multiple: names.len() > 1,
                });
            }
        }
        let (index, raw) = self.delivery(&task)?;
        Ok((index, parse(raw)?))
    }

    /// Register a single event task. Buffered deliveries are FIFO. Live
    /// deliveries go to the most recently registered matching task.
    ///
    /// # Errors
    /// Rejects empty names, inactive scopes and foreign handles.
    pub fn listen(&mut self, scope: &Scope, name: &str) -> Result<Task> {
        let index = self.active(scope)?;
        ensure!(!name.is_empty(), "empty event name");
        let task = self.outcomes.leaf();
        if let Some((_, raw)) = self.buffered(&[name]) {
            self.outcomes.record(&task, Ok((0, raw)))?;
        } else {
            self.nodes[index].tasks.push(task.clone());
            self.waits
                .entry(name.to_ascii_uppercase())
                .or_default()
                .push(Receiver {
                    task: task.clone(),
                    case: 0,
                    multiple: false,
                });
        }
        Ok(task)
    }

    /// Count live external event task registrations.
    #[must_use]
    pub fn pending_waits(&self) -> usize {
        self.waits.values().map(Vec::len).sum()
    }

    /// Schedule a single timer. Cancellation retires the wait while leaving a
    /// committed timer in history and a new timer in the outgoing action list.
    ///
    /// # Errors
    /// Rejects inactive scopes, delays beyond one timer interval and mismatched history.
    pub fn timer(&mut self, scope: &Scope, delay: Duration) -> Result<Task> {
        let index = self.active(scope)?;
        let delay = i64::try_from(delay.as_nanos())?;
        ensure!(
            delay <= super::DEFAULT_TIMER_INTERVAL_NS,
            "timer exceeds single interval"
        );
        let now = self.ctx.step_clock()?;
        let fire_at = add_ns(now, delay)?;
        let chain = Chain::new(now, fire_at, self.ctx.timer_interval_ns());
        let action = Action::CreateTimer(CreateTimerAction {
            fire_at: Some(fire_at),
        });
        let id = self.ctx.next_id;
        let next = self.ctx.next_schedule()?;
        if next.is_some() {
            self.ctx.accept_action(action, None, next)?;
        } else {
            self.ctx.next_id = id.checked_add(1).context("action ID overflow")?;
            self.ctx.queued_actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(action),
            });
        }
        let task = self.outcomes.leaf();
        self.nodes[index].tasks.push(task.clone());
        self.timers.insert(id, (task.clone(), chain));
        self.ctx.scoped.timers.insert(id);
        Ok(task)
    }

    /// Check the current outcome without running callbacks or reading history.
    ///
    /// # Errors
    /// Rejects handles created by another execution.
    pub fn is_completed(&self, task: &Task) -> Result<bool> {
        Ok(!matches!(
            self.outcomes.tasks().state(task)?,
            State::Pending
        ))
    }

    /// Encode an activity input. A local validation failure completes its
    /// task immediately without consuming a durable action ID.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates scheduling and replay errors.
    pub fn start_typed_activity(
        &mut self,
        scope: &Scope,
        name: &str,
        input: &impl serde::Serialize,
    ) -> Result<Task> {
        self.active(scope)?;
        match serde_json::to_string(input) {
            Ok(raw) => {
                let mut call = ActivityCall::default();
                call.input = Some(raw);
                self.start_activity(scope, name, &call)
            }
            Err(error) => {
                let task = self.outcomes.leaf();
                self.outcomes
                    .record(&task, Err(TaskError::InvalidInput(error.to_string())))?;
                Ok(task)
            }
        }
    }

    /// Register a parallel activity. Use wait or when_any to consume history.
    ///
    /// # Errors
    /// Rejects canceled scopes, unregistered activities and schedule mismatches.
    pub fn start_activity(
        &mut self,
        scope: &Scope,
        name: &str,
        call: &ActivityCall,
    ) -> Result<Task> {
        let index = self.active(scope)?;
        let id = self.ctx.next_id;
        self.ctx.queue_activity(name, call)?;
        let task = self.outcomes.leaf();
        self.nodes[index].tasks.push(task.clone());
        self.activities.insert(id, (task.clone(), name.into()));
        self.ctx.scoped.activities.insert(id);
        Ok(task)
    }

    /// Send a typed event from an active branch.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates event encoding and replay errors.
    pub fn send(
        &mut self,
        scope: &Scope,
        instance: &str,
        name: &str,
        value: &impl serde::Serialize,
    ) -> Result<()> {
        self.active(scope)?;
        self.ctx.go_send_event(instance, name, value)
    }

    /// Send an entity signal from an active scope.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates entity policy and replay errors.
    pub fn signal(
        &mut self,
        scope: &Scope,
        locks: &EntityLocks,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        self.active(scope)?;
        self.ctx.go_signal_entity(locks, target, operation, input)
    }

    // Consume one matching history item. The context retains all unrelated
    // events with their original metadata for later waits or carryover.
    fn advance(&mut self) -> Result<()> {
        if let Some(event) = self.next_aside() {
            return self.settle(event);
        }
        let names: Vec<_> = self.waits.keys().map(String::as_str).collect();
        // A direct read ends at the first result, so that a wait takes no more
        // history than it needs.
        let activities = std::mem::take(&mut self.ctx.scoped.activities);
        let timers = std::mem::take(&mut self.ctx.scoped.timers);
        let next = self.ctx.next_event(&names);
        self.ctx.scoped.activities = activities;
        self.ctx.scoped.timers = timers;
        match next? {
            Some((_, event))
                if matches!(event, Event::EventRaised(_)) || self.ctx.scoped.claim(&event) =>
            {
                self.settle(event)
            }
            Some((id, event)) => {
                let message = match &event {
                    Event::TaskCompleted(e) => {
                        format!("unexpected activity completion {}", e.task_scheduled_id)
                    }
                    Event::TaskFailed(e) => {
                        format!("unexpected activity failure {}", e.task_scheduled_id)
                    }
                    Event::TimerFired(e) => format!("unexpected timer {}", e.timer_id),
                    _ => format!("unexpected history at {id} during scoped wait"),
                };
                self.ctx.changed(id, &event, message)
            }
            None => {
                self.ctx.waiting = true;
                bail!("waiting for scoped task")
            }
        }
    }

    // Take the earliest result or awaited event that another call has read.
    // A registration drains matching events first, so a match arrived later.
    fn next_aside(&mut self) -> Option<Event> {
        let late = self.ctx.scoped.late.front().map(|(arrival, _)| *arrival);
        let raised = self.ctx.buffered.iter().position(|event| {
            self.waits
                .contains_key(&event.raised.name.to_ascii_uppercase())
        });
        match raised {
            Some(at) if late.is_none_or(|late| self.ctx.buffered[at].arrival < late) => {
                let event = self.ctx.buffered.remove(at)?;
                Some(Event::EventRaised(event.raised))
            }
            _ => self.ctx.scoped.late.pop_front().map(|(_, event)| event),
        }
    }

    // A sequential call has consumed all history up to its own result. Settle
    // the tasks that finished meanwhile before the workflow continues.
    fn settled<T>(&mut self, outcome: Result<T>) -> Result<T> {
        if !self.ctx.waiting && self.ctx.mismatch.is_none() {
            while let Some(event) = self.next_aside() {
                self.settle(event)?;
            }
        }
        outcome
    }

    // Record a claimed result. Tasks of a dropped Scopes have no observer left.
    fn settle(&mut self, event: Event) -> Result<()> {
        match event {
            Event::EventRaised(event) => {
                let name = event.name.to_ascii_uppercase();
                let stack = self
                    .waits
                    .get_mut(&name)
                    .context("missing event receiver")?;
                let receiver = stack.pop().context("empty event stack")?;
                if stack.is_empty() {
                    self.waits.remove(&name);
                }
                if receiver.multiple {
                    self.waits.retain(|_, others| {
                        others.retain(|other| other.task != receiver.task);
                        !others.is_empty()
                    });
                }
                self.outcomes
                    .record(&receiver.task, Ok((receiver.case, event.input)))?;
            }
            Event::TaskCompleted(event) => {
                if let Some((task, _)) = self.activities.remove(&event.task_scheduled_id) {
                    self.outcomes.record(&task, Ok((0, event.result)))?;
                }
            }
            Event::TaskFailed(event) => {
                let id = event.task_scheduled_id;
                let Some((task, name)) = self.activities.remove(&id) else {
                    return Ok(());
                };
                let Some(details) = event.failure_details else {
                    return self
                        .ctx
                        .mismatch(format!("missing failure details for activity {id}"));
                };
                let error = DurableError::TaskFailed {
                    name,
                    id,
                    details: Box::new(details),
                };
                self.outcomes
                    .record(&task, Err(TaskError::Remote(Box::new(error))))?;
            }
            Event::TimerFired(event) => {
                if let Some((task, chain)) = self.timers.remove(&event.timer_id) {
                    // Go splits a delay above the configured interval. A scoped
                    // timer has one part, so it must not end at an earlier one.
                    let part = event.fire_at.is_none_or(|at| earlier(at, chain.deadline));
                    if !chain.last && part {
                        let message = format!("scoped timer {} was split", event.timer_id);
                        return self.ctx.reject(message, false);
                    }
                    self.outcomes.record(&task, Ok((0, None)))?;
                }
            }
            _ => bail!("expected a scoped result"),
        }
        Ok(())
    }

    /// Return the index of the earliest completed task, including canceled
    /// tasks. Scope cancellation never hides a task from a live observer.
    ///
    /// # Errors
    /// Rejects empty or foreign cases. Propagates suspension and replay errors.
    pub fn when_any(&mut self, tasks: &[Task]) -> Result<usize> {
        let cases: Vec<_> = tasks.iter().map(Case::Task).collect();
        let observer = self.outcomes.scope();
        loop {
            if let Some((index, _)) = self.outcomes.select(&observer, &observer, &cases)? {
                return Ok(index);
            }
            if self.nodes[self.current].canceled {
                return Err(Canceled.into());
            }
            if !self.requested.is_empty() {
                self.boundary()?;
                continue;
            }
            if !self.ready.is_empty() {
                self.run_ready()?;
                continue;
            }
            self.advance()?;
        }
    }

    /// Await an activity, timer or event. Repeated reads retain the original outcome.
    ///
    /// # Errors
    /// Returns [`Canceled`] on cancellation. Propagates [`Self::when_any`] and JSON errors.
    pub fn wait(&mut self, task: &Task) -> Result<Value> {
        decode(self.delivery(task)?.1)
    }

    fn delivery(&mut self, task: &Task) -> Result<Delivery> {
        self.when_any(std::slice::from_ref(task))?;
        match self.outcomes.tasks().state(task)? {
            State::Value((_, delivery)) => Ok(delivery.clone()),
            State::Failed((_, TaskError::Remote(error))) => Err(error.as_ref().clone().into()),
            State::Failed((_, TaskError::Canceled)) => Err(Canceled.into()),
            State::Failed((_, TaskError::InvalidInput(message))) => Err(
                crate::failure_details::InvalidArgument::from(anyhow::anyhow!(message.clone()))
                    .into(),
            ),
            _ => bail!("expected a terminal scoped task"),
        }
    }

    /// Start an ordinary sequential activity in an active scope.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates [`Context::activity`] errors.
    pub fn activity(&mut self, scope: &Scope, name: &str, input: Value) -> Result<Value> {
        self.active(scope)?;
        let once = Retry {
            attempts: 1,
            delay: Duration::ZERO,
        };
        let outcome = self.ctx.activity(name, input, once);
        self.settled(outcome)
    }

    /// Await a child workflow with the default instance ID.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates child failure, suspension or replay errors.
    pub fn sub_orchestration(&mut self, scope: &Scope, name: &str) -> Result<()> {
        self.active(scope)?;
        let outcome = self.ctx.call_child(
            &ChildCall {
                name: name.into(),
                ..Default::default()
            },
            None,
        );
        self.settled(outcome)
    }

    /// Queue the acquisition before dispatching ready siblings. A cancellation
    /// signal wins only if observed before the grant. Propagate suspension with
    /// `?`. Release the token with Context::unlock_entities or on completion.
    ///
    /// # Errors
    /// Returns Canceled for an applied cancellation, or a replay or lock error.
    pub fn lock_entities(
        &mut self,
        scope: &Scope,
        targets: &[EntityId],
        cancel_on: Option<&str>,
    ) -> Result<SectionId> {
        let outcome = self.acquire(scope, targets, cancel_on);
        self.settled(outcome)
    }

    fn acquire(
        &mut self,
        scope: &Scope,
        targets: &[EntityId],
        cancel_on: Option<&str>,
    ) -> Result<SectionId> {
        self.active(scope)?;
        ensure!(cancel_on != Some(""), "empty cancellation event");
        let token = self.ctx.begin_lock(targets)?;
        self.run_ready()?;
        let names = cancel_on.as_slice();
        if !self.is_canceled(scope)? && self.ctx.lock_phase() != Some(LockPhase::Held) {
            if self.buffered(names).is_some() {
                self.cancel(scope)?;
            } else {
                match self.ctx.next_event(names)? {
                    Some(_) if self.ctx.lock_phase() == Some(LockPhase::Held) => return Ok(token),
                    Some((_, Event::EventRaised(_))) => self.cancel(scope)?,
                    Some((id, event)) => {
                        let message = format!("unexpected event {id} during lock acquisition");
                        return self.ctx.changed(id, &event, message);
                    }
                    None => {
                        self.ctx.waiting = true;
                        bail!("waiting for entity locks")
                    }
                }
            }
            self.boundary()?;
        }
        if self.is_canceled(scope)?
            && self
                .ctx
                .locks
                .as_mut()
                .context("missing lock state")?
                .cancel(token)
        {
            return Err(Canceled.into());
        }
        ensure!(
            self.ctx.lock_phase() == Some(LockPhase::Held),
            "lock was not granted"
        );
        Ok(token)
    }

    /// Call an entity from an active scope.
    ///
    /// # Errors
    /// Rejects inactive scopes and propagates [`Context::call_entity`] errors.
    pub fn call_entity(
        &mut self,
        scope: &Scope,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<Value> {
        self.active(scope)?;
        let outcome = self.ctx.call_entity(target, operation, input);
        self.settled(outcome)
    }
}

fn parse<T: DeserializeOwned>(raw: Option<String>) -> Result<T> {
    Ok(serde_json::from_str(raw.as_deref().unwrap_or("null"))?)
}
