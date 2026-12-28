//! Cooperative Go event children and deferred cleanup on the sequential replay engine.
//!
//! A scope lasts one replay turn. Recreate it on every turn. Children run when the
//! parent waits for an event, a group or a task. Activity and timer calls remain
//! sequential. Return every suspension error to the executor with `?`.
//!
//! Adapted from Microsoft durabletask-go/task/{scheduler,orchestrator}.go.

use super::{ChildCall, Context, decode};
use crate::{
    EntityId, ReplayLogLevel, ReplaySafeLogger,
    activity_context::ActivityCall,
    composition::{Semantics, State, Task, TaskCollection},
    retry_policy::RetryPolicy,
    rollover::{ContinueAsNew, RolloverProtocol},
    wire::{EventRaisedEvent, OrchestratorAction, history_event::EventType as Event},
};
use anyhow::{Context as _, Result, bail, ensure};
use serde::Serialize;
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::{Rc, Weak},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// The engine is unloading a suspended task or a child whose parent has exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskBlocked;

impl fmt::Display for TaskBlocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("task blocked")
    }
}

impl std::error::Error for TaskBlocked {}

/// Local join counter shared by children in one replay. Updates need no history.
#[derive(Clone, Debug, Default)]
pub struct WaitGroup(Rc<Cell<usize>>);

impl WaitGroup {
    /// True once all reservations have been released.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.0.get() == 0
    }

    /// Reserve one completion.
    ///
    /// # Errors
    /// Rejects counter overflow.
    pub fn add(&self) -> Result<()> {
        self.0
            .set(self.0.get().checked_add(1).context("wait group overflow")?);
        Ok(())
    }

    /// Release one completion even during forced unload.
    ///
    /// # Errors
    /// Rejects completion without a corresponding reservation.
    pub fn done(&self) -> Result<()> {
        self.0.set(
            self.0
                .get()
                .checked_sub(1)
                .context("unbalanced wait group")?,
        );
        Ok(())
    }
}

/// A cached name bound to one turn's external-event inbox.
#[derive(Debug, Clone)]
pub struct EventChannel(Rc<str>);

/// A cached logger whose root tracks both replay and forced unload.
pub type TaskLogger<S> = ReplaySafeLogger<Box<dyn Fn() -> bool>, fn(ReplayLogLevel) -> bool, S>;

#[derive(Debug)]
struct Execution {
    replaying: Arc<AtomicBool>,
    unloading: Cell<bool>,
}

impl Execution {
    fn logger<S: Fn(ReplayLogLevel, &str)>(self: &Rc<Self>, sink: S) -> TaskLogger<S> {
        let execution = Rc::clone(self);
        ReplaySafeLogger::new(
            Box::new(move || {
                execution.replaying.load(Ordering::Relaxed) || execution.unloading.get()
            }),
            |_| true,
            sink,
        )
    }
}

/// Handle for cancellation of a child in its owning scope.
#[derive(Debug, Clone)]
pub struct ChildId {
    owner: Rc<Execution>,
    id: usize,
}

impl ChildId {
    /// Retain this child's replay and unload filter across cancellation.
    pub fn logger<S: Fn(ReplayLogLevel, &str)>(&self, sink: S) -> TaskLogger<S> {
        self.owner.logger(sink)
    }

    /// A child status belongs to the root, even after the child was pruned.
    ///
    /// # Errors
    /// Rejects a foreign root or a root undergoing teardown.
    pub fn set_status(&self, root: &mut TaskScope<'_, '_>, status: &str) -> Result<()> {
        ensure!(Rc::ptr_eq(&self.owner, &root.owner), "foreign child");
        root.set_status(status)
    }
}

/// Read-only progress for diagnosing suspended turns. Includes serialized data.
/// Do not log this snapshot if payloads are sensitive.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskProgress {
    /// Next durable action ID.
    pub next_id: i32,
    /// Number of GUIDs already allocated.
    pub guids: u64,
    /// Actions waiting for the host.
    pub actions: Vec<OrchestratorAction>,
    /// Registered event children in dispatch order.
    pub children: Vec<(usize, Vec<String>)>,
    /// Cached channel names.
    pub channels: Vec<String>,
    /// Number of local task handles allocated.
    pub tasks: usize,
    /// Unclaimed messages in arrival order.
    pub buffered: Vec<EventRaisedEvent>,
    /// Pending rollover, including the next input and version.
    pub rollover: Option<ContinueAsNew>,
    /// Options staged before the next rollover request.
    pub options: ContinueAsNew,
    /// Last live custom status.
    pub status: Option<String>,
}

type Cleanup<'s, 'h> = Box<dyn FnOnce(&mut TaskScope<'s, 'h>) -> Result<()> + 's>;
type Body<'s, 'h> =
    Box<dyn FnOnce(&mut TaskScope<'s, 'h>, usize, Option<String>) -> Result<()> + 's>;

struct Child<'s, 'h> {
    id: usize,
    events: Vec<String>,
    body: Body<'s, 'h>,
    cleanup: Option<Cleanup<'s, 'h>>,
}

type LocalTasks = RefCell<TaskCollection<String, String>>;

/// A non-owning view of a task at the current replay position.
/// Keeping this view cannot keep a suspended turn alive.
#[derive(Clone)]
pub struct TaskCompletion {
    owner: Weak<Execution>,
    tasks: Weak<LocalTasks>,
    task: Task,
}

impl TaskCompletion {
    /// Inspect completion without dispatching children or consuming events.
    ///
    /// # Errors
    /// Rejects use after the turn ends or during forced coroutine cleanup.
    pub fn is_completed(&self) -> Result<bool> {
        let tasks = self
            .tasks
            .upgrade()
            .context("outside orchestrator execution")?;
        let owner = self
            .owner
            .upgrade()
            .context("outside orchestrator execution")?;
        ensure!(!owner.unloading.get(), "outside an orchestration coroutine");
        Ok(!matches!(tasks.borrow().state(&self.task)?, State::Pending))
    }
}

/// One replay's root, pending event handlers and stack of deferred actions.
/// Only local coordination can continue after the engine withdraws durable access.
pub struct TaskScope<'s, 'h> {
    ctx: &'s mut Context<'h>,
    owner: Rc<Execution>,
    next_child: usize,
    children: Vec<Child<'s, 'h>>,
    deferred: Vec<Cleanup<'s, 'h>>,
    options: ContinueAsNew,
    channels: BTreeMap<String, Rc<str>>,
    tasks: Rc<LocalTasks>,
    allocated: usize,
}

fn invoke<T>(id: usize, callback: impl FnOnce() -> Result<T>) -> Result<T> {
    match catch_unwind(AssertUnwindSafe(callback)) {
        Ok(result) => result,
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("unknown panic");
            bail!("coroutine {id} panicked: {message}")
        }
    }
}

impl<'h> Context<'h> {
    /// Execute a Go task body with replayable cleanup. Return its result directly.
    /// Pending event children unload after root exit, including on panic.
    ///
    /// # Errors
    /// Propagates suspension, history errors, application failures and caught panics.
    pub fn task_scope<'s>(
        &'s mut self,
        body: impl FnOnce(&mut TaskScope<'s, 'h>) -> Result<Value>,
    ) -> Result<Value> {
        ensure!(
            self.protocol == RolloverProtocol::Go && !self.waiting && !self.rollover_is_terminal(),
            "inactive Go turn"
        );
        let mut scope = TaskScope {
            owner: Rc::new(Execution {
                replaying: Arc::clone(&self.replaying),
                unloading: Cell::new(false),
            }),
            ctx: self,
            next_child: 1,
            children: Vec::new(),
            deferred: Vec::new(),
            options: ContinueAsNew::default(),
            channels: BTreeMap::new(),
            tasks: Rc::new(RefCell::new(TaskCollection::new(Semantics::History))),
            allocated: 0,
        };
        let result = invoke(0, || body(&mut scope));
        let result = scope.unwind(0, result);
        scope.owner.unloading.set(true);
        while let Some(child) = scope.children.pop() {
            if let Some(cleanup) = child.cleanup {
                let _ = invoke(child.id, || cleanup(&mut scope));
            }
        }
        scope.owner.unloading.set(false);
        result
    }
}

impl<'s, 'h> TaskScope<'s, 'h> {
    fn active(&self) -> Result<()> {
        if self.owner.unloading.get()
            || self.ctx.waiting
            || self.ctx.lifecycle.terminated.is_some()
            || self.ctx.mismatch.is_some()
        {
            return Err(TaskBlocked.into());
        }
        Ok(())
    }

    /// Report actual history position independently of cleanup suppression.
    #[must_use]
    pub fn is_replaying(&self) -> bool {
        self.ctx.is_replaying()
    }

    /// Create a replay-safe logger that also observes forced unload at emission.
    pub fn logger<S: Fn(ReplayLogLevel, &str)>(&self, sink: S) -> TaskLogger<S> {
        self.owner.logger(sink)
    }

    /// Take an independent snapshot without consuming events or action IDs.
    #[must_use]
    pub fn progress(&self) -> TaskProgress {
        TaskProgress {
            next_id: self.ctx.next_id,
            guids: self.ctx.workflow.uuid_counter,
            actions: self
                .ctx
                .queued_actions
                .iter()
                .chain(self.ctx.pending.iter())
                .cloned()
                .collect(),
            children: self
                .children
                .iter()
                .map(|c| (c.id, c.events.clone()))
                .collect(),
            channels: self.channels.keys().cloned().collect(),
            tasks: self.allocated,
            buffered: self.ctx.buffered.iter().map(|e| e.raised.clone()).collect(),
            rollover: self.ctx.rollover.clone(),
            options: self.options.clone(),
            status: self.ctx.status.clone(),
        }
    }

    fn unwind<T>(&mut self, id: usize, mut outcome: Result<T>) -> Result<T> {
        while let Some(cleanup) = self.deferred.pop() {
            // Re-evaluate after each callback. A live defer can suspend on an
            // activity, leaving earlier defers with local cleanup only.
            let live = self.active().is_ok();
            self.owner.unloading.set(!live);
            let cleanup_result = invoke(id, || cleanup(self));
            self.owner.unloading.set(false);
            if live && let Err(error) = cleanup_result {
                outcome = Err(error);
            }
        }
        outcome
    }

    /// Register cleanup in reverse execution order for the current frame.
    ///
    /// # Errors
    /// Returns [TaskBlocked] after suspension.
    pub fn defer(&mut self, cleanup: impl FnOnce(&mut Self) -> Result<()> + 's) -> Result<()> {
        self.active()?;
        self.deferred.push(Box::new(cleanup));
        Ok(())
    }

    fn enqueue(
        &mut self,
        events: Vec<String>,
        body: Body<'s, 'h>,
        cleanup: Option<Cleanup<'s, 'h>>,
    ) -> Result<ChildId> {
        self.active()?;
        let id = self.next_child;
        self.next_child = id.checked_add(1).context("child ID overflow")?;
        self.children.push(Child {
            id,
            events,
            body,
            cleanup,
        });
        Ok(ChildId {
            owner: Rc::clone(&self.owner),
            id,
        })
    }

    /// Queue work for the next cooperative wait.
    ///
    /// # Errors
    /// Rejects inactive turns and exhausted IDs.
    pub fn spawn(&mut self, body: impl FnOnce(&mut Self) -> Result<()> + 's) -> Result<ChildId> {
        self.enqueue(Vec::new(), Box::new(move |scope, _, _| body(scope)), None)
    }

    /// Wait for one event in a child. The cleanup runs on delivery, explicit
    /// cancellation or forced unload. Only the first two allow durable work.
    ///
    /// # Errors
    /// Rejects inactive turns, empty event names and exhausted IDs.
    pub fn listen(
        &mut self,
        name: &str,
        body: impl FnOnce(&mut Self, Value) -> Result<()> + 's,
        cleanup: impl FnOnce(&mut Self) -> Result<()> + 's,
    ) -> Result<ChildId> {
        self.listen_any(&[name], move |scope, _, value| body(scope, value), cleanup)
    }

    /// Run one event handler on the earliest matching signal and discard the other
    /// subscriptions. The supplied index refers to the original name list.
    ///
    /// # Errors
    /// Rejects an empty selection, invalid names, inactive turns and exhausted IDs.
    pub fn listen_any(
        &mut self,
        names: &[&str],
        body: impl FnOnce(&mut Self, usize, Value) -> Result<()> + 's,
        cleanup: impl FnOnce(&mut Self) -> Result<()> + 's,
    ) -> Result<ChildId> {
        self.active()?;
        ensure!(
            !names.is_empty() && names.iter().all(|name| !name.is_empty()),
            "missing event name"
        );
        self.enqueue(
            names.iter().map(|name| (*name).to_owned()).collect(),
            Box::new(move |scope, at, raw| body(scope, at, decode(raw)?)),
            Some(Box::new(cleanup)),
        )
    }

    fn run_child(&mut self, at: usize, delivery: Option<(usize, Option<String>)>) -> Result<()> {
        let child = self.children.remove(at);
        let parent = std::mem::take(&mut self.deferred);
        self.deferred.extend(child.cleanup);
        let result = if let Some((index, payload)) = delivery {
            invoke(child.id, || (child.body)(self, index, payload))
        } else {
            Ok(())
        };
        let result = self.unwind(child.id, result);
        self.deferred = parent;
        result?;
        self.active()
    }

    /// Stop a pending child and await its cleanup in the still-live parent.
    ///
    /// # Errors
    /// Rejects stale handles and propagates suspension and cleanup failures.
    pub fn cancel_and_join(&mut self, child: ChildId) -> Result<()> {
        self.active()?;
        ensure!(Rc::ptr_eq(&self.owner, &child.owner), "foreign child");
        let at = self
            .children
            .iter()
            .position(|c| c.id == child.id)
            .context("child no longer waiting")?;
        self.run_child(at, None)
    }

    // Dispatch one ready child or the next matching delivery. The replay
    // engine retains all unrelated records for future waits or rollover.
    fn advance(&mut self, root: Option<&str>) -> Result<Option<Value>> {
        self.active()?;
        if let Some(at) = self.children.iter().position(|c| c.events.is_empty()) {
            self.run_child(at, Some((0, None)))?;
            return Ok(None);
        }
        let names: Vec<_> = self
            .children
            .iter()
            .flat_map(|c| c.events.iter().map(String::as_str))
            .chain(root)
            .collect();
        let raised = if let Some(at) = self.ctx.buffered.iter().position(|e| {
            names
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&e.raised.name))
        }) {
            self.ctx
                .buffered
                .remove(at)
                .context("missing buffered event")?
                .raised
        } else {
            match self.ctx.next_event(&names)? {
                Some((_, Event::EventRaised(raised))) => raised,
                Some((id, event)) => {
                    let message = "unexpected history during task wait".into();
                    return self.ctx.changed(id, &event, message);
                }
                None => {
                    self.ctx.waiting = true;
                    return Err(TaskBlocked.into());
                }
            }
        };
        if let Some((at, index)) = self.children.iter().enumerate().find_map(|(at, c)| {
            let index = c
                .events
                .iter()
                .position(|name| name.eq_ignore_ascii_case(&raised.name))?;
            Some((at, index))
        }) {
            self.run_child(at, Some((index, raised.input)))?;
            Ok(None)
        } else {
            Ok(Some(decode(raised.input)?))
        }
    }

    /// Await an event while dispatching active children in history order.
    ///
    /// # Errors
    /// Propagates child failures, invalid data and suspension.
    pub fn wait_event(&mut self, name: &str) -> Result<Value> {
        self.active()?;
        ensure!(!name.is_empty(), "missing event name");
        loop {
            if let Some(value) = self.advance(Some(name))? {
                return Ok(value);
            }
        }
    }

    /// Join a local counter while dispatching queued children.
    ///
    /// # Errors
    /// Propagates child failures and suspension.
    pub fn wait_group(&mut self, group: &WaitGroup) -> Result<()> {
        self.active()?;
        while group.0.get() != 0 {
            self.advance(None)?;
        }
        Ok(())
    }

    /// Open or reuse a case-insensitive event inbox.
    ///
    /// # Errors
    /// Rejects inactive scopes and empty names.
    pub fn channel(&mut self, name: &str) -> Result<EventChannel> {
        self.active()?;
        ensure!(!name.is_empty(), "missing event name");
        let key = name.to_ascii_lowercase();
        Ok(EventChannel(Rc::clone(
            self.channels
                .entry(key.clone())
                .or_insert_with(|| Rc::from(key)),
        )))
    }

    fn validate_channel(&self, channel: &EventChannel) -> Result<()> {
        self.active()?;
        ensure!(
            self.channels
                .get(channel.0.as_ref())
                .is_some_and(|c| Rc::ptr_eq(c, &channel.0)),
            "foreign event channel"
        );
        Ok(())
    }

    /// Register a child receive on a channel owned by this turn.
    ///
    /// # Errors
    /// Rejects foreign channels and inactive turns.
    pub fn listen_channel(
        &mut self,
        channel: &EventChannel,
        body: impl FnOnce(&mut Self, Value) -> Result<()> + 's,
        cleanup: impl FnOnce(&mut Self) -> Result<()> + 's,
    ) -> Result<ChildId> {
        self.validate_channel(channel)?;
        self.listen(&channel.0, body, cleanup)
    }

    /// Consume the oldest already buffered event, if present.
    ///
    /// # Errors
    /// Rejects inactive scopes, foreign handles and invalid JSON.
    pub fn try_receive(&mut self, channel: &EventChannel) -> Result<Option<Value>> {
        self.validate_channel(channel)?;
        let Some(at) = self
            .ctx
            .buffered
            .iter()
            .position(|e| e.raised.name.eq_ignore_ascii_case(&channel.0))
        else {
            return Ok(None);
        };
        let raised = self
            .ctx
            .buffered
            .remove(at)
            .context("missing buffered event")?
            .raised;
        Ok(Some(decode(raised.input)?))
    }

    /// Await one delivery through a cached channel.
    ///
    /// # Errors
    /// Propagates channel validation errors and event wait failures.
    pub fn receive(&mut self, channel: &EventChannel) -> Result<Value> {
        self.validate_channel(channel)?;
        self.wait_event(&channel.0)
    }

    /// Observe this task from other callbacks without borrowing the root.
    ///
    /// # Errors
    /// Rejects foreign tasks and inactive turns.
    pub fn observe_completion(&self, task: &Task) -> Result<TaskCompletion> {
        self.active()?;
        self.tasks.borrow().state(task)?;
        Ok(TaskCompletion {
            owner: Rc::downgrade(&self.owner),
            tasks: Rc::downgrade(&self.tasks),
            task: task.clone(),
        })
    }

    /// Reserve an unresolved task in this replay.
    ///
    /// # Errors
    /// Returns [TaskBlocked] during unload.
    pub fn new_task(&mut self) -> Result<Task> {
        self.active()?;
        self.allocated += 1;
        Ok(self.tasks.borrow_mut().leaf())
    }

    /// Resolve a local task once, retaining the raw payload for its consumer.
    ///
    /// # Errors
    /// Rejects foreign, duplicate or inactive resolutions.
    pub fn resolve(&mut self, task: &Task, payload: String) -> Result<()> {
        self.active()?;
        ensure!(
            self.tasks.borrow_mut().record(task, Ok(payload))?,
            "task already resolved"
        );
        Ok(())
    }

    /// Complete a new task on the next matching event.
    ///
    /// # Errors
    /// Rejects inactive scopes, exhausted IDs and empty names.
    pub fn subscribe(&mut self, name: &str) -> Result<Task> {
        self.active()?;
        ensure!(!name.is_empty(), "missing event name");
        let task = self.new_task()?;
        let destination = task.clone();
        self.enqueue(
            vec![name.into()],
            Box::new(move |scope, _, payload| {
                scope.resolve(&destination, payload.unwrap_or_else(|| "null".into()))
            }),
            None,
        )?;
        Ok(task)
    }

    /// Await a leaf's raw payload without invoking a data converter.
    ///
    /// # Errors
    /// Rejects foreign handles and propagates failure or suspension.
    pub fn await_task(&mut self, task: &Task) -> Result<String> {
        self.active()?;
        loop {
            match self.tasks.borrow().state(task)? {
                State::Value(value) => return Ok(value.clone()),
                State::Pending => {}
                State::Failed(error) => bail!("{error}"),
                _ => bail!("expected leaf task"),
            }
            self.advance(None)?;
        }
    }

    /// Await all positions. An empty join is local and succeeds during unload.
    ///
    /// # Errors
    /// Rejects foreign handles and propagates failure or suspension.
    pub fn when_all(&mut self, tasks: &[Task]) -> Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }
        self.active()?;
        let group = self.tasks.borrow_mut().when_all(tasks)?;
        self.allocated += 1;
        while matches!(self.tasks.borrow().state(&group)?, State::Pending) {
            self.advance(None)?;
        }
        if let State::Failed(error) = self.tasks.borrow().state(&group)? {
            bail!("{error}");
        }
        Ok(())
    }

    /// Return the first completed position in history order.
    ///
    /// # Errors
    /// Rejects empty or foreign groups and propagates suspension.
    pub fn when_any(&mut self, tasks: &[Task]) -> Result<usize> {
        self.active()?;
        let race = self.tasks.borrow_mut().when_any(tasks)?;
        self.allocated += 1;
        loop {
            if let State::Winner(winner) = self.tasks.borrow().state(&race)? {
                return tasks
                    .iter()
                    .position(|t| t == winner)
                    .context("unknown winning task");
            }
            self.advance(None)?;
        }
    }

    /// Run one handler after a task wins.
    ///
    /// # Errors
    /// Propagates [Self::when_any] errors without invoking the handler.
    pub fn select(&mut self, tasks: &[Task], handler: impl FnOnce(usize)) -> Result<()> {
        handler(self.when_any(tasks)?);
        Ok(())
    }

    /// Serialize input only after checking the turn, then await the activity.
    ///
    /// # Errors
    /// Propagates input, scheduling, retry and replay failures.
    pub fn activity<T: Serialize + ?Sized>(
        &mut self,
        name: &str,
        input: Option<&T>,
        retry: Option<&RetryPolicy>,
    ) -> Result<Value> {
        self.active()?;
        let mut call = ActivityCall::default();
        if let Some(value) = input {
            call.input = Some(serde_json::to_string(value)?);
        }
        self.ctx.call_activity(name, &call, retry)
    }

    /// Await a child orchestration with the worker default version.
    ///
    /// # Errors
    /// Propagates serialization, suspension and child failures.
    pub fn sub_orchestration(&mut self, name: &str, input: &impl Serialize) -> Result<()> {
        self.active()?;
        ensure!(!name.is_empty(), "missing child name");
        let child = ChildCall {
            name: name.into(),
            input: Some(serde_json::to_string(input)?),
            ..Default::default()
        };
        self.ctx.call_child(&child, None)
    }

    /// Call an entity operation without input.
    ///
    /// # Errors
    /// Propagates suspension and entity call failures.
    pub fn call_entity(&mut self, target: &EntityId, operation: &str) -> Result<Value> {
        self.active()?;
        self.ctx.call_entity(target, operation, None)
    }

    /// Await a sequential durable timer.
    ///
    /// # Errors
    /// Propagates suspension, clock errors and inconsistent history.
    pub fn timer(&mut self, delay: Duration) -> Result<()> {
        self.active()?;
        self.ctx.timer(delay)
    }

    /// Race a single event against a durable timeout. Zero only checks the inbox.
    ///
    /// # Errors
    /// Propagates suspension and invalid timer or event data.
    pub fn wait_timeout(&mut self, name: &str, delay: Duration) -> Result<Option<Value>> {
        self.active()?;
        if delay.is_zero() {
            let channel = self.channel(name)?;
            return self.try_receive(&channel);
        }
        Ok(self
            .ctx
            .wait_any_event(&[name], delay)?
            .map(|(_, value)| value))
    }

    /// Retain buffered external events on the next rollover.
    ///
    /// # Errors
    /// Rejects inactive turns.
    pub fn keep_unprocessed_events(&mut self) -> Result<()> {
        self.active()?;
        self.ctx
            .rollover
            .as_mut()
            .unwrap_or(&mut self.options)
            .keep_events = true;
        Ok(())
    }

    /// Stage a workflow version without initiating rollover.
    ///
    /// # Errors
    /// Rejects inactive turns.
    pub fn set_next_version(&mut self, version: &str) -> Result<()> {
        self.active()?;
        self.ctx
            .rollover
            .as_mut()
            .unwrap_or(&mut self.options)
            .new_version =
            (version.is_empty() || !version.trim().is_empty()).then(|| version.to_owned());
        Ok(())
    }

    /// Record a rollover intent.
    ///
    /// # Errors
    /// Rejects inactive turns.
    pub fn continue_as_new(&mut self, mut next: ContinueAsNew) -> Result<()> {
        self.active()?;
        next.keep_events |= self.options.keep_events;
        next.new_version = next.new_version.or_else(|| self.options.new_version.take());
        self.ctx.continue_as_new(next)
    }

    /// Send a typed event only while the turn is active.
    ///
    /// # Errors
    /// Propagates blocked cleanup, invalid arguments and replay errors.
    pub fn send(&mut self, instance: &str, name: &str, value: &impl Serialize) -> Result<()> {
        self.active()?;
        self.ctx.go_send_event(instance, name, value)
    }

    /// Signal an entity only while the turn is active.
    ///
    /// # Errors
    /// Propagates blocked cleanup, policy violations and replay errors.
    pub fn signal(
        &mut self,
        locks: &crate::entity_locks::EntityLocks,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        self.active()?;
        self.ctx.go_signal_entity(locks, target, operation, input)
    }

    /// Open a cancellation scope for this part of the turn.
    ///
    /// # Errors
    /// Rejects forced cleanup and propagates callback errors.
    pub fn scoped(
        &mut self,
        body: impl FnOnce(&mut super::task_cancel::Scopes<'_, '_>) -> Result<()>,
    ) -> Result<()> {
        self.active()?;
        body(&mut super::task_cancel::Scopes::new(self.ctx)?)
    }

    /// Store a Go string status verbatim.
    ///
    /// # Errors
    /// Rejects inactive turns.
    pub fn set_status(&mut self, status: &str) -> Result<()> {
        self.set_raw_status(status)
    }

    /// Store an already encoded custom status.
    ///
    /// # Errors
    /// Rejects inactive turns.
    pub fn set_raw_status(&mut self, status: &str) -> Result<()> {
        self.active()?;
        self.ctx.status = Some(status.into());
        Ok(())
    }

    /// Encode a typed custom status.
    ///
    /// # Errors
    /// Rejects inactive turns before invoking the serializer.
    pub fn set_status_value(&mut self, status: &impl Serialize) -> Result<()> {
        self.active()?;
        self.ctx.status = Some(serde_json::to_string(status)?);
        Ok(())
    }

    /// Acquire a section on this turn. A terminal decision releases every held member.
    ///
    /// # Errors
    /// Rejects forced cleanup and propagates lock errors and suspension.
    pub fn lock_entities(
        &mut self,
        targets: &[EntityId],
    ) -> Result<crate::entity_locks::SectionId> {
        self.active()?;
        let mut scopes = super::task_cancel::Scopes::new(self.ctx)?;
        scopes.lock_entities(&scopes.root(), targets, None)
    }

    /// Release only from a live callback. Forced teardown defers release to the executor.
    ///
    /// # Errors
    /// Rejects inactive turns and exhausted sequence numbers.
    pub fn unlock_entities(&mut self, token: crate::entity_locks::SectionId) -> Result<bool> {
        self.active()?;
        self.ctx.unlock_entities(token)
    }

    /// Reserve a sequence number for a custom durable action.
    ///
    /// # Errors
    /// Rejects inactive turns and sequence overflow.
    pub fn reserve_sequence(&mut self) -> Result<i32> {
        self.active()?;
        let id = self.ctx.next_id;
        self.ctx.next_id = id.checked_add(1).context("action ID overflow")?;
        Ok(id)
    }

    /// Allocate a deterministic GUID.
    ///
    /// # Errors
    /// Rejects inactive turns, invalid clocks and exhausted counters.
    pub fn new_guid(&mut self) -> Result<String> {
        self.active()?;
        self.ctx.new_guid()
    }
}
