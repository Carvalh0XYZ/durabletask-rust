// Sequential adaptation of durabletask-go/task/orchestrator.go and
// durabletask-python/durabletask/worker.py. See licenses/ and README.md.
pub mod activity_context;
pub mod entity_turns;
mod event_wait;
mod executor_calls;
mod executor_events;
pub mod local_wait;
mod replay_logger;
pub mod task_cancel;
pub mod task_registry;
pub mod task_teardown;
pub mod turn_history;
mod workflow_context;
pub use event_wait::{EventWait, WaitCancelled};
pub use executor_calls::{PythonRetryPolicy, executor_turns};
pub use executor_events::PythonExecutor;
pub use replay_logger::{ReplayLogLevel, ReplaySafeLogger};

use crate::{
    Workflow,
    failure_properties::{DurableError, from_error},
    retry_policy::{RetryMetric, RetryOptions, RetryOutcome, RetryPolicy, RetryTarget},
    rollover::{ContinueAsNew, RolloverProtocol},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
    worker_options::equal,
};
use anyhow::{Context as _, Result, bail, ensure};
use prost_types::Timestamp;
use serde_json::Value;
use std::time::Duration;

const DEFAULT_TIMER_INTERVAL_NS: i64 = 3 * 86400 * 1_000_000_000;

fn earlier(a: Timestamp, b: Timestamp) -> bool {
    (a.seconds, a.nanos) < (b.seconds, b.nanos)
}

fn add_ns(time: Timestamp, delta: i64) -> Result<Timestamp> {
    let total =
        i128::from(time.seconds) * 1_000_000_000 + i128::from(time.nanos) + i128::from(delta);
    let seconds = total.div_euclid(1_000_000_000);
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&seconds),
        "deadline outside protobuf timestamp range"
    );
    Ok(Timestamp {
        seconds: seconds as i64,
        nanos: total.rem_euclid(1_000_000_000) as i32,
    })
}

// Python datetimes hold whole microseconds. Compare its recorded times at that
// precision, or a truncated final deadline would start one more chunk.
fn earlier_micros(a: Timestamp, b: Timestamp) -> bool {
    (a.seconds, a.nanos / 1000) < (b.seconds, b.nanos / 1000)
}

/// One logical timer that a long delay splits into several durable timers.
///
/// The deadline is always the recomputed one: Go and Python never read a
/// recorded TimerCreated deadline. The recorded TimerFired deadline decides
/// whether another chunk follows, see [Context::chunk_fired].
#[derive(Clone, Copy)]
struct Chain {
    deadline: Timestamp,
    /// Deadline of the current chunk.
    at: Timestamp,
    interval_ns: i64,
    // Any firing of this chunk completes the timer.
    last: bool,
}

impl Chain {
    fn new(now: Timestamp, deadline: Timestamp, interval_ns: i64) -> Self {
        let mut chain = Self {
            deadline,
            at: deadline,
            interval_ns,
            last: true,
        };
        chain.last = chain.advance(now);
        chain
    }

    // Set the next chunk and report whether it reaches the deadline.
    fn advance(&mut self, from: Timestamp) -> bool {
        self.at = add_ns(from, self.interval_ns)
            .ok()
            .filter(|step| earlier(*step, self.deadline))
            .unwrap_or(self.deadline);
        self.at == self.deadline
    }
}

/// Fixed delay retry policy for an activity.
pub struct Retry {
    /// Includes the initial attempt.
    pub attempts: u32,
    /// Time between attempts.
    pub delay: Duration,
}

/// A child start that can differ from its parent in version, identity and metadata.
#[derive(Default)]
pub(crate) struct ChildCall {
    pub(crate) name: String,
    /// Omit to derive an ID from the parent and the action of each attempt.
    pub(crate) instance_id: Option<String>,
    /// Omit to send the worker default.
    pub(crate) version: Option<String>,
    /// Serialized payload, forwarded without JSON decoding.
    pub(crate) input: Option<String>,
    pub(crate) tags: std::collections::BTreeMap<String, String>,
    pub(crate) context_fields: std::collections::BTreeMap<String, String>,
}

// Keep wire metadata without storing the entire history oneof for every buffered message.
struct BufferedEvent {
    id: i32,
    timestamp: Option<Timestamp>,
    raised: EventRaisedEvent,
    arrival: u64,
}

impl BufferedEvent {
    fn into_record(self) -> HistoryEvent {
        HistoryEvent {
            event_id: self.id,
            timestamp: self.timestamp,
            event_type: Some(Event::EventRaised(self.raised)),
        }
    }
}

/// History that the workflow code cannot have produced. Replay of the same
/// records always meets it again, so a worker may fail the instance.
///
/// Replay reports this kind only for a recorded schedule that the pinned Go SDK
/// also rejects. Every other replay error leaves the cause open: an unexpected
/// result, an unreadable record or a history that a rewind has rewritten.
/// Abandon such a delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeterministicMismatch(String);

impl std::fmt::Display for DeterministicMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for DeterministicMismatch {}

struct Mismatch {
    reason: String,
    certain: bool,
}

// Go matches schedules by ID, kind, name and version. It ignores a different
// deadline, input or child ID, and so does this replay.
fn contradicts(action: Option<&Action>, event: &Event, inherited: Inherited<'_>) -> bool {
    match (action, event) {
        (Some(Action::ScheduleTask(a)), Event::TaskScheduled(e)) => {
            !equal(&a.name, &e.name)
                || !go_version(a.version.as_ref(), e.version.as_ref(), inherited.activity)
        }
        (Some(Action::CreateSubOrchestration(a)), Event::SubOrchestrationInstanceCreated(e)) => {
            !equal(&a.name, &e.name)
                || !go_version(a.version.as_ref(), e.version.as_ref(), inherited.child)
        }
        (Some(Action::CreateTimer(_)), Event::TimerCreated(_)) => false,
        (
            _,
            Event::TaskScheduled(_)
            | Event::SubOrchestrationInstanceCreated(_)
            | Event::TimerCreated(_),
        ) => true,
        _ => false,
    }
}

/// The versions that Go gives to a call without its own version.
#[derive(Clone, Copy)]
struct Inherited<'a> {
    /// The version of the parent.
    activity: &'a str,
    /// The worker default.
    child: &'a str,
}

// Go's versionsMatchReplayHistory. An absent recorded version predates version
// inheritance. An explicit empty one selects unversioned work.
fn go_version(now: Option<&String>, then: Option<&String>, inherited: &str) -> bool {
    let now = now.map_or("", String::as_str);
    equal(now, then.map_or("", String::as_str))
        || (then.is_none() && !inherited.is_empty() && equal(now, inherited))
}

fn is_result(event: &Event) -> bool {
    matches!(
        event,
        Event::TaskCompleted(_)
            | Event::TaskFailed(_)
            | Event::SubOrchestrationInstanceCompleted(_)
            | Event::SubOrchestrationInstanceFailed(_)
            | Event::TimerFired(_)
    )
}

/// A result that ends a history read as soon as a delivery settles it.
trait Settles {
    fn is_settled(&self) -> bool;
}

/// Suspension and termination seen so far. Go and Python apply them outside workflow code.
#[derive(Default)]
struct Lifecycle {
    python_lock_members: Vec<String>,
    suspended: bool,
    // An event won a race with these timers. Each may still fire once.
    losing_timers: std::collections::BTreeSet<i32>,
    // Each record keeps the replay flag of its own delivery.
    held: Vec<(HistoryEvent, bool)>,
    resumed: std::collections::VecDeque<(HistoryEvent, bool)>,
    terminated: Option<ExecutionTerminatedEvent>,
    // The workflow has returned. Late results can no longer schedule work.
    finished: bool,
}

/// Deterministic operations available during one replay turn.
pub struct Context<'a> {
    /// The instance whose history is being replayed.
    pub instance_id: &'a str,
    execution_id: Option<String>,
    entities_enabled: bool,
    maximum_timer_interval_ns: i64,
    locks: Option<crate::entity_locks::EntityLocks>,
    history: std::iter::Chain<std::vec::IntoIter<HistoryEvent>, std::vec::IntoIter<HistoryEvent>>,
    buffered: std::collections::VecDeque<BufferedEvent>,
    lifecycle: Lifecycle,
    subscriptions: event_wait::Subscriptions,
    scoped: task_cancel::ScopedTasks,
    unawaited: local_wait::Unawaited,
    groups: executor_turns::Groups,
    protocol: RolloverProtocol,
    rollover: Option<ContinueAsNew>,
    clock: Option<Timestamp>,
    workflow: workflow_context::State,
    past_remaining: usize,
    replaying: std::sync::Arc<std::sync::atomic::AtomicBool>,
    converter: Option<executor_events::Converter<'a>>,
    metrics: Vec<RetryMetric>,
    next_id: i32,
    pending: Option<OrchestratorAction>,
    queued_actions: Vec<OrchestratorAction>,
    waiting: bool,
    mismatch: Option<Mismatch>,
    status: Option<String>,
    omit_result: bool,
    encoding_output: bool,
    version: &'a str,
    child_version: &'a str,
    activities: &'a [&'a str],
}

impl Context<'_> {
    /// Run workflow code with a boundary for unwinding panics.
    ///
    /// Return this result from [Workflow::run]. An unwind discards an uncommitted
    /// action and custom status, even when a destructor panics after suspension.
    /// Normal suspension and replay mismatches still go through replay validation.
    /// Keep all external effects in activities. This cannot recover aborts or
    /// roll back application-owned state.
    ///
    /// # Errors
    /// Propagates workflow errors. A panic becomes a failed turn. Rejects calls
    /// after suspension or inside an existing terminal transition.
    pub fn guarded(
        &mut self,
        run: impl FnOnce(&mut Self) -> Result<Value> + std::panic::UnwindSafe,
    ) -> Result<Value> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "orchestration already suspended or completing"
        );
        // Only the context needs an unwind-safety assertion. Application
        // captures must satisfy UnwindSafe. Keep mismatch and lifecycle data
        // so this recovery cannot make a rejected history look valid.
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(self))) {
            Ok(outcome) => outcome,
            Err(payload) => {
                self.pending = None;
                self.queued_actions.clear();
                self.waiting = false;
                self.status = None;
                self.metrics.clear();
                let message = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("workflow panicked");
                Err(
                    crate::entity_dispatch::OperationFailure(TaskFailureDetails {
                        error_type: "RustWorkflowPanic".into(),
                        error_message: message.into(),
                        ..Default::default()
                    })
                    .into(),
                )
            }
        }
    }

    /// Convert a typed workflow result to JSON as a single terminal transition.
    ///
    /// Return this result directly from [Workflow::run]. During conversion,
    /// ContinueAsNew cannot replace the result and no new work can be scheduled.
    /// The converter must be deterministic and must not perform I/O.
    ///
    /// # Errors
    /// Propagates [Self::guarded] and converter errors. JSON encoding failures
    /// use the durable JsonEncodeOutputException category.
    pub fn complete_with<T: serde::Serialize>(
        &mut self,
        convert: impl FnOnce(&mut Self) -> Result<T> + std::panic::UnwindSafe,
    ) -> Result<Value> {
        ensure!(
            !self.encoding_output && self.rollover.is_none(),
            "orchestration already completing"
        );
        let result = self.guarded(move |ctx| {
            ctx.encoding_output = true;
            let output = convert(ctx)?;
            serde_json::to_value(output).map_err(|error| {
                crate::entity_dispatch::OperationFailure(TaskFailureDetails {
                    // Preserve the cross-SDK wire category used by is_caused_by.
                    error_type: "durabletask.internal.json_encode_output_exception.JsonEncodeOutputException".into(),
                    error_message: error.to_string(),
                    ..Default::default()
                }).into()
            })
        });
        self.encoding_output = false;
        result
    }

    /// Emit a Go event once. Committed EventSent records consume the matching action.
    ///
    /// # Errors
    /// Rejects inactive turns, invalid destinations, encoding failures and inconsistent history.
    pub fn go_send_event(
        &mut self,
        instance: &str,
        name: &str,
        value: &impl serde::Serialize,
    ) -> Result<()> {
        ensure!(
            self.protocol == RolloverProtocol::Go && !self.waiting && !self.rollover_is_terminal(),
            "inactive Go turn"
        );
        ensure!(
            !instance.trim().is_empty() && !instance.starts_with('@') && !name.trim().is_empty(),
            "invalid event destination"
        );
        let id = self.next_id;
        let replaying = crate::delivery_tracing::replayed(self.is_replaying());
        self.schedule_unawaited(Action::SendEvent(SendEventAction {
            instance: Some(OrchestrationInstance {
                instance_id: instance.into(),
                execution_id: None,
            }),
            name: name.into(),
            data: Some(serde_json::to_string(value)?),
        }))?;
        crate::delivery_tracing::sent(id, replaying);
        Ok(())
    }

    /// Replace the custom status for the current turn.
    pub fn set_status(&mut self, value: Value) {
        self.status = Some(value.to_string());
    }

    /// Request another execution of this instance after the current turn.
    ///
    /// Go finalizes the request on successful return. Python fixes the first request immediately.
    /// Return from the workflow after this call unless further Go-style delivery is required.
    ///
    /// # Errors
    /// Rejects a request after the workflow has already suspended.
    pub fn continue_as_new(&mut self, mut next: ContinueAsNew) -> Result<()> {
        ensure!(!self.waiting, "orchestration already suspended");
        if self.rollover_is_terminal() {
            return Ok(());
        }
        if let Some(previous) = self.rollover.take() {
            next.keep_events |= previous.keep_events;
            next.new_version = next.new_version.or(previous.new_version);
        }
        self.rollover = Some(next);
        Ok(())
    }

    fn rollover_is_terminal(&self) -> bool {
        self.encoding_output
            || (self.protocol == RolloverProtocol::Python && self.rollover.is_some())
    }

    fn decode_event(&self, raw: Option<String>) -> Result<Value> {
        if self.protocol == RolloverProtocol::Python {
            return Ok(serde_json::from_str(json_payload(raw.as_deref()))?);
        }
        decode(raw)
    }

    /// Wait for a single event. Matching buffered messages are consumed FIFO.
    ///
    /// # Errors
    /// Propagate suspension, invalid payloads and mismatched history with `?`.
    pub fn wait_event(&mut self, name: &str) -> Result<Value> {
        let raw = self.wait_event_raw(name)?;
        self.decode_event(raw)
    }

    /// Convert only the matching delivery with the requested payload type.
    ///
    /// # Errors
    /// Propagates suspension, history mismatch and payload conversion failures.
    pub fn wait_event_with<T>(
        &mut self,
        name: &str,
        converter: &impl crate::python_codec::DataConverter<T>,
    ) -> Result<Option<T>> {
        let raw = self.wait_event_raw(name)?;
        converter.deserialize(raw.as_deref())?.into_typed()
    }

    fn wait_event_raw(&mut self, name: &str) -> Result<Option<String>> {
        ensure!(
            !self.rollover_is_terminal(),
            "orchestration already continued as new"
        );
        ensure!(!self.waiting && !name.is_empty(), "invalid event wait");
        if let Some(index) = self
            .buffered
            .iter()
            .position(|e| self.protocol.event_matches(&e.raised.name, name))
        {
            let raw = self
                .buffered
                .remove(index)
                .context("missing buffered event")?
                .raised
                .input;
            return Ok(raw);
        }
        if let Some((id, event)) = self.next_event(&[name])? {
            if let Event::EventRaised(raised) = event {
                return Ok(raised.input);
            }
            let message = if self.converter.is_some() {
                executor_events::schedule_difference(id, &event, None)
            } else {
                format!("unexpected history while waiting for {name}")
            };
            return self.changed(id, &event, message);
        }
        self.waiting = true;
        bail!("waiting for external event")
    }

    /// Race the named external events against a durable timer in history order.
    ///
    /// Returns the first matching name's index and payload, or `None` on timeout.
    /// Go ignores ASCII case. Python uses Unicode case folding. Unselected messages stay in
    /// the inbox, including those delivered after a timeout in the same turn.
    ///
    /// # Errors
    /// Propagate suspension, invalid names, payloads and replay mismatches with `?`.
    pub fn wait_any_event(
        &mut self,
        names: &[&str],
        timeout: Duration,
    ) -> Result<Option<(usize, Value)>> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "cannot start an event wait"
        );
        ensure!(
            !names.is_empty() && names.iter().all(|s| !s.is_empty()),
            "missing event name"
        );
        self.race_events(names, timeout, None, None)
    }

    // An event cancels the timer it beats, unless the caller keeps the timer.
    // Then report its ID and chain in `kept` and leave its action in place.
    fn race_events(
        &mut self,
        names: &[&str],
        timeout: Duration,
        watched: Option<&EventWait>,
        mut kept: Option<&mut Option<(i32, Chain)>>,
    ) -> Result<Option<(usize, Value)>> {
        let protocol = self.protocol;
        let index = |name: &str| names.iter().position(|n| protocol.event_matches(name, n));
        let take = |ctx: &mut Self| {
            let (at, which) = ctx
                .buffered
                .iter()
                .enumerate()
                .find_map(|(at, e)| Some((at, index(&e.raised.name)?)))?;
            Some((which, ctx.buffered.remove(at)?.raised.input))
        };
        if let Some((which, raw)) = take(self) {
            return Ok(Some((which, self.decode_event(raw)?)));
        }
        let now = self.usable_clock()?;
        let deadline = add_ns(
            now,
            timeout
                .as_nanos()
                .try_into()
                .context("delay outside signed nanosecond range")?,
        )?;
        let mut chain = Chain::new(now, deadline, self.timer_interval_ns());
        let settles = watched.map(|wait| wait as &dyn Settles);
        loop {
            let id = self.next_id;
            let action = Action::CreateTimer(CreateTimerAction {
                fire_at: Some(chain.at),
            });
            // Python reserves the timer sequence number before cancellation.
            let reserved = self.reserve_python(&action)?;
            if let Some(kept) = &mut kept {
                **kept = Some((id, chain));
            }
            // A first-turn signal can arrive before a timer exists. Stop at
            // the winning delivery so trailing events stay in history.
            let next = self.next_event_until(names, settles)?;
            if let Some(wait) = watched.filter(|wait| wait.is_complete()) {
                self.acknowledge_python(id);
                return Ok(Some((0, wait.result()?)));
            }
            if let Some((_, Event::EventRaised(e))) = next {
                if reserved.is_some() && kept.is_none() {
                    self.acknowledge_python(id);
                }
                return Ok(Some((
                    index(&e.name).context("unexpected event name")?,
                    self.decode_event(e.input)?,
                )));
            }
            self.accept_action(action, reserved, next)?;
            let next = self.next_event_until(names, settles)?;
            if let Some(wait) = watched.filter(|wait| wait.is_complete()) {
                self.lifecycle.losing_timers.insert(id);
                return Ok(Some((0, wait.result()?)));
            }
            match next {
                Some((_, Event::EventRaised(e))) => {
                    self.lifecycle.losing_timers.insert(id);
                    return Ok(Some((
                        index(&e.name).context("unexpected event name")?,
                        self.decode_event(e.input)?,
                    )));
                }
                Some((_, Event::TimerFired(timer))) if timer.timer_id == id => {
                    if self.chunk_fired(&mut chain, timer.fire_at)? {
                        return Ok(None);
                    }
                }
                Some((at, event)) => {
                    return self.changed(at, &event, format!("unexpected event or timer for {id}"));
                }
                None => {
                    self.waiting = true;
                    bail!("waiting for external event or timer")
                }
            }
        }
    }

    fn timer_interval_ns(&self) -> i64 {
        match self.maximum_timer_interval_ns {
            0 => DEFAULT_TIMER_INTERVAL_NS,
            limit => limit,
        }
    }

    // Report whether the timer is done. Otherwise set its next chunk.
    // Go: the final chunk, a recorded firing at the deadline and a clock at the
    // deadline each complete it. The next chunk starts from the clock.
    // Python: an unsplit timer completes at any firing. A split one counts from
    // the recorded firing, even when its last chunk fired early. An absent
    // firing time reads as the epoch.
    fn chunk_fired(&mut self, chain: &mut Chain, fired: Option<Timestamp>) -> Result<bool> {
        if chain.last {
            return Ok(true);
        }
        if self.protocol == RolloverProtocol::Python {
            let fired = fired.unwrap_or_default();
            if !earlier_micros(fired, chain.deadline) {
                return Ok(true);
            }
            chain.advance(fired);
            return Ok(false);
        }
        if fired.is_some_and(|at| !earlier(at, chain.deadline)) {
            return Ok(true);
        }
        let now = self.usable_clock()?;
        if !earlier(now, chain.deadline) {
            return Ok(true);
        }
        chain.last = chain.advance(now);
        Ok(false)
    }

    fn begin_lock(
        &mut self,
        targets: &[crate::EntityId],
    ) -> Result<crate::entity_locks::SectionId> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "inactive turn"
        );
        let clock = self.step_clock()?;
        let locks = self.locks.as_mut().context("entity locks unsupported")?;
        locks.acquire_in_turn(
            targets,
            clock,
            &mut self.next_id,
            &mut self.workflow.uuid_counter,
        )
    }

    /// Inspect the active lock, including an abandoned request awaiting its grant.
    #[must_use]
    pub fn lock_phase(&self) -> Option<crate::entity_locks::LockPhase> {
        self.locks
            .as_ref()
            .and_then(crate::entity_locks::EntityLocks::phase)
    }

    /// Release a held section. Duplicate and stale release tokens have no effect.
    ///
    /// # Errors
    /// Rejects an inactive turn or exhausted sequence numbers.
    pub fn unlock_entities(&mut self, token: crate::entity_locks::SectionId) -> Result<bool> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "inactive turn"
        );
        self.locks
            .as_mut()
            .context("entity locks unsupported")?
            .release(token, &mut self.next_id)
    }

    fn event(&mut self) -> Result<Option<(i32, Event)>> {
        self.next_event(&[])
    }

    // Hold records that arrive during suspension. Termination ends the history,
    // so the workflow suspends at its current call.
    fn next_record(&mut self) -> Option<HistoryEvent> {
        loop {
            if self.lifecycle.terminated.is_some() {
                return None;
            }
            if let Some((record, replaying)) = self.lifecycle.resumed.pop_front() {
                self.replaying
                    .store(replaying, std::sync::atomic::Ordering::Relaxed);
                return Some(record);
            }
            let mut record = self.history.next()?;
            let replaying = self.past_remaining != 0;
            self.past_remaining = self.past_remaining.saturating_sub(1);
            match &mut record.event_type {
                Some(Event::ExecutionSuspended(_)) => self.lifecycle.suspended = true,
                Some(Event::ExecutionResumed(_)) => {
                    self.lifecycle.suspended = false;
                    if !replaying && !self.lifecycle.held.is_empty() {
                        crate::delivery_tracing::released();
                    }
                    self.lifecycle.resumed.extend(self.lifecycle.held.drain(..));
                }
                Some(Event::ExecutionTerminated(end)) => {
                    self.lifecycle.suspended = false;
                    self.lifecycle.terminated = Some(std::mem::take(end));
                }
                _ if self.lifecycle.suspended => self.lifecycle.held.push((record, replaying)),
                _ => {
                    self.replaying
                        .store(replaying, std::sync::atomic::Ordering::Relaxed);
                    return Some(record);
                }
            }
        }
    }

    fn next_event(&mut self, names: &[&str]) -> Result<Option<(i32, Event)>> {
        self.next_event_until(names, None)
    }

    fn next_event_until(
        &mut self,
        names: &[&str],
        watched: Option<&dyn Settles>,
    ) -> Result<Option<(i32, Event)>> {
        while let Some(record) = self.next_record() {
            let event = self.required(record.event_type, "unknown history event")?;
            if let Some(locks) = &mut self.locks
                && locks.observed_acquisition()
                && matches!(
                    event,
                    Event::EntityLockRequested(_)
                        | Event::EntityUnlockSent(_)
                        | Event::EntityLockGranted(_)
                        | Event::EventRaised(_)
                        | Event::EventSent(_)
                )
            {
                use crate::entity_locks::LockEvent;
                match locks.observe_in_turn(record.event_id, &event, &mut self.next_id) {
                    Ok(LockEvent::Consumed) => continue,
                    Ok(LockEvent::Granted(_)) => return Ok(Some((record.event_id, event))),
                    Ok(LockEvent::PassThrough) => {}
                    Err(error) => return self.mismatch(error.to_string()),
                }
            }
            match event {
                Event::OrchestratorStarted(_) => {
                    self.clock = self.workflow.observe_clock(self.protocol, record.timestamp);
                }
                // Service markers carry no operation in Go or Python.
                Event::OrchestratorCompleted(_)
                | Event::ExecutionRewound(_)
                | Event::GenericEvent(_) => (),
                Event::TimerFired(ref timer)
                    if self.lifecycle.losing_timers.remove(&timer.timer_id) => {}
                Event::EventRaised(mut raised) => {
                    if self.subscriptions.deliver(&mut raised) {
                        if watched.is_some_and(Settles::is_settled) {
                            return Ok(None);
                        }
                        continue;
                    }
                    if names
                        .iter()
                        .any(|name| self.protocol.event_matches(&raised.name, name))
                    {
                        return Ok(Some((record.event_id, Event::EventRaised(raised))));
                    }
                    self.buffered.push_back(BufferedEvent {
                        id: record.event_id,
                        timestamp: record.timestamp,
                        raised,
                        arrival: self.scoped.arrive(),
                    });
                }
                event @ (Event::EventSent(_) | Event::EntityOperationSignaled(_))
                    if self.protocol == RolloverProtocol::Python
                        && self.acknowledge_send(record.event_id, &event)? => {}
                event
                    if self.protocol == RolloverProtocol::Go
                        && self.acknowledge_go(record.event_id, &event)? => {}
                event if self.scoped.claim(&event) => {
                    if !self.lifecycle.finished {
                        self.scoped.set_aside(event);
                    }
                }
                event if self.unawaited.claim(&event, &self.queued_actions) => {}
                event => {
                    if let Some(event) = self.deliver_task(record.event_id, event)? {
                        return Ok(Some((record.event_id, event)));
                    }
                    if watched.is_some_and(Settles::is_settled) {
                        return Ok(None);
                    }
                }
            }
        }
        Ok(None)
    }

    // Python replay turns this into a failed workflow. In Go replay the cause
    // stays open unless the caller can name the changed record.
    fn mismatch<T>(&mut self, message: String) -> Result<T> {
        self.reject(message, self.protocol == RolloverProtocol::Python)
    }

    // Reject the next record. A schedule without a matching action proves that
    // the code changed. A result can be a duplicate that Go and Python ignore.
    fn changed<T>(&mut self, recorded: i32, event: &Event, message: String) -> Result<T> {
        let certain = match self.protocol {
            RolloverProtocol::Python => !is_result(event),
            RolloverProtocol::Go => {
                let queued = self.queued_actions.iter().find(|a| a.id == recorded);
                contradicts(
                    queued.and_then(|a| a.orchestrator_action_type.as_ref()),
                    event,
                    self.inherited(),
                )
            }
        };
        self.reject(message, certain)
    }

    fn reject<T>(&mut self, reason: String, certain: bool) -> Result<T> {
        // The first difference is the cause. A workflow can catch it and go on.
        self.mismatch.get_or_insert_with(|| Mismatch {
            reason: reason.clone(),
            certain,
        });
        bail!(reason)
    }

    // A workflow propagates SDK errors with `?`. Reject the turn when history
    // lacks a value, or replay would report the gap as a workflow failure.
    fn required<T>(&mut self, value: Option<T>, reason: &str) -> Result<T> {
        match value {
            Some(value) => Ok(value),
            None => self.reject(reason.into(), false),
        }
    }

    // The recorded clock for a timer, a retry delay or a limited wait.
    fn usable_clock(&mut self) -> Result<Timestamp> {
        self.required(self.clock, "no orchestration clock")?;
        self.step_clock()
    }

    // The workflow time for an SDK step. Workflow code cannot repair a bad
    // clock, so reject the turn. A suspended turn keeps its decision.
    pub(crate) fn step_clock(&mut self) -> Result<Timestamp> {
        match self.current_utc_datetime() {
            Err(error) if !self.waiting && !self.rollover_is_terminal() => {
                self.reject(error.to_string(), false)
            }
            time => time,
        }
    }

    // The time of a first attempt. Only a retry limit counts from it, so a bad
    // one does not matter without a limit.
    fn first_attempt(
        &mut self,
        first: Option<Timestamp>,
        limited: bool,
        now: Timestamp,
    ) -> Result<Timestamp> {
        if limited {
            let first = first.filter(workflow_context::valid);
            self.required(first, "no usable clock for the first attempt")
        } else {
            Ok(now)
        }
    }

    // The request ID of an SDK step, which includes the clock.
    fn request_id(&mut self) -> Result<String> {
        self.step_clock()?;
        self.new_uuid()
    }

    fn inherited(&self) -> Inherited<'_> {
        Inherited {
            activity: self.version,
            child: self.child_version,
        }
    }

    // Return a record to its place, ahead of the remaining history.
    fn put_back(&mut self, event_id: i32, event: Event) {
        let replaying = self.is_replaying();
        self.lifecycle.resumed.push_front((
            HistoryEvent {
                event_id,
                event_type: Some(event),
                timestamp: None,
            },
            replaying,
        ));
    }

    // Read the record of an action that does not block the workflow. A later
    // schedule leaves this action unrecorded: a rewind removes the schedule of
    // a failed activity and keeps those of its siblings. Go matches by ID.
    fn next_schedule(&mut self) -> Result<Option<(i32, Event)>> {
        match self.event()? {
            Some((recorded, event))
                if recorded > self.next_id
                    && matches!(
                        event,
                        Event::TaskScheduled(_)
                            | Event::SubOrchestrationInstanceCreated(_)
                            | Event::TimerCreated(_)
                            | Event::EventSent(_)
                            | Event::EntityOperationCalled(_)
                            | Event::EntityOperationSignaled(_)
                    ) =>
            {
                self.put_back(recorded, event);
                Ok(None)
            }
            next => Ok(next),
        }
    }

    // Confirm an action that stayed queued behind the schedule of a later one.
    fn acknowledge_go(&mut self, recorded: i32, event: &Event) -> Result<bool> {
        let Some(index) = self.queued_actions.iter().position(|a| a.id == recorded) else {
            return Ok(false);
        };
        let schedule = matches!(
            event,
            Event::TaskScheduled(_)
                | Event::SubOrchestrationInstanceCreated(_)
                | Event::TimerCreated(_)
                | Event::EventSent(_)
                | Event::EntityOperationCalled(_)
                | Event::EntityOperationSignaled(_)
        );
        if !schedule {
            return Ok(false);
        }
        let matches = self.queued_actions[index]
            .orchestrator_action_type
            .as_ref()
            .is_some_and(|action| self.recorded_as(action, event));
        if !matches {
            let message = format!("non-deterministic schedule at action {recorded}");
            return self.changed(recorded, event, message);
        }
        self.queued_actions.remove(index);
        Ok(true)
    }

    fn recorded_as(&self, action: &Action, event: &Event) -> bool {
        match (action, event) {
            // Go compares the request ID only. The answer has the same ID.
            (Action::SendEntityMessage(a), Event::EntityOperationCalled(e)) => {
                matches!(&a.entity_message_type,Some(send_entity_message_action::EntityMessageType::EntityOperationCalled(call))
                    if call.request_id==e.request_id)
            }
            (Action::CreateTimer(_), Event::TimerCreated(_)) => true,
            (Action::SendEvent(a), Event::EventSent(e))
                if self.protocol == RolloverProtocol::Go =>
            {
                a.instance
                    .as_ref()
                    .is_some_and(|target| target.instance_id == e.instance_id)
                    && a.name == e.name
                    // Go sends an empty text for a nil payload, and Rust sends null.
                    && json_payload(a.data.as_deref()) == json_payload(e.input.as_deref())
            }
            _ if self.protocol == RolloverProtocol::Go => {
                matches_go_schedule(action, event, self.inherited())
            }
            _ => matches_schedule(action, event),
        }
    }

    fn begin_action(&mut self, action: Action) -> Result<()> {
        ensure!(
            !self.rollover_is_terminal(),
            "orchestration already continued as new"
        );
        ensure!(!self.waiting, "orchestration already suspended");
        let reserved = self.reserve_python(&action)?;
        let next = self.event()?;
        self.accept_action(action, reserved, next)
    }

    fn accept_action(
        &mut self,
        action: Action,
        reserved: Option<i32>,
        next: Option<(i32, Event)>,
    ) -> Result<()> {
        let id = match reserved {
            Some(id) => id,
            None => {
                let id = self.next_id;
                self.next_id = id.checked_add(1).context("action ID overflow")?;
                id
            }
        };
        let Some((recorded, event)) = next else {
            // A reserved action already holds its place in the queue.
            if reserved.is_none() {
                self.pending = Some(OrchestratorAction {
                    id,
                    orchestrator_action_type: Some(action),
                });
            }
            self.waiting = true;
            bail!("scheduled")
        };
        if recorded != id || !self.recorded_as(&action, &event) {
            let message = if self.converter.is_some() {
                executor_events::schedule_difference(recorded, &event, Some(&action))
            } else {
                format!("non-deterministic schedule at action {id}")
            };
            if self.protocol == RolloverProtocol::Go && recorded == id {
                let certain = contradicts(Some(&action), &event, self.inherited());
                return self.reject(message, certain);
            }
            return self.changed(recorded, &event, message);
        }
        if reserved.is_some() {
            self.acknowledge_python(id);
        }
        Ok(())
    }

    fn schedule(&mut self, action: Action) -> Result<Event> {
        self.begin_action(action)?;
        let Some((_, result)) = self.event()? else {
            self.waiting = true;
            bail!("waiting")
        };
        Ok(result)
    }

    /// Call an entity on a DTS hub with a zero message reorder window.
    /// A confirmed send suspends until the matching response arrives.
    ///
    /// # Errors
    /// Propagate suspension, history mismatches and entity failures with `?`.
    pub fn call_entity(
        &mut self,
        target: &crate::EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<Value> {
        decode(self.call_entity_encoded(target, operation, input.map(Value::to_string))?)
    }

    pub(crate) fn call_entity_encoded(
        &mut self,
        target: &crate::EntityId,
        operation: &str,
        input: Option<String>,
    ) -> Result<Option<String>> {
        ensure!(
            self.entities_enabled,
            "entity calls require a zero reorder window"
        );
        if let Some(locks) = &self.locks {
            locks.check_sequential_call(target)?;
        }
        ensure!(!operation.is_empty(), "entity operation is required");
        let request_id = self.request_id()?;
        let call = EntityOperationCalledEvent {
            request_id: request_id.clone(),
            operation: operation.into(),
            input,
            parent_instance_id: Some(self.instance_id.into()),
            parent_execution_id: self.execution_id.clone(),
            target_instance_id: Some(target.to_string()),
            ..Default::default()
        };
        let action = Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type: Some(
                send_entity_message_action::EntityMessageType::EntityOperationCalled(call),
            ),
        });
        match self.schedule(action)? {
            Event::EntityOperationCompleted(e) if e.request_id == request_id => Ok(e.output),
            Event::EntityOperationFailed(e) if e.request_id == request_id => {
                Err(crate::entity_dispatch::OperationFailure(
                    self.required(e.failure_details, "missing entity failure")?,
                )
                .into())
            }
            other => self.changed(-1, &other, "unexpected entity reply".into()),
        }
    }

    /// Wait for a durable delay on the replay clock.
    ///
    /// # Errors
    /// Propagate suspension, out-of-range deadlines and history mismatches with `?`.
    pub fn timer(&mut self, delay: Duration) -> Result<()> {
        self.timer_with_limit(
            delay
                .as_nanos()
                .try_into()
                .context("delay outside signed nanosecond range")?,
            self.maximum_timer_interval_ns,
        )
    }

    /// Use the Go SDK's three-day default when the interval is zero.
    ///
    /// # Errors
    /// Propagate invalid intervals, suspension and replay errors with `?`.
    pub fn timer_with_limit(&mut self, delay_ns: i64, limit_ns: i64) -> Result<()> {
        ensure!(limit_ns >= 0, "negative timer interval");
        let interval = if limit_ns == 0 {
            DEFAULT_TIMER_INTERVAL_NS
        } else {
            limit_ns
        };
        let now = self.usable_clock()?;
        let deadline = add_ns(now, delay_ns)?;
        let mut chain = Chain::new(now, deadline, interval);
        loop {
            let id = self.next_id;
            let fired = match self.schedule(Action::CreateTimer(CreateTimerAction {
                fire_at: Some(chain.at),
            }))? {
                Event::TimerFired(e) if e.timer_id == id => e,
                other => {
                    let message = format!("unexpected timer result for {id}");
                    return self.changed(-1, &other, message);
                }
            };
            if self.chunk_fired(&mut chain, fired.fire_at)? {
                return Ok(());
            }
        }
    }

    /// Call a registered activity or child with captured Go retry settings.
    /// Activities use the parent version and children the worker default. Each
    /// child attempt has a fresh deterministic ID.
    /// An absent input stays absent on the wire.
    ///
    /// # Errors
    /// Propagate suspension, inconsistent history, invalid clocks and failed calls with `?`.
    pub fn call_with_retry(
        &mut self,
        name: &str,
        input: Option<Value>,
        options: &RetryOptions,
    ) -> Result<Value> {
        ensure!(!name.is_empty(), "missing task name");
        if options.target == RetryTarget::Activity {
            ensure!(self.activities.contains(&name), "unregistered activity");
        }
        let input = input.map(|v| v.to_string());
        let outcome = match options.target {
            RetryTarget::Activity => {
                let task = if self.protocol == RolloverProtocol::Go {
                    // Every attempt inherits the tags and context fields, as in Go.
                    let mut call = crate::activity_context::ActivityCall::default();
                    call.input = input;
                    self.activity_action(name, &call)?
                } else {
                    ScheduleTaskAction {
                        name: name.into(),
                        version: (!self.version.is_empty()).then(|| self.version.to_owned()),
                        input,
                        ..Default::default()
                    }
                };
                self.attempts(name, options, |_| Action::ScheduleTask(task.clone()))?
            }
            RetryTarget::SubOrchestration => {
                let child = ChildCall {
                    name: name.into(),
                    input,
                    ..Default::default()
                };
                let action = self.child_action(&child)?;
                self.attempts(name, options, action)?
            }
        };
        match outcome {
            Ok(result) => decode(result),
            Err((id, failure)) => Err(recorded_failure(name, id, failure)),
        }
    }

    /// Complete without a result, as Go does for a nil output.
    pub(crate) fn omit_result(&mut self) {
        self.omit_result = true;
    }

    /// Await a child and discard its output. A failure names the last attempt
    /// and keeps the child's details as its cause, as in Go.
    /// Explicit metadata takes precedence over inherited tags and context fields.
    pub(crate) fn call_child(
        &mut self,
        child: &ChildCall,
        retry: Option<&RetryPolicy>,
    ) -> Result<()> {
        self.child_result(child, retry).map(drop)
    }

    // The outer error suspends or rejects the turn. The inner error is the
    // recorded failure of the last attempt with its action ID.
    fn attempts(
        &mut self,
        name: &str,
        options: &RetryOptions,
        action: impl Fn(i32) -> Action,
    ) -> Result<Result<Option<String>, (i32, TaskFailureDetails)>> {
        let first = self.clock;
        let mut attempt = 0u32;
        loop {
            let id = self.next_id;
            let failure = match (options.target, self.schedule(action(id))?) {
                (RetryTarget::Activity, Event::TaskCompleted(e)) if e.task_scheduled_id == id => {
                    return Ok(Ok(e.result));
                }
                (RetryTarget::SubOrchestration, Event::SubOrchestrationInstanceCompleted(e))
                    if e.task_scheduled_id == id =>
                {
                    return Ok(Ok(e.result));
                }
                (RetryTarget::Activity, Event::TaskFailed(e)) if e.task_scheduled_id == id => {
                    e.failure_details
                }
                (RetryTarget::SubOrchestration, Event::SubOrchestrationInstanceFailed(e))
                    if e.task_scheduled_id == id =>
                {
                    e.failure_details
                }
                (_, other) => {
                    let message = format!("unexpected task result for {id}");
                    return self.changed(-1, &other, message);
                }
            };
            let failure = self.required(failure, "missing task failure")?;
            let failed_attempt = u64::from(attempt) + 1;
            if i64::from(attempt) + 1 >= options.policy().max_attempts || failure.is_non_retriable {
                return Ok(Err((id, failure)));
            }
            let now = self.usable_clock()?;
            let first = self.first_attempt(first, options.policy.reads_elapsed_time(), now)?;
            let delay =
                options
                    .policy
                    .next_delay(now, attempt, first, RetryOutcome::Failed(&failure));
            if delay.is_zero() {
                return Ok(Err((id, failure)));
            }
            if !self.is_replaying() {
                self.metrics.push(RetryMetric {
                    instance_id: self.instance_id.into(),
                    task_name: name.into(),
                    target: options.target,
                    failed_attempt,
                    next_attempt: failed_attempt + 1,
                    delay,
                });
            }
            self.timer(delay)?;
            attempt = attempt.checked_add(1).context("retry count overflow")?;
        }
    }

    /// Invoke a registered activity with a fixed retry policy.
    ///
    /// # Errors
    /// Propagate suspension, replay mismatches and exhausted failures with `?`.
    pub fn activity(&mut self, name: &str, input: Value, retry: Retry) -> Result<Value> {
        ensure!(self.activities.contains(&name), "unregistered activity");
        ensure!(retry.attempts > 0, "zero attempts");
        for attempt in 1..=retry.attempts {
            let id = self.next_id;
            let action = ScheduleTaskAction {
                name: name.into(),
                version: Some(self.version.into()),
                input: Some(input.to_string()),
                ..Default::default()
            };
            match self.schedule(Action::ScheduleTask(action))? {
                Event::TaskCompleted(e) if e.task_scheduled_id == id => return decode(e.result),
                Event::TaskFailed(e) if e.task_scheduled_id == id => {
                    let failure = self.required(e.failure_details, "missing activity failure")?;
                    if failure.is_non_retriable || attempt == retry.attempts {
                        return Err(recorded_failure(name, id, failure));
                    }
                    self.timer(retry.delay)?;
                }
                other => {
                    let message = format!("unexpected activity result for {id}");
                    return self.changed(-1, &other, message);
                }
            }
        }
        unreachable!()
    }
}

// Input, child ID and deadline can differ, for example after a change of the
// JSON text.
fn matches_go_schedule(action: &Action, event: &Event, inherited: Inherited<'_>) -> bool {
    !contradicts(Some(action), event, inherited)
        && matches!(
            (action, event),
            (Action::ScheduleTask(_), Event::TaskScheduled(_))
                | (
                    Action::CreateSubOrchestration(_),
                    Event::SubOrchestrationInstanceCreated(_)
                )
        )
}

// Python compares the kind and the exact name only.
fn matches_schedule(action: &Action, event: &Event) -> bool {
    match (action, event) {
        (Action::ScheduleTask(a), Event::TaskScheduled(e)) => a.name == e.name,
        (Action::CreateSubOrchestration(a), Event::SubOrchestrationInstanceCreated(e)) => {
            a.name == e.name
        }
        _ => false,
    }
}

fn json_payload(raw: Option<&str>) -> &str {
    raw.filter(|value| !value.is_empty()).unwrap_or("null")
}

pub(crate) fn decode(raw: Option<String>) -> Result<Value> {
    Ok(serde_json::from_str(raw.as_deref().unwrap_or("null"))?)
}

// The failure text stays the outer message. The cause lets a workflow tell a
// recorded failure from a suspension before it rolls back.
fn recorded_failure(name: &str, id: i32, details: TaskFailureDetails) -> anyhow::Error {
    let text = details.to_string();
    anyhow::Error::new(DurableError::TaskFailed {
        name: name.into(),
        id,
        details: Box::new(details),
    })
    .context(text)
}

pub(crate) fn failure(error: anyhow::Error) -> TaskFailureDetails {
    match error.downcast::<crate::entity_dispatch::OperationFailure>() {
        Ok(details) => details.0,
        Err(other) => crate::failure_properties::from_error(&other, |_| Default::default()),
    }
}

/// Evaluate one inline-history turn without acquiring or acknowledging work.
///
/// # Errors
/// Returns an error for unsupported or inconsistent history.
pub fn replay_turn<W: Workflow>(
    workflow: &W,
    request: OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    replay(workflow, request, String::new())
}

pub(crate) fn replay<W: Workflow>(
    w: &W,
    req: OrchestratorRequest,
    token: String,
) -> Result<OrchestratorResponse> {
    replay_with_protocol(w, req, token, RolloverProtocol::Go)
}

pub(crate) fn replay_with_protocol<W: Workflow>(
    w: &W,
    req: OrchestratorRequest,
    token: String,
    protocol: RolloverProtocol,
) -> Result<OrchestratorResponse> {
    replay_configured(w, req, token, protocol, None)
}

fn replay_configured<W: task_registry::ReplayTarget>(
    w: &W,
    req: OrchestratorRequest,
    token: String,
    protocol: RolloverProtocol,
    converter: Option<executor_events::Converter<'_>>,
) -> Result<OrchestratorResponse> {
    ensure!(
        !req.requires_history_streaming,
        "streaming history unsupported"
    );
    let entities_enabled = req
        .entity_parameters
        .as_ref()
        .and_then(|p| p.entity_message_reorder_window.as_ref())
        .is_some_and(|w| w.seconds == 0 && w.nanos == 0);
    // A rewind keeps some records of the failed run and drops others. Azure
    // Functions marks it with a generic event. Such a history, or one with an
    // unreadable record, cannot prove that the code changed.
    let intact = !req.past_events.iter().chain(&req.new_events).any(|record| {
        matches!(
            record.event_type,
            None | Some(Event::ExecutionRewound(_) | Event::GenericEvent(_))
        )
    });
    let mut ctx = Context {
        locks: if protocol == RolloverProtocol::Go && entities_enabled {
            Some(crate::entity_locks::EntityLocks::new(&req)?)
        } else {
            None
        },
        instance_id: &req.instance_id,
        execution_id: req.execution_id,
        maximum_timer_interval_ns: 0,
        entities_enabled,
        past_remaining: req.past_events.len(),
        replaying: Default::default(),
        converter,
        metrics: Vec::new(),
        history: req.past_events.into_iter().chain(req.new_events),
        buffered: Default::default(),
        lifecycle: Lifecycle::default(),
        subscriptions: Default::default(),
        scoped: Default::default(),
        unawaited: Default::default(),
        groups: Default::default(),
        clock: None,
        workflow: workflow_context::State::default(),
        protocol,
        rollover: None,
        next_id: match protocol {
            RolloverProtocol::Go => 0,
            RolloverProtocol::Python => 1,
        },
        pending: None,
        queued_actions: Vec::new(),
        waiting: false,
        mismatch: None,
        status: None,
        omit_result: false,
        encoding_output: false,
        version: w.task_version(),
        // Pinned Python sends no version without a configured default.
        child_version: match protocol {
            RolloverProtocol::Go => w.child_version(),
            RolloverProtocol::Python => "",
        },
        activities: w.activity_names(),
    };
    let Some((_, Event::ExecutionStarted(mut start))) = ctx.event()? else {
        bail!("missing execution start")
    };
    if start.name != w.task_name()
        || start.version.as_deref().unwrap_or_default() != w.task_version()
    {
        if converter.is_some() {
            return Ok(executor_events::failed(
                ctx.instance_id,
                ctx.next_id,
                ctx.status,
                "durabletask.worker.OrchestratorNotRegisteredError",
                format!("unregistered workflow {}", start.name),
            ));
        }
        bail!("unregistered workflow version");
    }
    ctx.workflow.bind(&mut start);
    let input = match converter {
        Some(_) if start.input.as_deref().is_none_or(str::is_empty) => Ok(Value::Null),
        Some(codec) => codec
            .deserialize(start.input.as_deref())
            .and_then(|decoded| decoded.into_typed())
            .map(Option::unwrap_or_default),
        None => ctx.decode_event(start.input),
    };
    let outcome = input.and_then(|input| w.run(&mut ctx, input));
    if !ctx.waiting && ctx.mismatch.is_none() {
        ctx.subscriptions.close();
        ctx.lifecycle.finished = true;
        // A one-way send may be acknowledged after the workflow returns, and
        // a task that lost its race may still report a result.
        match ctx.event() {
            Ok(None) => {}
            Ok(Some((id, event))) => {
                let message = if converter.is_some() {
                    executor_events::schedule_difference(id, &event, None)
                } else {
                    "unconsumed history".into()
                };
                let _ = ctx.changed::<()>(id, &event, message);
            }
            Err(error) if ctx.mismatch.is_none() => return Err(error),
            Err(_) => {}
        }
    }
    if let Some(Mismatch { reason, certain }) = ctx.mismatch {
        if converter.is_some() && certain {
            return Ok(executor_events::failed(
                ctx.instance_id,
                ctx.next_id,
                ctx.status,
                "durabletask.task.NonDeterminismError",
                reason,
            ));
        }
        if certain && intact && protocol == RolloverProtocol::Go {
            return Err(DeterministicMismatch(reason).into());
        }
        bail!(reason);
    }
    // Go lets termination replace a decision from the same turn. Python keeps it.
    let terminated = ctx
        .lifecycle
        .terminated
        .filter(|_| ctx.waiting || protocol == RolloverProtocol::Go);
    let actions = if ctx.lifecycle.suspended && protocol == RolloverProtocol::Go {
        // The next turn recreates every unrecorded action after the resume.
        ctx.queued_actions.clear();
        Vec::new()
    } else if let Some(end) = terminated {
        // A replaced decision has already used the next action ID.
        let id = ctx.next_id + i32::from(!ctx.waiting);
        let end = CompleteOrchestrationAction {
            orchestration_status: OrchestrationStatus::Terminated.into(),
            result: end.input,
            ..Default::default()
        };
        let end = OrchestratorAction {
            id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
        };
        ctx.pending.into_iter().chain([end]).collect()
    } else if ctx.waiting {
        ctx.pending.into_iter().collect()
    } else if let Some(mut next) = ctx.rollover
        && (outcome.is_ok() || protocol == RolloverProtocol::Python)
    {
        // Let the configured converter own the payload while the shared
        // rollover builder retains ordering, version and envelope semantics.
        let encoded = converter
            .map(|codec| {
                let input = next.input.take().filter(|value| !value.is_null());
                codec.serialize(input.as_ref())
            })
            .transpose()?;
        let mut action = next.into_action(
            ctx.next_id,
            protocol,
            &start.tags,
            ctx.buffered.into_iter().map(BufferedEvent::into_record),
        )?;
        if let (Some(result), Some(Action::CompleteOrchestration(end))) =
            (encoded, &mut action.orchestrator_action_type)
        {
            end.result = result;
        }
        vec![action]
    } else {
        let mut end = CompleteOrchestrationAction::default();
        if protocol == RolloverProtocol::Go {
            let mut metadata = CreateInstanceRequest::default();
            metadata.add_tags(&ctx.workflow.tags)?;
            end.tags = metadata.tags;
        }
        match outcome {
            Ok(value) => {
                end.orchestration_status = OrchestrationStatus::Completed.into();
                end.result = match converter {
                    _ if ctx.omit_result => None,
                    Some(codec) => codec.serialize((!value.is_null()).then_some(&value))?,
                    None => Some(value.to_string()),
                };
            }
            Err(error) => {
                end.orchestration_status = OrchestrationStatus::Failed.into();
                end.failure_details = Some(failure(error));
            }
        }
        vec![OrchestratorAction {
            id: ctx.next_id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
        }]
    };
    ctx.queued_actions.extend(actions);
    let mut actions = ctx.queued_actions;
    if let Some(locks) = ctx.locks
        && !ctx.lifecycle.suspended
        && locks.observed_acquisition()
    {
        // Release once before the terminal decision. A blocked turn only
        // flushes unconfirmed messages, including unlocks from a late grant.
        let (next, end) = if actions.last().is_some_and(|a| {
            matches!(
                a.orchestrator_action_type,
                Some(Action::CompleteOrchestration(_))
            )
        }) {
            let last = actions.pop().context("missing completion")?;
            let Some(Action::CompleteOrchestration(end)) = last.orchestrator_action_type else {
                bail!("expected completion")
            };
            (last.id, Some(end))
        } else {
            (ctx.next_id, None)
        };
        actions.extend(locks.into_actions(next, end)?);
        actions.sort_by_key(|action| action.id);
    }
    // Observers run after the decision. A metrics failure must not alter the response.
    for metric in ctx.metrics {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.on_retry(metric))).is_err() {
            eprintln!("retry metric callback panicked");
        }
    }
    Ok(OrchestratorResponse {
        instance_id: req.instance_id.clone(),
        actions,
        custom_status: ctx.status,
        completion_token: token,
        ..Default::default()
    })
}

impl Context<'_> {
    /// Run a Go workflow with typed output, a deterministic converter and
    /// failure properties. Return the result directly from Workflow::run.
    /// A panic preserves scheduled work and discards any rollover intent.
    ///
    /// # Errors
    /// Propagates suspension, replay errors and projected application failures.
    pub fn finalize_go<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> Result<T>,
        convert: impl FnOnce(T) -> Result<Value>,
        properties: impl FnMut(
            &(dyn std::error::Error + 'static),
        ) -> std::collections::BTreeMap<String, Value>,
    ) -> Result<Value> {
        ensure!(
            self.protocol == RolloverProtocol::Go && !self.waiting && !self.rollover_is_terminal(),
            "inactive Go turn"
        );
        let decision = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let result = run(self);
            match result {
                Err(err)
                    if self.waiting
                        || self.mismatch.is_some()
                        || err.is::<crate::entity_dispatch::OperationFailure>() =>
                {
                    Err(err)
                }
                Err(err) => Err(crate::entity_dispatch::OperationFailure(from_error(
                    &err, properties,
                ))
                .into()),
                Ok(_) if self.rollover.is_some() || self.waiting => Ok(Value::Null),
                Ok(value) => convert(value),
            }
        }));
        match decision {
            Ok(result) => result,
            Err(payload) => {
                self.rollover = None;
                self.waiting = false;
                self.queued_actions.extend(self.pending.take());
                Err(
                    crate::entity_dispatch::OperationFailure(crate::task_runtime::panic_details(
                        payload.as_ref(),
                    ))
                    .into(),
                )
            }
        }
    }
}
