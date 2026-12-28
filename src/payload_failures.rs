//! Python lock release accounting and inline fallback for oversized orchestration decisions.
//!
//! Drive [LockTurn] once per replay with the workflow's deterministic request IDs.
//! Feed committed history in order, including legacy sends, before preparing the response.
//! For an existing response, pass the outstanding snapshot to [externalize] directly.

use crate::{
    Context, EntityId, Workflow,
    dispatch_recovery::{Exception, Signal},
    entity_dispatch::OperationFailure,
    payload::{PayloadCodec, PayloadError, PayloadStore},
    retry_policy::RetryMetric,
    wire::{
        CompleteOrchestrationAction, EntityLockRequestedEvent, EntityOperationCalledEvent,
        EntityUnlockSentEvent, EventSentEvent, HistoryEvent, OrchestrationStatus,
        OrchestratorAction, OrchestratorRequest, OrchestratorResponse, SendEntityMessageAction,
        TaskFailureDetails, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::Value;
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    fmt,
};

/// Replay an already hydrated Python workflow, close its resources and upload outputs.
///
/// Use this in the preparation callback of [crate::dispatch_recovery::dispatch].
/// Workflows with an explicit Python entity lock section use [LockTurn::prepare].
///
/// # Errors
/// Propagates replay, control flow and [externalize] errors. Ordinary cleanup
/// errors and teardown cancellation are reported with the workflow identity.
pub fn replay_with_payloads<W: Workflow, S: PayloadStore + ?Sized>(
    workflow: &W,
    request: OrchestratorRequest,
    codec: &PayloadCodec<'_, S>,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &anyhow::Error),
) -> Result<OrchestratorResponse> {
    let response = replay_versioned(workflow, request, VersionStrategy::Fail, close, log)?
        .context("missing orchestration decision")?;
    externalize(response, Vec::new(), codec)
}

/// How to settle a workflow's explicit version failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionStrategy {
    /// Release the lease so another worker can process it.
    Reject,
    /// Complete the orchestration with the supplied failure details.
    Fail,
}

/// A mismatch detected by a version check during orchestration execution.
#[derive(Debug)]
pub struct VersionFailure(pub TaskFailureDetails);

impl fmt::Display for VersionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.error_message)
    }
}
impl std::error::Error for VersionFailure {}

struct Versioned<'a, W> {
    workflow: &'a W,
    mismatch: Cell<bool>,
}
impl<W: Workflow> Workflow for Versioned<'_, W> {
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        self.workflow
            .run(ctx, input)
            .map_err(|error| match error.downcast::<VersionFailure>() {
                Ok(VersionFailure(details)) => {
                    self.mismatch.set(true);
                    OperationFailure(details).into()
                }
                Err(other) => other,
            })
    }
    fn on_retry(&self, metric: RetryMetric) {
        self.workflow.on_retry(metric)
    }
    fn activity(&self, instance: &str, id: i32, name: &str, input: Value) -> Result<Value> {
        self.workflow.activity(instance, id, name, input)
    }
}

/// Replay and close a workflow that can report a [VersionFailure] during delivery.
///
/// The workflow supplies the version check. Registration validation still runs
/// before workflow entry. Return the decision directly to [crate::dispatch_recovery::dispatch].
/// A rejected version returns `None`, which abandons the delivery without a completion.
///
/// # Errors
/// Propagates invalid history and process control exceptions from replay.
pub fn replay_versioned<W: Workflow>(
    workflow: &W,
    request: OrchestratorRequest,
    strategy: VersionStrategy,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &anyhow::Error),
) -> Result<Option<OrchestratorResponse>> {
    let versioned = Versioned {
        workflow,
        mismatch: Cell::new(false),
    };
    let instance = request.instance_id.clone();
    let response =
        crate::dispatch_recovery::replay(&versioned, request, close, &mut |stage, error| {
            if stage == "generator teardown failed" {
                log(
                    &format!(
                        "{instance}: Failed to close orchestrator {} generator.",
                        W::NAME
                    ),
                    error,
                );
            } else {
                log(stage, error);
            }
        })?;
    if strategy == VersionStrategy::Reject && versioned.mismatch.get() {
        return Ok(None);
    }
    Ok(Some(response))
}

fn send(message: Message) -> Action {
    Action::SendEntityMessage(SendEntityMessageAction {
        entity_message_type: Some(message),
    })
}

fn unlock(action: &OrchestratorAction) -> Option<&EntityUnlockSentEvent> {
    let Some(Action::SendEntityMessage(send)) = &action.orchestrator_action_type else {
        return None;
    };
    match &send.entity_message_type {
        Some(Message::EntityUnlockSent(event)) => Some(event),
        _ => None,
    }
}

/// Externalize a decision or replace an oversized payload with a terminal inline failure.
///
/// Supply only outstanding releases. Already emitted unlock actions keep their IDs.
/// The fallback uses no store, exception metadata provider or user serialization.
///
/// # Errors
/// Propagates store and codec errors other than size failures. Cancellation is a
/// dispatch control signal. Rejects action ID overflow and foreign unlock owners.
pub fn externalize<S: PayloadStore + ?Sized>(
    mut response: OrchestratorResponse,
    outstanding: Vec<EntityUnlockSentEvent>,
    codec: &PayloadCodec<'_, S>,
) -> Result<OrchestratorResponse> {
    let instance = response.instance_id.clone();
    let error_message = match codec.externalize(&mut response, Some(&instance)) {
        Ok(()) => return Ok(response),
        Err(error @ PayloadError::TooLarge { .. }) => error.to_string(),
        Err(PayloadError::Cancelled(cause)) => {
            let cancelled = cause
                .downcast_ref::<Exception>()
                .filter(|e| e.is_control())
                .cloned()
                .unwrap_or_else(|| Exception::signal(Signal::Cancel, "payload upload cancelled"));
            return Err(cancelled.into());
        }
        Err(other) => return Err(other.into()),
    };
    // The codec never visits unlock messages. Retain them even if a store failed
    // after an earlier field was replaced, discarding every other action.
    let mut next = response
        .actions
        .iter()
        .map(|a| a.id)
        .max()
        .unwrap_or(-1)
        .checked_add(1)
        .context("failure action ID overflow")?;
    response.actions.retain(|a| unlock(a).is_some());
    ensure!(
        response
            .actions
            .iter()
            .filter_map(unlock)
            .all(|release| release.parent_instance_id.as_deref() == Some(instance.as_str())),
        "emitted unlock owner does not match response"
    );
    for release in outstanding {
        ensure!(
            release.parent_instance_id.as_deref() == Some(instance.as_str()),
            "unlock owner does not match response"
        );
        response.actions.push(OrchestratorAction {
            id: next,
            orchestrator_action_type: Some(send(Message::EntityUnlockSent(release))),
        });
        next = next.checked_add(1).context("failure action ID overflow")?;
    }
    let failure = TaskFailureDetails {
        error_type: "durabletask.internal.exceptions.PayloadSizeExceededError".into(),
        error_message,
        is_non_retriable: true,
        ..Default::default()
    };
    response.custom_status = None;
    response.actions.push(OrchestratorAction {
        id: next,
        orchestrator_action_type: Some(Action::CompleteOrchestration(
            CompleteOrchestrationAction {
                orchestration_status: OrchestrationStatus::Failed.into(),
                failure_details: Some(failure),
                ..Default::default()
            },
        )),
    });
    Ok(response)
}

/// Effect of one history record on Python entity operations.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Delivery {
    /// Route the original record to the workflow.
    PassThrough,
    /// A send or activity schedule was confirmed.
    Consumed,
    /// The active lock request was granted.
    Granted,
    /// A correlated operation finished. The original record retains any failure details.
    Reply {
        /// Request ID from the issued operation.
        request_id: String,
        /// Original encoded output, if present.
        output: Option<String>,
        /// True for a failed operation, including old exception envelopes.
        failed: bool,
    },
}

#[derive(Debug)]
struct Section {
    action_id: i32,
    id: String,
    members: Vec<String>,
    available: Vec<String>,
    granted: bool,
    legacy: bool,
}

impl Section {
    fn busy(&self) -> impl Iterator<Item = &String> {
        self.members
            .iter()
            .filter(|id| !self.available.contains(id))
    }

    fn release(&self, owner: &str, target: &str) -> EntityUnlockSentEvent {
        EntityUnlockSentEvent {
            critical_section_id: self.id.clone(),
            parent_instance_id: Some(owner.into()),
            target_instance_id: Some(target.into()),
        }
    }
}

#[derive(Debug)]
struct Call {
    action_id: i32,
    target: String,
    section: Option<String>,
    legacy: bool,
}

/// One-based Python action sequence with separate availability and unlock obligations.
///
/// Correlation IDs must come from the replaying workflow. Only confirmed markers
/// remove queued actions. An ordinary scope exit defers busy members to failure recovery.
#[derive(Debug)]
pub struct LockTurn {
    owner: String,
    next: i32,
    pending: Vec<OrchestratorAction>,
    section: Option<Section>,
    deferred: Vec<EntityUnlockSentEvent>,
    calls: HashMap<String, Call>,
    issued: HashSet<String>,
    scheduled: HashSet<i32>,
}

impl LockTurn {
    /// Start a fresh replay for the specified orchestration instance.
    #[must_use]
    pub fn new(owner: impl Into<String>) -> Self {
        Self {
            owner: owner.into(),
            next: 1,
            pending: Vec::new(),
            section: None,
            deferred: Vec::new(),
            calls: HashMap::new(),
            issued: HashSet::new(),
            scheduled: HashSet::new(),
        }
    }

    /// Inspect actions not yet confirmed in history.
    #[must_use]
    pub fn actions(&self) -> &[OrchestratorAction] {
        &self.pending
    }

    /// Return callable members in historical release order.
    #[must_use]
    pub fn available(&self) -> &[String] {
        self.section
            .as_ref()
            .filter(|s| s.granted)
            .map_or(&[], |s| s.available.as_slice())
    }

    fn enqueue(&mut self, action: Action) -> Result<()> {
        ensure!(
            !self.pending.last().is_some_and(|a| matches!(
                a.orchestrator_action_type,
                Some(Action::CompleteOrchestration(_))
            )),
            "action after completion"
        );
        let id = self.next;
        self.next = id.checked_add(1).context("action ID overflow")?;
        self.pending.push(OrchestratorAction {
            id,
            orchestrator_action_type: Some(action),
        });
        Ok(())
    }

    /// Schedule an activity or terminal decision in the shared action sequence.
    ///
    /// # Errors
    /// Rejects other action kinds and exhausted IDs.
    pub fn push(&mut self, action: Action) -> Result<()> {
        ensure!(
            matches!(
                action,
                Action::ScheduleTask(_) | Action::CompleteOrchestration(_)
            ),
            "expected activity or terminal action"
        );
        ensure!(
            !matches!(action, Action::CompleteOrchestration(_)) || self.section.is_none(),
            "exit the lock section before completion"
        );
        self.enqueue(action)
    }

    /// Request a sorted, deduplicated set of Python entities.
    ///
    /// # Errors
    /// Rejects an empty or nested request, reused correlation IDs and exhausted action IDs.
    pub fn acquire(&mut self, id: &str, entities: &[EntityId]) -> Result<()> {
        ensure!(
            self.section.is_none() && !entities.is_empty(),
            "empty or nested acquisition"
        );
        ensure!(
            !id.is_empty() && !self.issued.contains(id),
            "invalid section identifier"
        );
        let mut sorted: Vec<_> = entities.iter().collect();
        sorted.sort_unstable_by_key(|entity| (entity.name(), entity.key()));
        sorted.dedup();
        let members: Vec<_> = sorted.into_iter().map(ToString::to_string).collect();
        let action_id = self.next;
        self.enqueue(send(Message::EntityLockRequested(
            EntityLockRequestedEvent {
                critical_section_id: id.into(),
                lock_set: members.clone(),
                parent_instance_id: Some(self.owner.clone()),
                ..Default::default()
            },
        )))?;
        self.issued.insert(id.into());
        self.section = Some(Section {
            action_id,
            id: id.into(),
            available: members.clone(),
            members,
            granted: false,
            legacy: false,
        });
        Ok(())
    }

    /// Start an operation, reserving a member only for the section active at issuance.
    ///
    /// # Errors
    /// Rejects missing operations, invalid IDs, unavailable members and exhausted action IDs.
    pub fn call(
        &mut self,
        id: &str,
        target: &EntityId,
        operation: &str,
        input: Option<String>,
    ) -> Result<()> {
        ensure!(
            !id.is_empty() && !self.issued.contains(id) && !operation.is_empty(),
            "invalid entity call"
        );
        let target = target.to_string();
        let slot = if let Some(section) = &self.section {
            ensure!(section.granted, "lock acquisition pending");
            Some(
                section
                    .available
                    .iter()
                    .position(|key| *key == target)
                    .context("entity unavailable in current section")?,
            )
        } else {
            None
        };
        let action_id = self.next;
        self.enqueue(send(Message::EntityOperationCalled(
            EntityOperationCalledEvent {
                request_id: id.into(),
                operation: operation.into(),
                input,
                parent_instance_id: Some(self.owner.clone()),
                target_instance_id: Some(target.clone()),
                ..Default::default()
            },
        )))?;
        let section = if let (Some(section), Some(slot)) = (&mut self.section, slot) {
            section.available.remove(slot);
            Some(section.id.clone())
        } else {
            None
        };
        self.issued.insert(id.into());
        self.calls.insert(
            id.into(),
            Call {
                action_id,
                target,
                section,
                legacy: false,
            },
        );
        Ok(())
    }

    /// Snapshot outstanding releases without modifying the active lock set.
    #[must_use]
    pub fn releases(&self) -> Vec<EntityUnlockSentEvent> {
        let mut releases = self.deferred.clone();
        if let Some(s) = &self.section {
            releases.extend(
                s.available
                    .iter()
                    .chain(s.busy())
                    .map(|key| s.release(&self.owner, key)),
            );
        }
        releases
    }

    /// Close the current scope and emit only historically available members.
    ///
    /// # Errors
    /// Rejects missing grants and insufficient remaining IDs.
    pub fn exit(&mut self) -> Result<()> {
        let s = self.section.as_ref().context("no active section")?;
        ensure!(s.granted, "lock acquisition pending");
        self.next
            .checked_add(i32::try_from(s.available.len())?)
            .context("unlock action ID overflow")?;
        let s = self.section.take().context("no active section")?;
        self.deferred
            .extend(s.busy().map(|key| s.release(&self.owner, key)));
        for key in &s.available {
            self.enqueue(send(Message::EntityUnlockSent(s.release(&self.owner, key))))?;
        }
        Ok(())
    }

    fn grant(&mut self, id: &str) -> Result<Delivery> {
        let section = self.section.as_mut().context("unexpected grant")?;
        ensure!(
            !self
                .pending
                .iter()
                .any(|action| action.id == section.action_id),
            "unconfirmed lock request"
        );
        ensure!(
            section.id == id && !section.granted,
            "unexpected lock grant"
        );
        section.granted = true;
        Ok(Delivery::Granted)
    }

    fn reply(&mut self, id: &str, output: Option<String>, failed: bool) -> Result<Delivery> {
        if let Some(call) = self.calls.get(id) {
            ensure!(
                !self.pending.iter().any(|a| a.id == call.action_id),
                "unconfirmed entity call"
            );
        }
        let Some(call) = self.calls.remove(id) else {
            return Ok(Delivery::PassThrough);
        };
        if let Some(section) = &mut self.section
            && call.section.as_ref() == Some(&section.id)
        {
            section.available.push(call.target);
        }
        Ok(Delivery::Reply {
            request_id: id.into(),
            output,
            failed,
        })
    }

    /// Process one replay record and return its effect on the waiting workflow.
    ///
    /// # Errors
    /// Rejects malformed legacy replies, mismatched send markers and invalid grants.
    pub fn observe(&mut self, record: &HistoryEvent) -> Result<Delivery> {
        let event = record
            .event_type
            .as_ref()
            .context("missing history event")?;
        match event {
            Event::TaskCompleted(e) => {
                ensure!(
                    self.scheduled.remove(&e.task_scheduled_id),
                    "unexpected activity result"
                );
                return Ok(Delivery::PassThrough);
            }
            Event::TaskFailed(e) => {
                ensure!(
                    self.scheduled.remove(&e.task_scheduled_id),
                    "unexpected activity failure"
                );
                return Ok(Delivery::PassThrough);
            }
            Event::EntityLockGranted(e) => return self.grant(&e.critical_section_id),
            Event::EntityOperationCompleted(e) => {
                return self.reply(&e.request_id, e.output.clone(), false);
            }
            Event::EntityOperationFailed(e) => return self.reply(&e.request_id, None, true),
            Event::EventRaised(e) => {
                if self
                    .section
                    .as_ref()
                    .is_some_and(|s| s.legacy && s.id == e.name)
                {
                    return self.grant(&e.name);
                }
                if self.calls.get(&e.name).is_some_and(|c| c.legacy) {
                    let body: serde_json::Value =
                        serde_json::from_str(e.input.as_deref().context("missing legacy reply")?)?;
                    ensure!(body.is_object(), "invalid legacy entity response");
                    let output = body
                        .get("result")
                        .and_then(|v| v.as_str())
                        .map(str::to_owned);
                    let failed = body.get("exceptionType").is_some_and(|v| !v.is_null());
                    return self.reply(&e.name, output, failed);
                }
                return Ok(Delivery::PassThrough);
            }
            Event::EntityLockRequested(_)
            | Event::EntityOperationCalled(_)
            | Event::EntityUnlockSent(_)
            | Event::EventSent(_)
            | Event::TaskScheduled(_) => {}
            _ => return Ok(Delivery::PassThrough),
        }
        let at = self
            .pending
            .iter()
            .position(|a| a.id == record.event_id)
            .context("unexpected action marker")?;
        let action = self.pending[at]
            .orchestrator_action_type
            .as_ref()
            .context("missing action")?;
        match (action, event) {
            (Action::ScheduleTask(a), Event::TaskScheduled(e)) => {
                ensure!(
                    a.name == e.name
                        && a.version == e.version
                        && e.input.as_ref().is_none_or(|v| Some(v) == a.input.as_ref()),
                    "activity schedule changed"
                );
                self.scheduled.insert(record.event_id);
            }
            (Action::SendEntityMessage(send), _) => {
                let message = send
                    .entity_message_type
                    .as_ref()
                    .context("missing entity message")?;
                match (message, event) {
                    (Message::EntityLockRequested(a), Event::EntityLockRequested(e)) => ensure!(
                        a.critical_section_id == e.critical_section_id
                            && a.lock_set == e.lock_set
                            && a.position == e.position,
                        "lock request changed"
                    ),
                    (Message::EntityOperationCalled(a), Event::EntityOperationCalled(e)) => {
                        ensure!(
                            a.request_id == e.request_id
                                && a.target_instance_id == e.target_instance_id
                                && a.operation == e.operation
                                && e.input.as_ref().is_none_or(|v| Some(v) == a.input.as_ref()),
                            "entity call changed"
                        )
                    }
                    (Message::EntityUnlockSent(a), Event::EntityUnlockSent(e)) => ensure!(
                        a.critical_section_id == e.critical_section_id
                            && a.target_instance_id == e.target_instance_id,
                        "unlock changed"
                    ),
                    (Message::EntityLockRequested(lock), Event::EventSent(e)) => {
                        legacy(
                            e,
                            lock.lock_set.first().map(String::as_str),
                            Some(&lock.critical_section_id),
                        )?;
                        self.section
                            .as_mut()
                            .context("missing legacy acquisition")?
                            .legacy = true;
                    }
                    (Message::EntityOperationCalled(call), Event::EventSent(e)) => {
                        legacy(
                            e,
                            call.target_instance_id.as_deref(),
                            Some(&call.request_id),
                        )?;
                        self.calls
                            .get_mut(&call.request_id)
                            .context("missing legacy call")?
                            .legacy = true;
                    }
                    (Message::EntityUnlockSent(unlock), Event::EventSent(e)) => {
                        legacy(e, unlock.target_instance_id.as_deref(), None)?
                    }
                    _ => bail!("entity send type changed"),
                }
            }
            _ => bail!("scheduled action type changed"),
        }
        self.pending.remove(at);
        Ok(Delivery::Consumed)
    }

    /// Prepare all unconfirmed actions for [crate::dispatch_recovery::dispatch].
    ///
    /// # Errors
    /// Propagates [externalize] errors, including transient store failures and cancellation.
    pub fn prepare<S: PayloadStore + ?Sized>(
        self,
        status: Option<String>,
        codec: &PayloadCodec<'_, S>,
    ) -> Result<OrchestratorResponse> {
        let outstanding = self.releases();
        externalize(
            OrchestratorResponse {
                instance_id: self.owner,
                actions: self.pending,
                custom_status: status,
                ..Default::default()
            },
            outstanding,
            codec,
        )
    }
}

fn legacy(sent: &EventSentEvent, target: Option<&str>, expected: Option<&str>) -> Result<()> {
    ensure!(
        target == Some(sent.instance_id.as_str()),
        "legacy target changed"
    );
    if let Some(id) = expected {
        let body: serde_json::Value =
            serde_json::from_str(sent.input.as_deref().context("missing legacy marker")?)?;
        ensure!(
            body.get("id").and_then(|v| v.as_str()) == Some(id),
            "legacy request changed"
        );
    }
    Ok(())
}
