//! Deterministic orchestration-side entity locks for inline history replay.
//!
//! Create one [`EntityLocks`] per replay turn before moving the history.
//! Use the orchestration's shared action counter and history clock. Feed
//! events to [`EntityLocks::observe`] in order, even while waiting on unrelated
//! work. Suspension and terminal completion have different release rules.
//!
//! # Examples
//!
//! ```
//! # use durabletask::{EntityId, entity_locks::EntityLocks, wire::*};
//! # fn main() -> anyhow::Result<()> {
//! # let req = OrchestratorRequest {
//! #     instance_id: "transfer".into(),
//! #     entity_parameters: Some(OrchestratorEntityParameters {
//! #         entity_message_reorder_window: Some(Default::default()),
//! #     }),
//! #     ..Default::default()
//! # };
//! # let clock = prost_types::Timestamp::default();
//! let mut locks = EntityLocks::new(&req)?;
//! let mut next_id = 0;
//! let accounts = [EntityId::new("Account", "b")?, EntityId::new("Account", "a")?];
//! let section = locks.acquire(&accounts, clock, &mut next_id)?;
//! // With no recorded grant, suspend and send the request.
//! let actions = locks.into_actions(next_id, None)?;
//! assert_eq!(actions.len(), 1);
//! # let _ = section;
//! # Ok(())
//! # }
//! ```

use crate::{
    EntityId,
    wire::{
        CompleteOrchestrationAction, EntityLockRequestedEvent, EntityOperationCalledEvent,
        EntityUnlockSentEvent, EventSentEvent, OrchestratorAction, OrchestratorRequest,
        SendEntityMessageAction, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::DateTime;
use prost_types::Timestamp;
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
};
use uuid::Uuid;

// durabletask-go/task/orchestrator.go, NewGuid. The clock is truncated to ticks.
const NAMESPACE: Uuid = Uuid::from_u128(0x9e952958_5e33_4daf_827f_2fa12937b875);

/// Identity of one acquisition. Retain it for cancellation and release.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SectionId(Uuid);

impl fmt::Display for SectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// The active section remains reserved in every phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LockPhase {
    /// Acquisition may have reached only a prefix of the lock set.
    Waiting,
    /// A canceled, committed request needs its full grant before release.
    Draining,
    /// All locks are held. Individual members may have outstanding calls.
    Held,
}

/// Tell replay whether the observed event should resume workflow code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LockEvent {
    /// Continue ordinary replay, including normal entity result delivery.
    PassThrough,
    /// A marker or a grant requiring no application callback.
    Consumed,
    /// Resume the acquisition with this section's release token.
    Granted(SectionId),
}

#[derive(Debug)]
struct Section {
    id: SectionId,
    action_id: i32,
    phase: LockPhase,
    legacy: bool,
    // Availability never determines release obligations. Keep busy keys here too.
    members: BTreeMap<String, Option<String>>,
}

/// Per-turn lock state and unconfirmed entity sends in action order.
#[derive(Debug)]
#[non_exhaustive]
pub struct EntityLocks {
    instance: String,
    execution: Option<String>,
    enabled: bool,
    guid_counter: u64,
    section: Option<Section>,
    recorded: HashMap<i32, String>,
    pending: BTreeMap<i32, Message>,
}

impl EntityLocks {
    /// Index request markers in both partitions before processing any cancellation.
    ///
    /// Missing entity parameters disable entity operations without blocking
    /// unrelated workflows. DTS requires an explicit zero reorder window.
    ///
    /// # Errors
    /// Rejects incomplete streamed history or unsupported entity parameters.
    pub fn new(request: &OrchestratorRequest) -> Result<Self> {
        ensure!(
            !request.requires_history_streaming,
            "entity locks require complete history"
        );
        if let Some(parameters) = &request.entity_parameters {
            let window = parameters
                .entity_message_reorder_window
                .as_ref()
                .context("missing entity message reorder window")?;
            ensure!(
                window.seconds == 0 && window.nanos == 0,
                "unsupported entity message reorder window"
            );
        }
        let mut recorded = HashMap::new();
        for record in request.past_events.iter().chain(&request.new_events) {
            match &record.event_type {
                Some(Event::EntityLockRequested(e)) => {
                    recorded.insert(record.event_id, e.critical_section_id.clone());
                }
                Some(Event::EventSent(e)) if e.instance_id.starts_with('@') => {
                    // An ordinary external event can also target an entity-shaped ID.
                    // Validate its body only if replay matches it to a pending lock.
                    if let Some(id) = legacy_id(e) {
                        recorded.insert(record.event_id, id);
                    }
                }
                _ => {}
            }
        }
        Ok(Self {
            instance: request.instance_id.clone(),
            execution: request.execution_id.clone(),
            enabled: request.entity_parameters.is_some(),
            guid_counter: 0,
            section: None,
            recorded,
            pending: BTreeMap::new(),
        })
    }

    /// Match a historical acquisition by both action ID and critical section ID.
    #[must_use]
    pub fn has_request(&self, action_id: i32, section: &str) -> bool {
        self.recorded
            .get(&action_id)
            .is_some_and(|id| id == section)
    }

    /// Return the current phase, or None outside a critical section.
    #[must_use]
    pub fn phase(&self) -> Option<LockPhase> {
        self.section.as_ref().map(|s| s.phase)
    }

    /// Allocate from the same Go-compatible UUID stream as locks and calls.
    ///
    /// # Errors
    /// Rejects an invalid history timestamp or exhausted GUID counter.
    pub fn new_guid(&mut self, clock: Timestamp) -> Result<String> {
        Ok(self.allocate_guid(clock)?.to_string())
    }

    fn allocate_guid(&mut self, clock: Timestamp) -> Result<Uuid> {
        ensure!(
            (-62_135_596_800..=253_402_300_799).contains(&clock.seconds)
                && (0..1_000_000_000).contains(&clock.nanos),
            "invalid entity replay clock"
        );
        let utc =
            DateTime::from_timestamp(clock.seconds, 0).context("invalid entity replay clock")?;
        let seed = format!(
            "{}_{}.{:07}Z_{}",
            self.instance,
            utc.format("%Y-%m-%dT%H:%M:%S"),
            clock.nanos / 100,
            self.guid_counter
        );
        self.guid_counter = self
            .guid_counter
            .checked_add(1)
            .context("entity GUID counter overflow")?;
        Ok(Uuid::new_v5(&NAMESPACE, seed.as_bytes()))
    }

    /// Queue a canonical lock set. Wait for [`LockEvent::Granted`] before use.
    ///
    /// # Errors
    /// Rejects disabled, nested or empty acquisitions, invalid timestamps,
    /// exhausted counters and reuse of an outstanding action ID.
    pub fn acquire(
        &mut self,
        ids: &[EntityId],
        clock: Timestamp,
        next: &mut i32,
    ) -> Result<SectionId> {
        ensure!(self.enabled, "entities unsupported");
        ensure!(self.section.is_none(), "nested entity critical section");
        ensure!(!ids.is_empty(), "empty entity lock set");
        let after = self.after(*next, 1)?;
        let id = SectionId(self.allocate_guid(clock)?);
        // Compare the entire compact wire ID, including both separators.
        let members: BTreeMap<_, _> = ids.iter().map(|key| (key.to_string(), None)).collect();
        let request = EntityLockRequestedEvent {
            critical_section_id: id.to_string(),
            lock_set: members.keys().cloned().collect(),
            position: 0,
            parent_instance_id: Some(self.instance.clone()),
            ..Default::default()
        };
        self.pending
            .insert(*next, Message::EntityLockRequested(request));
        self.section = Some(Section {
            id,
            action_id: *next,
            phase: LockPhase::Waiting,
            legacy: false,
            members,
        });
        *next = after;
        Ok(id)
    }

    // Replay owns the UUID stream, including calls made outside lock scopes.
    pub(crate) fn acquire_in_turn(
        &mut self,
        targets: &[EntityId],
        clock: Timestamp,
        next: &mut i32,
        guids: &mut u64,
    ) -> Result<SectionId> {
        let previous = std::mem::replace(&mut self.guid_counter, *guids);
        let result = self.acquire(targets, clock, next);
        if result.is_ok() {
            *guids = self.guid_counter;
        } else {
            self.guid_counter = previous;
        }
        result
    }

    pub(crate) fn observed_acquisition(&self) -> bool {
        self.guid_counter != 0
    }

    pub(crate) fn observe_in_turn(
        &mut self,
        id: i32,
        event: &Event,
        next: &mut i32,
    ) -> Result<LockEvent> {
        if let Event::EntityLockGranted(grant) = event
            && let Some(section) = &self.section
            && section.id.to_string() == grant.critical_section_id
        {
            ensure!(
                !self.pending.contains_key(&section.action_id),
                "grant precedes lock request marker"
            );
        }
        self.observe(id, event, next)
    }

    /// Apply cancellation at the scheduler boundary and report whether it won.
    ///
    /// Suppress uncommitted sends without recycling IDs. A committed request
    /// drains on its eventual grant. A completed acquisition wins the race.
    #[must_use]
    pub fn cancel(&mut self, token: SectionId) -> bool {
        let Some(section) = &self.section else {
            return false;
        };
        if section.id != token || section.phase != LockPhase::Waiting {
            return false;
        }
        let action = section.action_id;
        if self.pending.contains_key(&action) && !self.has_request(action, &token.to_string()) {
            self.pending.remove(&action);
            self.section = None;
        } else if let Some(section) = &mut self.section {
            section.phase = LockPhase::Draining;
        }
        true
    }

    /// Check a child orchestration before allocating its action ID.
    ///
    /// # Errors
    /// Rejects children throughout acquisition, ownership and cancellation drain.
    pub fn check_sub_orchestration(&self) -> Result<()> {
        ensure!(
            self.section.is_none(),
            "sub-orchestrations cannot start in an entity critical section"
        );
        Ok(())
    }

    /// Check a one-way signal using the Go SDK's held-set rule.
    ///
    /// # Errors
    /// Rejects disabled entities or a signal to any held member, even if busy.
    pub fn check_signal(&self, target: &EntityId) -> Result<()> {
        ensure!(self.enabled, "entities unsupported");
        if let Some(section) = &self.section
            && section.phase == LockPhase::Held
        {
            ensure!(
                !section.members.contains_key(&target.to_string()),
                "cannot signal a locked entity"
            );
        }
        Ok(())
    }

    pub(crate) fn check_sequential_call(&self, target: &EntityId) -> Result<()> {
        if let Some(section) = &self.section {
            ensure!(
                section.phase == LockPhase::Held,
                "entity lock acquisition is still pending"
            );
            ensure!(
                section.members.contains_key(&target.to_string()),
                "entity outside current lock set"
            );
        }
        Ok(())
    }

    /// Queue a call with serialized input and return its response correlation ID.
    ///
    /// Register the caller's waiter under this ID. [`Self::observe`] frees a
    /// member on either outcome and forwards the result to the normal waiter.
    ///
    /// # Errors
    /// Rejects unavailable entities, empty operations, incomplete acquisition,
    /// unlocked or busy targets in a section, and clock or counter errors.
    pub fn call(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<String>,
        clock: Timestamp,
        next: &mut i32,
    ) -> Result<String> {
        ensure!(self.enabled, "entities unsupported");
        ensure!(!operation.is_empty(), "empty entity operation");
        let key = target.to_string();
        if let Some(section) = &self.section {
            ensure!(
                section.phase == LockPhase::Held,
                "entity lock acquisition is still pending"
            );
            let slot = section
                .members
                .get(&key)
                .context("entity outside current lock set")?;
            ensure!(slot.is_none(), "entity already has an outstanding call");
        }
        let after = self.after(*next, 1)?;
        let request_id = self.new_guid(clock)?;
        if let Some(section) = &mut self.section
            && let Some(slot) = section.members.get_mut(&key)
        {
            *slot = Some(request_id.clone());
        }
        self.pending.insert(
            *next,
            Message::EntityOperationCalled(EntityOperationCalledEvent {
                request_id: request_id.clone(),
                operation: operation.into(),
                input,
                target_instance_id: Some(key),
                parent_instance_id: Some(self.instance.clone()),
                parent_execution_id: self.execution.clone(),
                ..Default::default()
            }),
        );
        *next = after;
        Ok(request_id)
    }

    /// Restore call availability by request ID, including locally canceled waits.
    ///
    /// Old responses cannot release a newer call to the same member.
    pub fn finish_call(&mut self, request_id: &str) {
        if let Some(section) = &mut self.section
            && let Some(slot) = section
                .members
                .values_mut()
                .find(|slot| slot.as_deref() == Some(request_id))
        {
            *slot = None;
        }
    }

    /// Release the granted section once. Ignore stale or ungranted tokens.
    ///
    /// # Errors
    /// Fails before any unlock if the complete range of IDs is unavailable.
    pub fn release(&mut self, token: SectionId, next: &mut i32) -> Result<bool> {
        if self
            .section
            .as_ref()
            .is_some_and(|s| s.id == token && s.phase == LockPhase::Held)
        {
            self.release_all(next)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn after(&self, first: i32, count: usize) -> Result<i32> {
        ensure!(
            first >= 0
                && self
                    .pending
                    .last_key_value()
                    .is_none_or(|(&id, _)| id < first),
            "entity action ID out of order"
        );
        first
            .checked_add(i32::try_from(count)?)
            .context("entity action ID overflow")
    }

    fn release_all(&mut self, next: &mut i32) -> Result<()> {
        let Some(section) = &self.section else {
            return Ok(());
        };
        let after = self.after(*next, section.members.len())?;
        let section = self.section.take().context("missing entity section")?;
        for (action_id, target) in (*next..after).zip(section.members.into_keys()) {
            let unlock = EntityUnlockSentEvent {
                critical_section_id: section.id.to_string(),
                parent_instance_id: Some(self.instance.clone()),
                target_instance_id: Some(target),
            };
            self.pending
                .insert(action_id, Message::EntityUnlockSent(unlock));
        }
        *next = after;
        Ok(())
    }

    /// Reconcile one history event before routing it to ordinary workflow code.
    ///
    /// Process past and new records identically. A legacy EventRaised grants a
    /// lock only after its matching EventSent marker. An entity call outcome
    /// always passes through so the caller can deliver its result or failure.
    ///
    /// # Errors
    /// Rejects mismatched send markers and an exhausted late-release sequence.
    /// Propagate these errors as replay failures, even if the workflow catches one.
    pub fn observe(&mut self, event_id: i32, event: &Event, next: &mut i32) -> Result<LockEvent> {
        match event {
            Event::EntityLockGranted(e) => return self.grant(&e.critical_section_id, next),
            Event::EventRaised(e)
                if self
                    .section
                    .as_ref()
                    .is_some_and(|s| s.legacy && s.id.to_string() == e.name) =>
            {
                return self.grant(&e.name, next);
            }
            Event::EntityOperationCompleted(e) => {
                self.finish_call(&e.request_id);
                return Ok(LockEvent::PassThrough);
            }
            Event::EntityOperationFailed(e) => {
                self.finish_call(&e.request_id);
                return Ok(LockEvent::PassThrough);
            }
            Event::EntityLockRequested(e) => {
                let Some(Message::EntityLockRequested(expected)) = self.pending.get(&event_id)
                else {
                    bail!("unexpected entity lock request at action {event_id}")
                };
                ensure!(
                    expected.critical_section_id == e.critical_section_id
                        && expected.lock_set == e.lock_set
                        && expected.position == e.position,
                    "entity lock request changed at action {event_id}"
                );
            }
            Event::EntityUnlockSent(e) => {
                let Some(Message::EntityUnlockSent(expected)) = self.pending.get(&event_id) else {
                    bail!("unexpected entity unlock at action {event_id}")
                };
                ensure!(
                    expected.critical_section_id == e.critical_section_id
                        && expected.target_instance_id == e.target_instance_id,
                    "entity unlock changed at action {event_id}"
                );
            }
            Event::EntityOperationCalled(e) => {
                let Some(Message::EntityOperationCalled(expected)) = self.pending.get(&event_id)
                else {
                    bail!("unexpected entity call at action {event_id}")
                };
                // The SDKs can write another JSON text for the same input.
                ensure!(
                    expected.request_id == e.request_id
                        && expected.target_instance_id == e.target_instance_id
                        && expected.operation == e.operation,
                    "entity call changed at action {event_id}"
                );
            }
            Event::EventSent(e) if self.pending.contains_key(&event_id) => {
                self.legacy_marker(event_id, e)?;
            }
            _ => return Ok(LockEvent::PassThrough),
        }
        self.pending.remove(&event_id);
        Ok(LockEvent::Consumed)
    }

    fn legacy_marker(&mut self, event_id: i32, sent: &EventSentEvent) -> Result<()> {
        let message = self.pending.get(&event_id).context("missing entity send")?;
        let (target, expected_id) = match message {
            Message::EntityLockRequested(lock) => {
                (lock.lock_set.first(), Some(&lock.critical_section_id))
            }
            Message::EntityOperationCalled(call) => {
                (call.target_instance_id.as_ref(), Some(&call.request_id))
            }
            Message::EntityUnlockSent(unlock) => (unlock.target_instance_id.as_ref(), None),
            Message::EntityOperationSignaled(_) => bail!("unexpected entity signal marker"),
        };
        ensure!(
            target == Some(&sent.instance_id),
            "legacy entity target changed at action {event_id}"
        );
        if let Some(id) = expected_id {
            ensure!(
                legacy_id(sent).as_ref() == Some(id),
                "legacy entity request ID changed at action {event_id}"
            );
        }
        if let Message::EntityLockRequested(_) = message
            && let Some(section) = &mut self.section
            && section.action_id == event_id
        {
            section.legacy = true;
        }
        Ok(())
    }

    fn grant(&mut self, id: &str, next: &mut i32) -> Result<LockEvent> {
        let Some(section) = &mut self.section else {
            return Ok(LockEvent::Consumed);
        };
        if section.id.to_string() != id {
            return Ok(LockEvent::Consumed);
        }
        match section.phase {
            LockPhase::Waiting => {
                section.phase = LockPhase::Held;
                Ok(LockEvent::Granted(section.id))
            }
            LockPhase::Draining => {
                self.release_all(next)?;
                Ok(LockEvent::Consumed)
            }
            LockPhase::Held => Ok(LockEvent::Consumed),
        }
    }

    /// Collect unconfirmed sends in order, releasing before a terminal decision.
    ///
    /// Pass None on suspension. For any terminal outcome, including failure,
    /// pass the prepared completion. As in Go, a terminating owner releases
    /// the entire set even when acquisition has reached only a prefix.
    /// Merge other workflow actions by ID before sending the response.
    ///
    /// # Errors
    /// Rejects a reused action ID or insufficient IDs for the unlocks.
    pub fn into_actions(
        mut self,
        mut next: i32,
        completion: Option<CompleteOrchestrationAction>,
    ) -> Result<Vec<OrchestratorAction>> {
        if completion.is_some() {
            self.release_all(&mut next)?;
            self.after(next, 0)?;
        }
        let mut actions =
            Vec::with_capacity(self.pending.len() + usize::from(completion.is_some()));
        for (id, message) in self.pending {
            actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(Action::SendEntityMessage(
                    SendEntityMessageAction {
                        entity_message_type: Some(message),
                    },
                )),
            });
        }
        if let Some(end) = completion {
            actions.push(OrchestratorAction {
                id: next,
                orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
            });
        }
        Ok(actions)
    }
}

fn legacy_id(event: &EventSentEvent) -> Option<String> {
    let body: serde_json::Value = serde_json::from_str(event.input.as_deref()?).ok()?;
    Some(body.get("id")?.as_str()?.to_owned())
}
