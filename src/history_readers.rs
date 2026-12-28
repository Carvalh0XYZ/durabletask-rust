//! Typed payloads and sequential identity resolution for wire history events.

use crate::wire::{HistoryEvent, OrchestrationInstance, history_event::EventType as Event};
use prost::Message;
use serde::Deserialize;
use std::collections::HashMap;

/// The payload to read from a history event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum HistoryPayload {
    /// Input to a task, orchestration, entity operation or external event.
    Input,
    /// Result of a completed task, orchestration or entity operation.
    Result,
    /// Data on a generic event.
    Data,
}

impl HistoryPayload {
    /// Decode JSON, returning `None` for an absent event or payload.
    ///
    /// # Errors
    /// Returns a JSON error for malformed or incompatible nonempty payloads.
    ///
    /// # Examples
    ///
    /// ```
    /// use durabletask::history_readers::HistoryPayload;
    /// use durabletask::wire::{GenericEvent, HistoryEvent, history_event::EventType};
    /// let event = HistoryEvent {
    ///     event_type: Some(EventType::GenericEvent(GenericEvent { data: Some("42".into()) })),
    ///     ..Default::default()
    /// };
    /// assert_eq!(HistoryPayload::Data.read::<u32>(Some(&event))?, Some(42));
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn read<'a, T: Deserialize<'a>>(
        self,
        event: Option<&'a HistoryEvent>,
    ) -> serde_json::Result<Option<T>> {
        self.read_with(event, serde_json::from_str)
    }

    /// Decode the original payload with an application converter.
    ///
    /// Missing events, other payload kinds and empty strings skip conversion.
    /// A converter may return a value borrowed from the event.
    ///
    /// # Errors
    /// Propagates the converter's error unchanged.
    pub fn read_with<'a, T, E>(
        self,
        event: Option<&'a HistoryEvent>,
        convert: impl FnOnce(&'a str) -> Result<T, E>,
    ) -> Result<Option<T>, E> {
        event
            .and_then(|event| self.payload(event))
            .filter(|text| !text.is_empty())
            .map(convert)
            .transpose()
    }

    fn payload(self, event: &HistoryEvent) -> Option<&str> {
        let (kind, text) = match event.event_type.as_ref()? {
            Event::ExecutionStarted(e) => (Self::Input, &e.input),
            Event::ExecutionTerminated(e) => (Self::Input, &e.input),
            Event::TaskScheduled(e) => (Self::Input, &e.input),
            Event::SubOrchestrationInstanceCreated(e) => (Self::Input, &e.input),
            Event::EventSent(e) => (Self::Input, &e.input),
            Event::EventRaised(e) => (Self::Input, &e.input),
            Event::ContinueAsNew(e) => (Self::Input, &e.input),
            Event::ExecutionSuspended(e) => (Self::Input, &e.input),
            Event::ExecutionResumed(e) => (Self::Input, &e.input),
            Event::ExecutionRewound(e) => (Self::Input, &e.input),
            Event::EntityOperationSignaled(e) => (Self::Input, &e.input),
            Event::EntityOperationCalled(e) => (Self::Input, &e.input),
            Event::ExecutionCompleted(e) => (Self::Result, &e.result),
            Event::TaskCompleted(e) => (Self::Result, &e.result),
            Event::SubOrchestrationInstanceCompleted(e) => (Self::Result, &e.result),
            Event::EntityOperationCompleted(e) => (Self::Result, &e.output),
            Event::GenericEvent(e) => (Self::Data, &e.data),
            Event::TaskFailed(_)
            | Event::SubOrchestrationInstanceFailed(_)
            | Event::TimerCreated(_)
            | Event::TimerFired(_)
            | Event::OrchestratorStarted(_)
            | Event::OrchestratorCompleted(_)
            | Event::HistoryState(_)
            | Event::EntityOperationFailed(_)
            | Event::EntityLockRequested(_)
            | Event::EntityLockGranted(_)
            | Event::EntityUnlockSent(_) => return None,
        };
        if kind == self { text.as_deref() } else { None }
    }
}

/// Resolve legacy entity call parents for one ordered history stream.
///
/// Use a fresh reader for each stream. An execution start replaces the prior
/// identity even when the new start has no orchestration instance.
#[derive(Debug, Default)]
pub struct HistoryReader {
    current: Option<OrchestrationInstance>,
}

impl HistoryReader {
    /// Decode one protobuf envelope and resolve omitted entity call parents.
    ///
    /// # Errors
    /// Returns [`prost::DecodeError`] for malformed protobuf bytes. On error the
    /// current orchestration identity stays unchanged.
    pub fn decode(&mut self, bytes: &[u8]) -> Result<HistoryEvent, prost::DecodeError> {
        let mut event = HistoryEvent::decode(bytes)?;
        self.resolve_parents(&mut event);
        Ok(event)
    }

    /// Apply the same parent resolution to an already decoded wire event.
    pub fn resolve_parents(&mut self, event: &mut HistoryEvent) {
        match event.event_type.as_mut() {
            Some(Event::ExecutionStarted(start)) => {
                self.current.clone_from(&start.orchestration_instance);
            }
            Some(Event::EntityOperationCalled(call)) => {
                let Some(current) = &self.current else {
                    return;
                };
                if call.parent_instance_id.as_deref().is_none_or(str::is_empty)
                    && !current.instance_id.is_empty()
                {
                    call.parent_instance_id = Some(current.instance_id.clone());
                }
                if call
                    .parent_execution_id
                    .as_deref()
                    .is_none_or(str::is_empty)
                    && let Some(id) = &current.execution_id
                    && !id.is_empty()
                {
                    call.parent_execution_id = Some(id.clone());
                }
            }
            _ => {}
        }
    }
}

impl HistoryEvent {
    /// Decode user tags without exposing reserved context fields.
    #[must_use]
    pub fn user_tags(&self) -> HashMap<String, String> {
        let tags = match &self.event_type {
            Some(Event::HistoryState(snapshot)) => snapshot
                .orchestration_state
                .as_ref()
                .map(|state| &state.tags),
            _ => self.task_tags(),
        };
        tags.map(crate::user_tags).unwrap_or_default()
    }

    /// Decode task context fields using the SDK's legacy and namespaced rules.
    #[must_use]
    pub fn context_fields(&self) -> HashMap<String, String> {
        self.task_tags()
            .map(crate::context_fields)
            .unwrap_or_default()
    }

    fn task_tags(&self) -> Option<&HashMap<String, String>> {
        match self.event_type.as_ref()? {
            Event::ExecutionStarted(e) => Some(&e.tags),
            Event::TaskScheduled(e) => Some(&e.tags),
            Event::SubOrchestrationInstanceCreated(e) => Some(&e.tags),
            Event::ExecutionRewound(e) => Some(&e.tags),
            _ => None,
        }
    }
}
