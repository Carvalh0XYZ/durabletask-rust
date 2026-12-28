//! Build a ContinueAsNew decision from a sequential replay turn.
//!
//! # Examples
//!
//! ```
//! use durabletask::{Context, rollover::ContinueAsNew};
//! use serde_json::json;
//!
//! # fn next_generation(ctx: &mut Context<'_>) -> anyhow::Result<()> {
//! ctx.continue_as_new(ContinueAsNew {
//!     input: Some(json!({"generation": 2})),
//!     new_version: Some("v2".into()),
//!     keep_events: true,
//! })?;
//! # Ok(())
//! # }
//! ```

use crate::{
    Workflow, context_fields, user_tags,
    wire::{
        CompleteOrchestrationAction, CreateInstanceRequest, HistoryEvent, OrchestrationStatus,
        OrchestratorAction, OrchestratorRequest, OrchestratorResponse,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;

/// Select the pinned SDK's action numbering and rollover behavior.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum RolloverProtocol {
    /// Zero-based IDs. A successful workflow return finalizes the latest request.
    #[default]
    Go,
    /// One-based IDs. The first request fixes the terminal decision immediately.
    Python,
}

// Python buffers casefolded event names and emits that spelling on rollover.
// Full uppercase expansion followed by per-scalar lowercase handles ligatures
// and final sigma. Unicode default folding keeps Cherokee uppercase and dotless
// i distinct. Capital sharp S expands only after lowering.
pub(crate) fn python_casefold(name: &str) -> String {
    let mut folded = String::with_capacity(name.len());
    for ch in name.chars() {
        match ch {
            '\u{131}' => folded.push(ch),
            '\u{1e9e}' => folded.push_str("ss"),
            '\u{13a0}'..='\u{13ff}' | '\u{ab70}'..='\u{abbf}' => folded.extend(ch.to_uppercase()),
            _ => folded.extend(ch.to_uppercase().flat_map(char::to_lowercase)),
        }
    }
    folded
}

impl RolloverProtocol {
    pub(crate) fn event_matches(self, left: &str, right: &str) -> bool {
        if self == Self::Go || (left.is_ascii() && right.is_ascii()) {
            return left.eq_ignore_ascii_case(right);
        }
        python_casefold(left) == python_casefold(right)
    }

    /// Replay one inline sequential turn with this rollover protocol.
    ///
    /// [crate::replay_turn] retains its original zero-based numbering.
    ///
    /// # Errors
    /// Rejects unsupported or inconsistent histories and invalid propagated tags.
    pub fn replay_turn(
        self,
        workflow: &impl Workflow,
        request: OrchestratorRequest,
    ) -> Result<OrchestratorResponse> {
        crate::replay::replay_with_protocol(workflow, request, String::new(), self)
    }

    fn carry(self, mut event: HistoryEvent) -> Option<HistoryEvent> {
        let Some(Event::EventRaised(raised)) = &mut event.event_type else {
            return None;
        };
        if self == Self::Python {
            // The Python executor builds a new envelope from the buffered name and raw input.
            raised.name = python_casefold(&raised.name);
            if raised.input.as_deref() == Some("") {
                raised.input = None;
            }
            event.event_id = -1;
            event.timestamp = Some(Default::default());
        }
        Some(event)
    }
}

/// Input and options for the next execution of the same instance.
#[derive(Clone, Debug, Default, PartialEq)]
#[must_use]
pub struct ContinueAsNew {
    /// Omit the input wrapper with `None`. Go can also send an explicit JSON null.
    pub input: Option<Value>,
    /// Preserve undelivered external events in their original arrival order.
    pub keep_events: bool,
    /// Omit to retain the version. An explicit empty string requests an unversioned execution.
    pub new_version: Option<String>,
}

impl ContinueAsNew {
    /// Build a single completion action using the next available sequence number.
    ///
    /// Supply the execution-start tags and only undelivered events, in arrival order.
    /// Non-external records are ignored. Payloads cross the boundary without JSON decoding.
    ///
    /// # Errors
    /// Returns an error if the SDK cannot encode the propagated Go tags or context fields.
    pub fn into_action(
        self,
        id: i32,
        protocol: RolloverProtocol,
        start_tags: &HashMap<String, String>,
        unprocessed: impl IntoIterator<Item = HistoryEvent>,
    ) -> Result<OrchestratorAction> {
        let mut completion = CompleteOrchestrationAction {
            orchestration_status: OrchestrationStatus::ContinuedAsNew.into(),
            result: self
                .input
                .filter(|v| protocol == RolloverProtocol::Go || !v.is_null())
                .map(|v| v.to_string()),
            new_version: self.new_version,
            ..Default::default()
        };
        if protocol == RolloverProtocol::Go {
            // Go treats a nonempty, whitespace-only override as absent.
            completion.new_version = completion
                .new_version
                .filter(|s| s.is_empty() || !s.trim().is_empty());
            let mut metadata = CreateInstanceRequest::default();
            metadata.add_context_fields(&context_fields(start_tags))?;
            metadata.add_tags(&user_tags(start_tags))?;
            completion.tags = metadata.tags;
        }
        if self.keep_events {
            completion.carryover_events = unprocessed
                .into_iter()
                .filter_map(|record| protocol.carry(record))
                .collect();
        }
        Ok(OrchestratorAction {
            id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(completion)),
        })
    }
}
