//! Protocol-level rewind checks adapted from Microsoft durabletask-go/task/rewind.go (Apache-2.0).
use crate::{
    ClientError, build_rewind_result,
    wire::{
        OrchestrationStatus, OrchestratorRequest, OrchestratorResponse,
        history_event::EventType as Event,
    },
};
use anyhow::{Result, ensure};

/// Check a complete inline request for terminal rewind before workflow dispatch.
///
/// Returns `None` for ordinary replay, including a rewind wake-up whose old
/// history has no completion. A replacement has a fresh execution ID and no
/// completion token. The caller must supply the token at the delivery boundary.
///
/// This operates on decoded events. Prost does not retain unknown wire fields.
/// Use only with a complete history for the selected instance and execution.
///
/// # Errors
///
/// Rejects streamed or malformed rewind input. If replay could duplicate durable
/// work or resurrect released locks, returns [ClientError::FeatureNotSupported]
/// with the reason and offending event ID. No replacement is produced on error.
pub fn try_rewind(request: &OrchestratorRequest) -> Result<Option<OrchestratorResponse>> {
    ensure!(
        !request.requires_history_streaming,
        "rewind requires inline history"
    );
    if !request
        .new_events
        .iter()
        .any(|e| matches!(e.event_type, Some(Event::ExecutionRewound(_))))
        || !request
            .past_events
            .iter()
            .any(|e| matches!(e.event_type, Some(Event::ExecutionCompleted(_))))
    {
        return Ok(None);
    }
    ensure!(
        matches!(request.new_events.as_slice(), [first, last]
        if matches!(first.event_type, Some(Event::OrchestratorStarted(_)))
            && matches!(last.event_type, Some(Event::ExecutionRewound(_)))),
        "rewind requires exactly two new events: orchestrator started and execution rewound"
    );
    ensure!(!request.instance_id.is_empty(), "missing rewind instance");
    let unsupported = |reason: &str, id: i32| {
        anyhow::Error::new(ClientError::FeatureNotSupported).context(format!(
            "cannot safely rewind this history: {reason} (event {id})"
        ))
    };
    // Worker fallback unlocks have no matching operation in workflow code.
    if let Some(unlock) = request
        .past_events
        .iter()
        .find(|e| e.event_id < 0 && matches!(e.event_type, Some(Event::EntityUnlockSent(_))))
    {
        return Err(unsupported(
            "the worker released entity locks",
            unlock.event_id,
        ));
    }
    let mut started = false;
    let mut completed = false;
    let mut failed = false;
    for event in &request.past_events {
        match &event.event_type {
            Some(Event::OrchestratorStarted(_) | Event::OrchestratorCompleted(_)) => continue,
            _ if completed => anyhow::bail!("unexpected event after terminal completion"),
            Some(Event::ExecutionCompleted(end)) => {
                ensure!(
                    started && end.orchestration_status == i32::from(OrchestrationStatus::Failed),
                    "rewind requires a failed execution"
                );
                completed = true;
            }
            _ if failed => {
                return Err(unsupported(
                    "an operation failure is followed by other durable events",
                    event.event_id,
                ));
            }
            Some(Event::ExecutionStarted(start)) => {
                ensure!(!started, "duplicate execution start");
                if let Some(instance) = &start.orchestration_instance {
                    ensure!(
                        instance.instance_id == request.instance_id,
                        "wrong rewind instance"
                    );
                    if let (Some(actual), Some(expected)) =
                        (&instance.execution_id, &request.execution_id)
                    {
                        ensure!(actual == expected, "wrong rewind execution");
                    }
                }
                started = true;
            }
            _ if !started => anyhow::bail!("missing execution start"),
            Some(Event::TaskFailed(_) | Event::SubOrchestrationInstanceFailed(_)) => failed = true,
            None => anyhow::bail!("missing rewind event"),
            _ => {}
        }
    }
    build_rewind_result(request, &uuid::Uuid::new_v4().simple().to_string()).map(Some)
}
