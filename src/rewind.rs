//! History rewriting adapted from durabletask-python's _build_rewind_result.

use crate::wire::{
    OrchestratorAction, OrchestratorRequest, OrchestratorResponse, RewindOrchestrationAction,
    history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
};
use anyhow::{Context as _, Result, bail, ensure};
use std::collections::HashSet;

/// Build a single rewind action from a complete inline history.
///
/// The caller supplies a fresh execution ID for this attempt. The response
/// leaves the completion token unset for the worker. The request stays intact.
/// As in the Python SDK, retry timers remain in history. Rewinding activities
/// with retry policies can therefore cause a replay mismatch.
///
/// # Errors
/// Rejects streamed history, a batch other than two new events ending in
/// an execution rewind, or an empty or reused execution ID.
pub fn build_rewind_result(
    request: &OrchestratorRequest,
    new_execution_id: &str,
) -> Result<OrchestratorResponse> {
    ensure!(
        !request.requires_history_streaming,
        "rewind requires inline history"
    );
    let [_, last] = request.new_events.as_slice() else {
        bail!("rewind requires exactly two new events")
    };
    let Some(Event::ExecutionRewound(rewind)) = &last.event_type else {
        bail!("expected execution rewind as the second new event")
    };
    ensure!(
        !new_execution_id.is_empty() && request.execution_id.as_deref() != Some(new_execution_id),
        "rewind requires a fresh execution ID"
    );
    let parent_id = rewind
        .parent_execution_id
        .as_deref()
        .filter(|id| !id.is_empty());

    // A failure can arrive several turns after its schedule. Child failures
    // never invalidate activity schedules or the backend's child creation records.
    let events = request.past_events.iter().chain(&request.new_events);
    let mut failed = HashSet::new();
    for event in events.clone() {
        if let Some(Event::TaskFailed(task)) = &event.event_type {
            failed.insert(task.task_scheduled_id);
        }
    }

    let mut new_history = Vec::with_capacity(request.past_events.len() + request.new_events.len());
    for event in events {
        if matches!(
            &event.event_type,
            Some(
                Event::TaskFailed(_)
                    | Event::SubOrchestrationInstanceFailed(_)
                    | Event::ExecutionCompleted(_)
            )
        ) {
            continue;
        }
        if matches!(&event.event_type, Some(Event::TaskScheduled(_)))
            && failed.contains(&event.event_id)
        {
            continue;
        }

        let mut retained = event.clone();
        if let Some(Event::ExecutionStarted(start)) = &mut retained.event_type {
            let instance = start.orchestration_instance.get_or_insert_default();
            ensure!(
                instance.execution_id.as_deref() != Some(new_execution_id),
                "rewind cannot reuse the previous execution ID"
            );
            instance.execution_id = Some(new_execution_id.to_owned());
            if let (Some(id), Some(parent)) = (parent_id, &mut start.parent_instance) {
                parent
                    .orchestration_instance
                    .get_or_insert_default()
                    .execution_id = Some(id.to_owned());
            }
        }
        new_history.push(retained);
    }

    let rewind = RewindOrchestrationAction { new_history };
    Ok(OrchestratorResponse {
        instance_id: request.instance_id.clone(),
        actions: vec![OrchestratorAction {
            id: -1,
            orchestrator_action_type: Some(Action::RewindOrchestration(rewind)),
        }],
        ..Default::default()
    })
}

/// A terminal rewind replaces history. A later wake-up carries the same
/// marker but has no past completion and must use ordinary replay.
pub(crate) fn terminal_rewind<W: crate::Workflow>(
    request: &OrchestratorRequest,
) -> Result<Option<OrchestratorResponse>> {
    use crate::wire::{CompleteOrchestrationAction, OrchestrationStatus, TaskFailureDetails};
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
    let [first, last] = request.new_events.as_slice() else {
        bail!("invalid rewind batch")
    };
    ensure!(
        matches!(first.event_type, Some(Event::OrchestratorStarted(_)))
            && matches!(last.event_type, Some(Event::ExecutionRewound(_))),
        "invalid rewind order"
    );
    ensure!(!request.instance_id.is_empty(), "missing rewind instance");
    let mut started = false;
    let mut completed = false;
    let mut failed = false;
    let mut scheduled = HashSet::new();
    let mut pending = HashSet::new();
    let mut children = HashSet::new();
    let mut unsafe_reason = None;
    for record in &request.past_events {
        let event = record.event_type.as_ref().context("missing rewind event")?;
        if matches!(
            event,
            Event::OrchestratorStarted(_) | Event::OrchestratorCompleted(_)
        ) {
            continue;
        }
        ensure!(!completed, "unexpected event after terminal completion");
        if let Event::ExecutionStarted(start) = event {
            ensure!(
                !started && start.name == W::NAME && start.version.as_deref() == Some(W::VERSION),
                "missing or incompatible rewind registration"
            );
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
            continue;
        }
        ensure!(started, "missing rewind start");
        if let Event::ExecutionCompleted(end) = event {
            ensure!(
                end.orchestration_status == i32::from(OrchestrationStatus::Failed),
                "rewind requires a failed execution"
            );
            completed = true;
            continue;
        }
        if failed {
            unsafe_reason.get_or_insert("durable work followed a failed operation");
        }
        match event {
            Event::TaskScheduled(_) => {
                ensure!(
                    record.event_id >= 0 && scheduled.insert(record.event_id),
                    "invalid rewind schedule"
                );
                pending.insert(record.event_id);
            }
            Event::TaskCompleted(done) => ensure!(
                pending.remove(&done.task_scheduled_id),
                "unmatched rewind result"
            ),
            Event::TaskFailed(error) => {
                ensure!(
                    pending.remove(&error.task_scheduled_id),
                    "unmatched rewind failure"
                );
                failed = true;
            }
            Event::SubOrchestrationInstanceCreated(_) => {
                ensure!(
                    record.event_id >= 0 && scheduled.insert(record.event_id),
                    "invalid rewind child schedule"
                );
                children.insert(record.event_id);
            }
            Event::SubOrchestrationInstanceCompleted(done) => ensure!(
                children.remove(&done.task_scheduled_id),
                "unmatched rewind child result"
            ),
            Event::SubOrchestrationInstanceFailed(error) => {
                ensure!(
                    children.remove(&error.task_scheduled_id),
                    "unmatched rewind child failure"
                );
                failed = true;
            }
            Event::EntityUnlockSent(_) if record.event_id < 0 => {
                unsafe_reason = Some("worker released entity locks")
            }
            _ => (),
        }
    }
    // Go task/rewind.go rejects histories where removing failures could
    // replay a later effect or resurrect locks already released by a worker.
    if let Some(reason) = unsafe_reason {
        return Ok(Some(OrchestratorResponse {
            instance_id: request.instance_id.clone(),
            actions: vec![OrchestratorAction {
                id: -1,
                orchestrator_action_type: Some(Action::CompleteOrchestration(
                    CompleteOrchestrationAction {
                        orchestration_status: OrchestrationStatus::Failed.into(),
                        failure_details: Some(TaskFailureDetails {
                            error_type: "UnsafeRewind".into(),
                            error_message: format!("cannot safely rewind this history: {reason}"),
                            is_non_retriable: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )),
            }],
            ..Default::default()
        }));
    }
    // Generate the replacement identity only at the worker delivery boundary.
    build_rewind_result(request, &uuid::Uuid::new_v4().simple().to_string()).map(Some)
}
