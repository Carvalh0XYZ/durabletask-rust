//! Python executor diagnostics and nonblocking sends on the sequential replay engine.
use super::{
    Context, RetryMetric, RolloverProtocol, replay_configured, task_registry::ReplayTarget,
};
use crate::{
    EntityId, Workflow,
    python_codec::{DEFAULT_DATA_CONVERTER, DataConverter},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, *,
    },
};
use anyhow::{Context as _, Result, ensure};
use serde_json::Value;

pub(super) type Converter<'a> = &'a (dyn DataConverter<Value> + Sync);

/// Python replay with a configurable JSON converter and committed-history diagnostics.
pub struct PythonExecutor<'a> {
    converter: Converter<'a>,
    name: Option<String>,
}

impl Default for PythonExecutor<'_> {
    fn default() -> Self {
        Self::new(&DEFAULT_DATA_CONVERTER)
    }
}

impl<'a> PythonExecutor<'a> {
    /// Select the converter for workflow inputs, results and one-way sends.
    #[must_use]
    pub fn new(converter: &'a (dyn DataConverter<Value> + Sync)) -> Self {
        Self {
            converter,
            name: None,
        }
    }

    /// Name from the last turn's committed execution start, if known.
    #[must_use]
    pub fn orchestration_name(&self) -> &str {
        self.name.as_deref().unwrap_or("<unknown>")
    }

    /// Replay against a single workflow registration. Report registration and
    /// determinism failures as failed orchestration actions.
    ///
    /// # Errors
    /// Rejects unsupported or malformed history and invalid result encodings.
    pub fn execute(
        &mut self,
        workflow: &impl Workflow,
        request: OrchestratorRequest,
    ) -> Result<OrchestratorResponse> {
        self.replay(workflow, request)
    }

    fn replay(
        &mut self,
        workflow: &impl ReplayTarget,
        request: OrchestratorRequest,
    ) -> Result<OrchestratorResponse> {
        self.name = request.past_events.iter().find_map(|event| {
            if let Some(Event::ExecutionStarted(start)) = &event.event_type {
                Some(start.name.clone())
            } else {
                None
            }
        });
        replay_configured(
            workflow,
            request,
            String::new(),
            RolloverProtocol::Python,
            Some(self.converter),
        )
    }

    // Replay a system workflow under the version its client gave the instance.
    pub(crate) fn execute_by_name(
        &mut self,
        workflow: &impl Workflow,
        request: OrchestratorRequest,
    ) -> Result<OrchestratorResponse> {
        let version = request
            .past_events
            .iter()
            .chain(&request.new_events)
            .find_map(|event| match &event.event_type {
                Some(Event::ExecutionStarted(start)) => start.version.clone(),
                _ => None,
            })
            .unwrap_or_default();
        self.replay(&ByName { workflow, version }, request)
    }
}

// Python selects a registration by name and exposes the instance's own version.
struct ByName<'a, W> {
    workflow: &'a W,
    version: String,
}

impl<W: Workflow> ReplayTarget for ByName<'_, W> {
    fn task_name(&self) -> &str {
        W::NAME
    }
    fn task_version(&self) -> &str {
        &self.version
    }
    // Pinned Python sends no version without a configured default.
    fn child_version(&self) -> &str {
        ""
    }
    fn activity_names(&self) -> &[&str] {
        W::ACTIVITIES
    }
    fn run(&self, context: &mut Context<'_>, input: Value) -> Result<Value> {
        self.workflow.run(context, input)
    }
    fn on_retry(&self, metric: RetryMetric) {
        self.workflow.on_retry(metric);
    }
}

pub(super) fn failed(
    instance: &str,
    id: i32,
    custom_status: Option<String>,
    category: &str,
    message: String,
) -> OrchestratorResponse {
    let end = CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Failed.into(),
        failure_details: Some(TaskFailureDetails {
            error_type: category.into(),
            error_message: message,
            ..Default::default()
        }),
        ..Default::default()
    };
    OrchestratorResponse {
        instance_id: instance.into(),
        custom_status,
        actions: vec![OrchestratorAction {
            id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
        }],
        ..Default::default()
    }
}

impl Context<'_> {
    fn queue_send(&mut self, action: Action) -> Result<()> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "workflow already suspended or completing"
        );
        let id = self.next_id;
        self.next_id = id.checked_add(1).context("action ID overflow")?;
        self.queue_python(id, action);
        Ok(())
    }

    /// Queue a one-way orchestration event without waiting for acknowledgement.
    ///
    /// # Errors
    /// Rejects non-Python replay, empty names, entity targets, conversion errors,
    /// invalid workflow state and sequence overflow.
    pub fn send_event(
        &mut self,
        instance_id: &str,
        event_name: &str,
        data: Option<&Value>,
    ) -> Result<()> {
        ensure!(
            self.protocol == RolloverProtocol::Python,
            "Python replay required"
        );
        ensure!(
            !instance_id.trim().is_empty(),
            "instance_id cannot be empty"
        );
        ensure!(
            !instance_id.starts_with('@'),
            "instance IDs starting with @ are reserved for entities"
        );
        ensure!(!event_name.trim().is_empty(), "event_name cannot be empty");
        let data = self
            .converter
            .unwrap_or(&DEFAULT_DATA_CONVERTER)
            .serialize(data)?;
        self.queue_send(Action::SendEvent(SendEventAction {
            instance: Some(OrchestrationInstance {
                instance_id: instance_id.into(),
                execution_id: None,
            }),
            name: event_name.into(),
            data,
        }))
    }

    /// Queue a Python entity signal using the durable request ID sequence.
    ///
    /// # Errors
    /// Rejects non-Python replay, empty operations, invalid workflow state,
    /// clock or conversion errors and sequence overflow.
    pub fn signal_entity(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        self.signal_entity_at(target, operation, input, None)
    }

    /// Queue a Python signal for a deterministic timestamp, interpreting naive times as UTC.
    ///
    /// # Errors
    /// Propagates signal validation, clock, conversion and timestamp errors.
    pub fn signal_entity_at(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
        when: Option<crate::scheduled_models::ScheduleTime>,
    ) -> Result<()> {
        ensure!(
            self.protocol == RolloverProtocol::Python,
            "Python replay required"
        );
        ensure!(!operation.is_empty(), "entity operation is required");
        ensure!(
            !self
                .lifecycle
                .python_lock_members
                .contains(&target.to_string()),
            "cannot signal a locked member"
        );
        let signal = EntityOperationSignaledEvent {
            scheduled_time: when.map(crate::entity::signal_timestamp).transpose()?,
            request_id: self.request_id()?,
            operation: operation.into(),
            input: self
                .converter
                .unwrap_or(&DEFAULT_DATA_CONVERTER)
                .serialize(input)?,
            target_instance_id: Some(target.to_string()),
            ..Default::default()
        };
        self.queue_send(Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type: Some(Message::EntityOperationSignaled(signal)),
        }))
    }

    // Acknowledgements can appear between a later schedule and its result.
    // Leave unmatched IDs to the caller so it can identify the current action.
    pub(super) fn acknowledge_send(&mut self, id: i32, event: &Event) -> Result<bool> {
        let Some(index) = self
            .queued_actions
            .iter()
            .position(|action| action.id == id)
        else {
            return Ok(false);
        };
        let pending = self.queued_actions[index].orchestrator_action_type.as_ref();
        let matches = match (pending, event) {
            (Some(Action::SendEvent(send)), Event::EventSent(sent)) => {
                send.instance
                    .as_ref()
                    .is_some_and(|i| i.instance_id == sent.instance_id)
                    && self.protocol.event_matches(&send.name, &sent.name)
            }
            (Some(Action::SendEntityMessage(message)), event) => {
                let Some(Message::EntityOperationSignaled(signal)) = &message.entity_message_type
                else {
                    return Ok(false);
                };
                match event {
                    Event::EventSent(sent) => {
                        signal.target_instance_id.as_deref() == Some(sent.instance_id.as_str())
                    }
                    // Python checks the ID and kind of this record. It checks the
                    // target only in the legacy form above.
                    Event::EntityOperationSignaled(_) => true,
                    _ => false,
                }
            }
            _ => false,
        };
        if !matches {
            return self.mismatch(schedule_difference(id, event, pending));
        }
        self.queued_actions.remove(index);
        Ok(true)
    }
}

pub(super) fn schedule_difference(id: i32, event: &Event, action: Option<&Action>) -> String {
    let expected = match event {
        Event::EventSent(sent) => format!("send_event({}, {})", sent.instance_id, sent.name),
        Event::TaskScheduled(task) => format!("call_activity({})", task.name),
        Event::SubOrchestrationInstanceCreated(child) => {
            format!("call_sub_orchestrator({})", child.name)
        }
        Event::TimerCreated(_) => "create_timer".into(),
        Event::EntityOperationSignaled(_) => "signal_entity".into(),
        _ => "recorded action".into(),
    };
    let actual = match action {
        Some(Action::SendEvent(send)) => format!(
            "send_event({}, {})",
            send.instance
                .as_ref()
                .map_or("", |i| i.instance_id.as_str()),
            send.name
        ),
        Some(Action::SendEntityMessage(message))
            if matches!(
                message.entity_message_type,
                Some(Message::EntityOperationSignaled(_))
            ) =>
        {
            "signal_entity".into()
        }
        Some(Action::CreateTimer(_)) => "create_timer".into(),
        Some(Action::ScheduleTask(task)) => format!("call_activity({})", task.name),
        Some(Action::CreateSubOrchestration(child)) => {
            format!("call_sub_orchestrator({})", child.name)
        }
        Some(_) => "another action".into(),
        None => "no scheduled action".into(),
    };
    format!("non-deterministic schedule at action {id}: expected {expected}, got {actual}")
}
