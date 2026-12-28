//! Client propagation conventions from durabletask-go/client (Apache-2.0).
use crate::{
    Client, EntityId, SignalEntityOptions,
    tracing::{SpanContext, Tracer},
    wire::{
        HistoryEvent, OrchestratorAction, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::{Context, Result};

/// Select a tracer for a named instrumentation scope.
pub trait ClientTracerProvider {
    /// The returned tracer owns its exporter and may outlive the provider.
    fn tracer(&self, scope: &'static str) -> Tracer;
}

impl Client {
    /// Configure Go client tracing. Passing `None` forwards caller metadata
    /// on starts without allocating producer spans.
    pub fn set_go_tracer_provider(&mut self, provider: Option<&dyn ClientTracerProvider>) {
        self.set_tracer(provider.map_or_else(Tracer::propagate_only, |p| {
            p.tracer("Microsoft.DurableTask")
        }));
    }

    /// Send a Go-style signal without starting a producer span. An explicit
    /// context takes precedence even if the caller has an active span.
    ///
    /// # Errors
    /// Propagates validation and delivery errors from [Self::signal_entity_with_options].
    pub async fn go_signal_entity(
        &mut self,
        id: &EntityId,
        operation: &str,
        mut options: SignalEntityOptions,
    ) -> Result<()> {
        if options.parent_trace_context.is_none() {
            options.parent_trace_context = SpanContext::current().as_ref().map(Into::into);
        }
        self.signal_entity_with_options(id, operation, options)
            .await
    }
}

/// Populate outgoing task and child contexts for a Go turn without an exporter.
/// The first execution start in history owns the trace. Leave recorded parents intact.
///
/// # Errors
/// Returns an error if a new context is needed and the execution parent is malformed.
pub fn populate_action_trace_contexts(
    actions: &mut [OrchestratorAction],
    past: &[HistoryEvent],
    new: &[HistoryEvent],
) -> Result<()> {
    let Some(start) = past
        .iter()
        .chain(new)
        .find_map(|event| match &event.event_type {
            Some(Event::ExecutionStarted(start)) => Some(start),
            _ => None,
        })
    else {
        return Ok(());
    };
    let Some(wire) = &start.parent_trace_context else {
        return Ok(());
    };
    let parent = SpanContext::try_from(wire);
    for action in actions {
        let (kind, target) = match &mut action.orchestrator_action_type {
            Some(Action::ScheduleTask(task)) => ("schedule task", &mut task.parent_trace_context),
            Some(Action::CreateSubOrchestration(child)) => {
                ("create sub-orchestration", &mut child.parent_trace_context)
            }
            _ => continue,
        };
        if target.is_none() {
            let context = parent
                .as_ref()
                .map_err(|e| *e)
                .with_context(|| format!("{kind} action {}", action.id))?;
            *target = Some((&context.child()).into());
        }
    }
    Ok(())
}
