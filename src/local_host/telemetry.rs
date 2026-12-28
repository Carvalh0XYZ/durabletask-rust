//! Worker tracing for the in-memory scheduler. Keep only execution metadata
//! and the parents of schedules that survive a rewind.
use super::*;
use crate::{
    delivery_tracing::{EntityDelivery, EntityTracer},
    go_tracing::GoTracer,
    tracing::{Span, SpanContext, SpanKind, SpanOptions, SpanStatus, attribute, span_name},
};
use std::{
    future::ready,
    sync::Arc,
    task::{Context, Poll, Waker},
};

type Sink = Arc<dyn Fn(&Span, &[SpanContext]) + Send + Sync>;
type Parents = HashMap<u64, SpanContext>;

#[derive(Default)]
pub(super) struct Telemetry {
    sink: Option<Sink>,
    executions: HashMap<String, Execution>,
}

#[derive(Default)]
struct Execution {
    id: Option<String>,
    saved: Option<OrchestrationTraceContext>,
    logical: Option<SpanContext>,
    inherited: Arc<Parents>,
}

fn shorten(message: &mut String) {
    if message.len() > 1024 {
        message.truncate(message.floor_char_boundary(1024));
        message.shrink_to_fit();
    }
}

fn publish(sink: &Sink, span: &Span, inherited: Option<&Parents>) {
    let mut record = span.clone();
    if record.kind == SpanKind::Server
        && record
            .attributes
            .get(attribute::TYPE)
            .is_some_and(|t| t == "activity")
    {
        let status = if matches!(record.status, SpanStatus::Error(_)) {
            "Failed"
        } else {
            "Completed"
        };
        record
            .attributes
            .insert(attribute::STATUS.into(), status.into());
    }
    if let SpanStatus::Error(message) = &mut record.status {
        shorten(message);
    }
    for event in &mut record.events {
        shorten(&mut event.message);
    }
    if let Some(message) = record
        .attributes
        .get_mut("durabletask.entity.error_message")
    {
        shorten(message);
    }
    if record.kind == SpanKind::Client
        && let Some(original) = inherited.and_then(|p| p.get(&record.context.span_id()))
        && let Some(recovery) = record.parent.replace(original.clone())
    {
        sink(&record, std::slice::from_ref(&recovery));
    } else {
        sink(&record, &[]);
    }
}

impl Telemetry {
    pub(super) fn enabled(&self) -> bool {
        self.sink.is_some()
    }
    pub(super) fn forget(&mut self, id: &str) {
        self.executions.remove(id);
    }

    pub(super) fn reserve_entity(
        &self,
        batch: &EntityBatchRequest,
        routes: &[OperationInfo],
        token: &str,
    ) -> anyhow::Result<Option<EntityDelivery>> {
        let Some(sink) = self.sink.clone() else {
            return Ok(None);
        };
        let tracer = EntityTracer::new(move |span: &Span| publish(&sink, span, None));
        Ok(Some(EntityDelivery::reserve(
            Some(&tracer),
            &batch.instance_id.parse()?,
            batch,
            routes,
            token,
            WorkerLimits::default().completion_bytes(),
        )))
    }

    // The rewriter keeps child creation records, including failed attempts.
    // Renew only those whose scheduling span has already ended in failure.
    pub(super) fn rewrite(
        &self,
        req: &OrchestratorRequest,
        response: &mut OrchestratorResponse,
    ) -> Option<Parents> {
        let state = self
            .executions
            .get(&req.instance_id)
            .filter(|s| s.id == req.execution_id)?;
        let owner = state.logical.as_ref()?;
        let Some(A::RewindOrchestration(rewrite)) = response
            .actions
            .first_mut()?
            .orchestrator_action_type
            .as_mut()
        else {
            return None;
        };
        let mut failed = HashSet::new();
        let mut done = HashSet::new();
        for row in &req.past_events {
            match &row.event_type {
                Some(E::SubOrchestrationInstanceFailed(e)) => {
                    failed.insert(e.task_scheduled_id);
                }
                Some(E::SubOrchestrationInstanceCompleted(e)) => {
                    done.insert(e.task_scheduled_id);
                }
                Some(E::TaskCompleted(e)) => {
                    done.insert(e.task_scheduled_id);
                }
                _ => {}
            }
        }
        let mut parents = Parents::new();
        for row in &mut rewrite.new_history {
            if done.contains(&row.event_id) {
                continue;
            }
            let wire = match &mut row.event_type {
                Some(E::TaskScheduled(e)) => &mut e.parent_trace_context,
                Some(E::SubOrchestrationInstanceCreated(e)) => &mut e.parent_trace_context,
                _ => continue,
            };
            let Some(mut schedule) = wire.as_ref().and_then(|w| SpanContext::try_from(w).ok())
            else {
                continue;
            };
            let parent = state.inherited.get(&schedule.span_id()).unwrap_or(owner);
            if failed.contains(&row.event_id) {
                schedule = schedule.child();
                *wire = Some((&schedule).into());
            }
            parents.insert(schedule.span_id(), parent.clone());
        }
        Some(parents)
    }

    pub(super) fn replaced(&mut self, id: String, execution: Option<String>, parents: Parents) {
        self.executions.insert(
            id,
            Execution {
                id: execution,
                inherited: Arc::new(parents),
                ..Default::default()
            },
        );
    }
}

impl LocalHost {
    /// Observe sampled worker spans. Each link identifies an orchestration
    /// that consumed work scheduled by a previous execution. Install before
    /// starting work. Replacing the sink preserves in-flight identities.
    pub fn set_tracing(&mut self, sink: impl Fn(&Span, &[SpanContext]) + Send + Sync + 'static) {
        self.telemetry.sink = Some(Arc::new(sink));
    }

    /// Execute a manually held lease with the same tracing policy as [Self::drive].
    /// Settle the returned response with [Self::complete_activity].
    ///
    /// # Errors
    /// Rejects invalid leases and propagates executor errors.
    pub fn run_activity(
        &self,
        executor: &TaskExecutor<'_>,
        item: WorkItem,
    ) -> anyhow::Result<ActivityResponse> {
        let Some(Request::ActivityRequest(req)) = item.request else {
            anyhow::bail!("expected an activity lease")
        };
        anyhow::ensure!(
            !item.completion_token.is_empty(),
            "empty activity lease token"
        );
        self.registered_activity(executor, req, item.completion_token)
    }

    pub(super) fn registered_activity(
        &self,
        executor: &TaskExecutor<'_>,
        mut req: ActivityRequest,
        token: String,
    ) -> anyhow::Result<ActivityResponse> {
        let Some(sink) = self.telemetry.sink.clone() else {
            return execute_registered_activity(executor, req, token);
        };
        let tracer = GoTracer::new(move |span: &Span| publish(&sink, span, None)).client();
        let mut opts = SpanOptions::new(span_name("activity", &req.name, req.version.as_deref()));
        opts.kind = SpanKind::Server;
        opts.parent = tracer.extract(req.parent_trace_context.as_ref());
        opts.attributes
            .insert(attribute::TYPE.into(), "activity".into());
        opts.attributes
            .insert(attribute::NAME.into(), req.name.clone());
        opts.attributes
            .insert(attribute::TASK_ID.into(), req.task_id.to_string());
        if let Some(version) = req.version.as_ref().filter(|v| !v.is_empty()) {
            opts.attributes
                .insert(attribute::VERSION.into(), version.clone());
        }
        if let Some(owner) = &req.orchestration_instance {
            opts.attributes
                .insert(attribute::INSTANCE_ID.into(), owner.instance_id.clone());
        }
        tracer.in_span(opts, |active| {
            // TaskExecutor scopes the handler from the delivered wire context.
            req.parent_trace_context = tracer.current_trace_context();
            let result = execute_registered_activity(executor, req, token);
            if let Some(span) = active {
                match &result {
                    Ok(r) => {
                        if let Some(f) = &r.failure_details {
                            span.fail(&f.error_message);
                        }
                    }
                    Err(e) => span.fail(e),
                }
            }
            result
        })
    }

    pub(super) fn traced_turn(
        &mut self,
        executor: &TaskExecutor<'_>,
        mut req: OrchestratorRequest,
        token: &str,
    ) -> anyhow::Result<()> {
        let id = req.instance_id.clone();
        let execution = req.execution_id.clone();
        let prior = self
            .telemetry
            .executions
            .get(&id)
            .filter(|s| s.id == execution);
        let inherited = prior.map(|s| s.inherited.clone()).unwrap_or_default();
        req.orchestration_trace_context = prior.and_then(|s| s.saved.clone());
        let sink = self.telemetry.sink.clone().expect("enabled local tracing");
        let parents = inherited.clone();
        let worker = GoTracer::new(move |span: &Span| publish(&sink, span, Some(&parents)));
        let mut logical = None;
        let pending = worker.prepare_with(
            req,
            token.into(),
            self.worker_limits.completion_bytes(),
            |request| {
                logical = SpanContext::current();
                executor.orchestrate(request)
            },
        )?;
        if pending.dropped_unlocks > 0 {
            return Err(crate::streamed_history::UnreleasedLocks(pending.dropped_unlocks).into());
        }
        self.complete(pending.response().clone()).map_err(status)?;
        let saved = pending.accepted().orchestration_trace_context;
        let current = &self.store.instances[&id];
        if current.identity.execution_id == execution
            && (!terminal(current.status) || current.status == S::Failed)
        {
            self.telemetry.executions.insert(
                id,
                Execution {
                    id: execution,
                    saved,
                    logical,
                    inherited,
                },
            );
        } else {
            self.telemetry.forget(&id);
        }
        Ok(())
    }

    pub(super) fn settle_entity(
        &mut self,
        result: EntityBatchResult,
        delivery: Option<EntityDelivery>,
    ) -> anyhow::Result<()> {
        let Some(delivery) = delivery else {
            return self.complete_entity(result).map_err(|c| status(c).into());
        };
        // EntityDelivery only awaits the supplied transport. Local settlement
        // is synchronous and never needs an executor or a nested runtime.
        let submission = delivery.submit(result, |r| {
            ready(self.complete_entity(r).map_err(|c| status(c).into()))
        });
        match std::pin::pin!(submission).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => result,
            Poll::Pending => anyhow::bail!("local entity settlement unexpectedly suspended"),
        }
    }
}
