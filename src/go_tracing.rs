//! Go-compatible tracing for hydrated inline worker deliveries.
//! Adapted from Microsoft durabletask-go/internal/dttrace and client/grpc_worker_processor.go (Apache-2.0).
//!
//! Use [GoTracer::client] with the SDK client. For an inline orchestrator,
//! submit [PendingTurn::response] and call [PendingTurn::accepted] only after
//! the scheduler accepts the response. Dropping the pending turn exports nothing.
//! Activity execution ends before its acknowledgement, including on lost work items.
use crate::{
    Workflow,
    activity_context::ActivityHost,
    delivery_tracing::{Decision, Sampling},
    streamed_history::{HeldLocks, bound_completion},
    tracing::{
        ActivityIds, Span, SpanContext, SpanKind, SpanSink, SpanStatus, Tracer, Turn, attribute,
        orchestration_trace_context, span_name,
    },
    wire::{
        AbandonOrchestrationTaskRequest, ActivityRequest, ActivityResponse, OrchestrationStatus,
        OrchestratorRequest, OrchestratorResponse, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
    },
    worker_options::Routing,
};
use anyhow::{Context as _, Result, ensure};
use ring::digest::{Context as Hash, SHA256};
use std::{
    collections::HashSet,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

pub(crate) const SCOPE: &str = "Microsoft.DurableTask";
type Processor = dyn Fn(&Span) + Send + Sync;

type ProviderIds = dyn Fn(u128, Option<u64>) -> u64 + Send + Sync;
type ProviderSampler = dyn Fn(&mut SamplingQuery<'_>) -> Decision + Send + Sync;

/// A worker needs to decide sampling before the orchestration completes.
/// Configure the sampler to call [Self::reserve] with its normal decision.
pub struct SamplingQuery<'a> {
    /// Candidate trace identity for ratio sampling.
    pub trace_id: u128,
    /// Remote parent when the query is for a child span.
    pub parent: Option<&'a SpanContext>,
    answer: Option<Sampling>,
}

impl SamplingQuery<'_> {
    /// Save the complete outcome for reconstruction without recording a query span.
    #[must_use]
    pub fn reserve(&mut self, sampling: Sampling) -> Decision {
        self.answer = Some(sampling);
        Decision::Drop
    }
}

/// Adapt an application tracer with custom ID generation and sampling.
/// Prefer [GoTracer::new] when the worker can own both policies.
pub struct WorkerProvider {
    tracer: Tracer,
    ids: Arc<ProviderIds>,
    sampler: Arc<ProviderSampler>,
}

impl WorkerProvider {
    /// Ordinary fresh IDs and parent-based sampling do not support replay.
    /// Configure both callbacks before passing this to [GoTracer::from_provider].
    #[must_use]
    pub fn new(tracer: Tracer) -> Self {
        Self {
            tracer,
            ids: Arc::new(|_, _| span_id()),
            sampler: Arc::new(|q| {
                if q.parent.is_some_and(|p| !p.is_sampled()) {
                    Decision::Drop
                } else {
                    Decision::Sample
                }
            }),
        }
    }

    /// Return the requested ID for reconstruction and a fresh ID otherwise.
    #[must_use]
    pub fn with_id_generator(
        mut self,
        ids: impl Fn(u128, Option<u64>) -> u64 + Send + Sync + 'static,
    ) -> Self {
        self.ids = Arc::new(ids);
        self
    }

    /// Install a top-level sampler. The callback must return the result of
    /// [SamplingQuery::reserve], even for an unsampled remote parent.
    #[must_use]
    pub fn with_sampler(
        mut self,
        sampler: impl Fn(&mut SamplingQuery<'_>) -> Decision + Send + Sync + 'static,
    ) -> Self {
        self.sampler = Arc::new(sampler);
        self
    }
}

/// A worker provider cannot reconstruct durable orchestration spans.
#[derive(Debug)]
pub struct UnsupportedProvider {
    ids: bool,
    sampler: bool,
}

impl std::fmt::Display for UnsupportedProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unsupported worker tracer provider")?;
        if self.sampler {
            f.write_str(", sampler is not tracing.WithSampler")?;
        }
        if self.ids {
            f.write_str(", ID generator is not tracing.WithIDGenerator")?;
        }
        Ok(())
    }
}
impl std::error::Error for UnsupportedProvider {}

impl GoTracer {
    /// Probe an application provider before installing it. An incompatible
    /// sampler that records the probe receives a finished span immediately.
    ///
    /// # Errors
    /// Returns [UnsupportedProvider] for absent or disabled providers, replaced
    /// IDs, unanswered sampling queries or callbacks that panic during setup.
    pub fn from_provider(provider: Option<WorkerProvider>) -> Result<Self> {
        let unsupported = || UnsupportedProvider {
            ids: true,
            sampler: true,
        };
        let WorkerProvider {
            tracer,
            ids,
            sampler,
        } = provider.ok_or_else(unsupported)?;
        let sink = tracer.exporter().ok_or_else(unsupported)?;
        let parent = SpanContext::entity_root(false, None).into_remote();
        let want = parent.child().span_id();
        let actual =
            catch_unwind(AssertUnwindSafe(|| ids(parent.trace_id(), Some(want)))).unwrap_or(0);
        let mut query = SamplingQuery {
            trace_id: parent.trace_id(),
            parent: Some(&parent),
            answer: None,
        };
        let decision = catch_unwind(AssertUnwindSafe(|| sampler(&mut query)));
        if matches!(decision, Ok(Decision::Sample)) {
            tracer.finish_probe(&parent, actual);
        }
        let problems = UnsupportedProvider {
            ids: actual != want,
            sampler: !matches!(decision, Ok(Decision::Drop)) || query.answer.is_none(),
        };
        if problems.ids || problems.sampler {
            return Err(problems.into());
        }
        let activity_ids = ids.clone();
        let mut worker = Self {
            sink: Some(sink),
            reconstruction_ids: Some(ids),
            ..Self::default()
        }
        .with_activity_id_generator(move |trace| activity_ids(trace, None));
        worker = worker.with_sampling(move |trace_id| {
            let mut query = SamplingQuery {
                trace_id,
                parent: None,
                answer: None,
            };
            if sampler(&mut query) == Decision::Drop
                && let Some(sample) = query.answer
            {
                return sample;
            }
            Sampling::new(Decision::Drop)
        });
        Ok(worker)
    }
}

struct Delivery {
    status: Option<OrchestrationStatus>,
    prepared: u64,
}

/// Optional exporter. Without one, propagate the caller and persisted metadata.
#[derive(Clone, Default)]
pub struct GoTracer {
    sink: Option<Arc<dyn SpanSink>>,
    root_sampler: Option<Arc<dyn Fn(u128) -> Sampling + Send + Sync>>,
    processor: Option<Arc<Processor>>,
    activity_ids: Option<Arc<ActivityIds>>,
    sampler_name: Option<String>,
    reconstruction_ids: Option<Arc<ProviderIds>>,
}

/// A bounded response and the SDK tracing hooks that belong to its delivery.
#[must_use = "submit the response before accepting the turn"]
pub struct PendingTurn {
    response: OrchestratorResponse,
    prepared: u64,
    turn: Turn,
    /// Outstanding unlocks omitted by the completion budget.
    pub dropped_unlocks: usize,
}
impl PendingTurn {
    /// Response preparation time, before completion transport and retries.
    #[must_use]
    pub fn prepared_unix_nanos(&self) -> u64 {
        self.prepared
    }

    /// Inspect the prepared response. Submit it only if no unlocks were dropped.
    /// Prefer [Self::submit], which abandons incomplete releases.
    pub fn response(&self) -> &OrchestratorResponse {
        &self.response
    }

    /// Submit once. Abandon explicitly rejected requests. An unknown outcome
    /// never authorizes exporting the turn or a second completion attempt.
    ///
    /// # Errors
    /// Returns the completion error or a failed abandonment.
    pub async fn submit(
        self,
        send: impl AsyncFnOnce(&OrchestratorResponse) -> Result<(), tonic::Status>,
        abandon: impl AsyncFnOnce(AbandonOrchestrationTaskRequest) -> Result<(), tonic::Status>,
    ) -> Result<(), tonic::Status> {
        if self.dropped_unlocks != 0 {
            let lost = crate::streamed_history::UnreleasedLocks(self.dropped_unlocks);
            tokio::time::sleep(crate::worker_filters::REDELIVERY).await;
            abandon(AbandonOrchestrationTaskRequest {
                completion_token: self.response.completion_token,
            })
            .await?;
            return Err(tonic::Status::resource_exhausted(lost.to_string()));
        }
        if let Err(error) = send(&self.response).await {
            if error.code() == tonic::Code::InvalidArgument {
                abandon(AbandonOrchestrationTaskRequest {
                    completion_token: self.response.completion_token,
                })
                .await?;
            }
            return Err(error);
        }
        self.turn.emit(&self.response);
        Ok(())
    }

    /// Export this delivery's completed spans once and return the accepted response.
    pub fn accepted(self) -> OrchestratorResponse {
        self.turn.emit(&self.response);
        self.response
    }
}

fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| d.as_nanos().try_into().ok())
        .unwrap_or_default()
}

fn span_id() -> u64 {
    loop {
        let (high, low) = Uuid::new_v4().as_u64_pair();
        let id = high ^ low;
        if id != 0 {
            return id;
        }
    }
}

// Go persists a span ID and timestamp but no trace ID. The root trace ID is
// stable across workers because its inputs come from the execution history.
fn root_trace_id(instance: &str, execution: &str, id: u64) -> u128 {
    let mut hash = Hash::new(&SHA256);
    hash.update(instance.as_bytes());
    hash.update(&[0]);
    hash.update(execution.as_bytes());
    hash.update(&[0]);
    hash.update(&id.to_be_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash.finish().as_ref()[..16]);
    u128::from_be_bytes(bytes).max(1)
}

fn versioned(span: &mut Span, kind: &str, version: &str) {
    if !version.is_empty() {
        if let Some(name) = span.attributes.get(attribute::NAME) {
            span.name = span_name(kind, name, Some(version));
        }
        span.attributes
            .insert(attribute::VERSION.into(), version.into());
    }
}

fn status_name(status: OrchestrationStatus) -> &'static str {
    match status {
        OrchestrationStatus::Completed => "Completed",
        OrchestrationStatus::Failed => "Failed",
        OrchestrationStatus::ContinuedAsNew => "ContinuedAsNew",
        OrchestrationStatus::Terminated => "Terminated",
        OrchestrationStatus::Canceled => "Canceled",
        OrchestrationStatus::Running => "Running",
        OrchestrationStatus::Pending => "Pending",
        OrchestrationStatus::Suspended => "Suspended",
    }
}

impl GoTracer {
    /// Share an SDK span sink between the client and worker.
    pub fn new(sink: impl SpanSink + 'static) -> Self {
        Self {
            sink: Some(Arc::new(sink)),
            ..Self::default()
        }
    }
    /// Supply a deterministic sampling decision for executions without an inbound parent.
    #[must_use]
    pub fn with_root_sampler(self, sample: impl Fn(u128) -> bool + Send + Sync + 'static) -> Self {
        self.with_sampling(move |trace| {
            Sampling::new(if sample(trace) {
                Decision::Sample
            } else {
                Decision::Drop
            })
        })
    }

    /// Reserve the full sampling decision once per parentless delivery.
    /// The sampler must be deterministic across worker restarts.
    #[must_use]
    pub fn with_sampling(
        mut self,
        sample: impl Fn(u128) -> Sampling + Send + Sync + 'static,
    ) -> Self {
        self.root_sampler = Some(Arc::new(sample));
        self.sampler_name = Some("DurableTaskSampler{custom}".into());
        self
    }

    /// Apply the OpenTelemetry ratio rule using the low 64 trace ID bits.
    ///
    /// # Errors
    /// Rejects non-finite ratios and values outside the inclusive unit interval.
    pub fn with_trace_ratio(self, ratio: f64) -> Result<Self> {
        ensure!((0.0..=1.0).contains(&ratio), "invalid trace sampling ratio");
        let bound = (ratio * ((1u64 << 63) as f64)) as u64;
        let mut tracer = self.with_root_sampler(move |id| ((id as u64) >> 1) < bound);
        tracer.sampler_name = Some(format!(
            "DurableTaskSampler{{TraceIDRatioBased{{{ratio}}}}}"
        ));
        Ok(tracer)
    }

    /// Describe the configured root sampler for provider diagnostics.
    #[must_use]
    pub fn sampler_description(&self) -> &str {
        self.sampler_name
            .as_deref()
            .unwrap_or("DurableTaskSampler{AlwaysOnSampler}")
    }

    /// Observe local records including unsampled record-only roots.
    #[must_use]
    pub fn with_processor(mut self, processor: impl Fn(&Span) + Send + Sync + 'static) -> Self {
        self.processor = Some(Arc::new(processor));
        self
    }

    /// Generate activity span IDs from the current trace ID. A zero value,
    /// repeated parent ID or panic leaves the SDK-generated ID in place.
    #[must_use]
    pub fn with_activity_id_generator(
        mut self,
        generate: impl Fn(u128) -> u64 + Send + Sync + 'static,
    ) -> Self {
        self.activity_ids = Some(Arc::new(generate));
        self
    }

    fn publish(&self, span: &mut Span) {
        span.instrumentation_scope = SCOPE;
        if let Some(process) = &self.processor {
            let _ = catch_unwind(AssertUnwindSafe(|| process(span)));
        }
        if span.context.is_sampled()
            && let Some(sink) = &self.sink
        {
            sink.export(span);
        }
    }
    /// Use this tracer with [crate::Client::set_tracer] for producer calls.
    pub fn client(&self) -> Tracer {
        if self.sink.is_none() {
            return Tracer::propagate_only();
        }
        let provider = self.clone();
        Tracer::new(move |span: &Span| provider.publish(&mut span.clone()))
    }

    /// Replay a hydrated registry delivery. A propagation-only worker still
    /// reserves distinct W3C identities for outbound activities and children.
    /// Acknowledge the pending turn only after scheduler acceptance.
    ///
    /// # Errors
    /// Propagates history, registration, trace parsing and completion errors.
    pub fn prepare_registered(
        &self,
        executor: &crate::task_registry::TaskExecutor<'_>,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
    ) -> Result<PendingTurn> {
        let propagate = self.sink.is_none();
        self.prepare_with(request, token, limit, |request| {
            let inbound = if propagate {
                request
                    .past_events
                    .iter()
                    .chain(&request.new_events)
                    .find_map(|e| match &e.event_type {
                        Some(Event::ExecutionStarted(start)) => {
                            Some(start.parent_trace_context.clone())
                        }
                        _ => None,
                    })
                    .flatten()
            } else {
                None
            };
            let mut result = executor.orchestrate(request)?;
            if let Some(parent) = inbound.filter(|p| !p.trace_parent.is_empty()) {
                for action in &mut result.actions {
                    let target = match &mut action.orchestrator_action_type {
                        Some(Action::ScheduleTask(t)) => &mut t.parent_trace_context,
                        Some(Action::CreateSubOrchestration(c)) => &mut c.parent_trace_context,
                        _ => continue,
                    };
                    if target.is_none() {
                        *target = crate::delivery_tracing::action_trace_context(Some(&parent))?;
                    }
                }
            }
            Ok(result)
        })
    }

    /// Execute an admitted registry activity under its scheduling context.
    /// Report the final worker result before the caller attempts settlement.
    ///
    /// # Errors
    /// Rejects invalid leases, executor errors and unsendable responses.
    pub fn registered_activity(
        &self,
        executor: &crate::task_registry::TaskExecutor<'_>,
        mut request: ActivityRequest,
        token: String,
        limit: usize,
    ) -> Result<ActivityResponse> {
        use prost::Message;
        ensure!(!token.is_empty(), "missing activity lease");
        let run = |request| -> Result<ActivityResponse> {
            let mut response = executor.activity(request)?;
            response.completion_token = token;
            if response.encoded_len() > limit {
                response.result = None;
                response.failure_details = Some(crate::wire::TaskFailureDetails {
                    error_type: "ActivityResponseTooLarge".into(),
                    error_message: "activity response exceeds worker completion bound".into(),
                    is_non_retriable: true,
                    ..Default::default()
                });
                ensure!(
                    response.encoded_len() <= limit,
                    "activity failure exceeds completion bound"
                );
            }
            Ok(response)
        };
        if self.sink.is_none() {
            return run(request);
        }
        let tracer = self.activity_tracer(request.version.clone().unwrap_or_default());
        let parent = request.parent_trace_context.take();
        let name = request.name.clone();
        let instance = request
            .orchestration_instance
            .as_ref()
            .context("missing activity instance")?
            .instance_id
            .clone();
        tracer.activity_with_ids(
            &instance,
            request.task_id,
            &name,
            parent.as_ref(),
            self.activity_ids.as_deref(),
            |active| {
                // The registry installs the received identity around the handler.
                request.parent_trace_context = tracer.current_trace_context();
                let response = run(request)?;
                if let Some(failure) = &response.failure_details {
                    crate::delivery_tracing::set_span_error(active, &failure.error_message);
                }
                Ok(response)
            },
        )
    }

    fn activity_tracer(&self, version: String) -> Tracer {
        if self.sink.is_some() {
            let provider = self.clone();
            Tracer::new(move |span: &Span| {
                let mut span = span.clone();
                versioned(&mut span, "activity", &version);
                let status = if matches!(span.status, SpanStatus::Error(_)) {
                    "Failed"
                } else {
                    "Completed"
                };
                span.attributes
                    .insert(attribute::STATUS.into(), status.into());
                provider.publish(&mut span);
            })
        } else {
            Tracer::propagate_only()
        }
    }

    /// Route and run a hydrated activity. A false return means the caller must abandon
    /// the work item. A missing handler on an admitted version is a task failure.
    ///
    /// # Errors
    /// Propagates malformed delivery and completion transport errors.
    pub async fn activity<W: Workflow>(
        &self,
        workflow: &W,
        routing: &Routing,
        request: ActivityRequest,
        token: String,
        submit: impl AsyncFnOnce(ActivityResponse) -> Result<()>,
    ) -> Result<bool> {
        let version = request.version.clone().unwrap_or_default();
        if !routing.activity(&request.name, &version) {
            return Ok(false);
        }
        let tracer = self.activity_tracer(version);
        let parent = request.parent_trace_context.clone();
        let mut response = ActivityHost::default().execute(request, |ctx, input| {
            let task = ctx.activity;
            tracer.activity_with_ids(
                task.instance_id,
                task.task_id,
                task.name,
                parent.as_ref(),
                self.activity_ids.as_deref(),
                |_| {
                    ensure!(W::ACTIVITIES.contains(&task.name), "unregistered activity");
                    catch_unwind(AssertUnwindSafe(|| {
                        workflow.activity(task.instance_id, task.task_id, task.name, input)
                    }))
                    .map_err(|_| anyhow::anyhow!("activity panicked"))?
                },
            )
        })?;
        response.completion_token = token;
        submit(response).await?;
        Ok(true)
    }

    /// Execute and settle a custom inline delivery. A preparation error
    /// abandons the lease before any completion call. An ambiguous completion
    /// is never retried or abandoned here.
    ///
    /// # Errors
    /// Returns the original preparation or settlement error unless abandon fails.
    pub async fn dispatch_with(
        &self,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
        execute: impl FnOnce(OrchestratorRequest) -> Result<OrchestratorResponse>,
        send: impl AsyncFnOnce(&OrchestratorResponse) -> Result<(), tonic::Status>,
        abandon: impl AsyncFnOnce(AbandonOrchestrationTaskRequest) -> Result<(), tonic::Status>,
    ) -> Result<()> {
        ensure!(!token.is_empty(), "empty completion token");
        let pending = match self.prepare_with(request, token.clone(), limit, execute) {
            Ok(turn) => turn,
            Err(error) => {
                abandon(AbandonOrchestrationTaskRequest {
                    completion_token: token,
                })
                .await?;
                return Err(error);
            }
        };
        pending.submit(send, abandon).await?;
        Ok(())
    }

    /// Prepare a hydrated Go orchestration, applying the completion byte limit before export.
    ///
    /// # Errors
    /// Returns invalid history, rewind, replay or completion budget errors.
    pub fn prepare<W: Workflow>(
        &self,
        workflow: &W,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
    ) -> Result<PendingTurn> {
        self.prepare_budgeted(workflow, request, token, limit, 0)
    }

    /// Trace a native worker turn with a service-event budget. Zero admits all events.
    ///
    /// # Errors
    /// Returns history, replay and completion errors before publication.
    pub fn prepare_budgeted<W: Workflow>(
        &self,
        workflow: &W,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
        max_events: usize,
    ) -> Result<PendingTurn> {
        self.prepare_budgeted_with(request, token, limit, max_events, |request| {
            if let Some(rewritten) = crate::rewind::terminal_rewind::<W>(&request)? {
                return Ok(rewritten);
            }
            crate::replay_turn(workflow, request)
        })
    }

    /// Apply the same worker tracing and acknowledgement boundary to an
    /// executor that consumes the entire hydrated inline delivery.
    ///
    /// # Errors
    /// Rejects streamed or partial history and propagates executor and size errors.
    pub fn prepare_with(
        &self,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
        execute: impl FnOnce(OrchestratorRequest) -> Result<OrchestratorResponse>,
    ) -> Result<PendingTurn> {
        self.prepare_budgeted_with(request, token, limit, 0, execute)
    }

    /// Replay only the prefix admitted by the SDK's service-event budget.
    /// The executor must consume its entire input. Return the unread tail on
    /// the next delivery according to the accepted processed count.
    ///
    /// # Errors
    /// Rejects streaming and executor-local partial replay. Propagates replay,
    /// count conversion and completion size failures. Rewind and continue-as-new
    /// require a full delivery to preserve unread history.
    pub fn prepare_budgeted_with(
        &self,
        request: OrchestratorRequest,
        token: String,
        limit: usize,
        max_events: usize,
        execute: impl FnOnce(OrchestratorRequest) -> Result<OrchestratorResponse>,
    ) -> Result<PendingTurn> {
        ensure!(
            !request.requires_history_streaming,
            "hydrate history before tracing"
        );
        let (mut request, processed) = if max_events == 0 {
            (request, None)
        } else {
            crate::turn_history::Turn::new(
                request,
                crate::turn_history::Limits {
                    max_events_per_turn: max_events,
                    ..Default::default()
                },
            )
            .into_admitted()?
        };
        let instance = request.instance_id.clone();
        let locks = HeldLocks::capture(&request.past_events, &request.new_events);
        let delivery = Arc::new(OnceLock::new());
        let (mut turn, logical) = self.begin(&mut request, Arc::clone(&delivery))?;
        let trace = crate::delivery_tracing::ReplayTrace::read(&request, logical.as_ref());
        let replay = || execute(request);
        let (response, sends) = crate::delivery_tracing::observe(|| match &logical {
            Some(context) => context.scope(replay),
            None => turn.scope(replay),
        });
        let mut response = response?;
        ensure!(
            !response.requires_history && response.num_events_processed.is_none(),
            "partial replay requires per-event tracing"
        );
        response.instance_id = instance;
        response.completion_token = token;
        turn.annotate(&mut response);
        let prepared = timestamp();
        let mut renew = false;
        for action in &response.actions {
            match &action.orchestrator_action_type {
                Some(Action::RewindOrchestration(_)) => renew = true,
                Some(Action::CompleteOrchestration(end))
                    if end.orchestration_status == OrchestrationStatus::ContinuedAsNew as i32 =>
                {
                    renew = true
                }
                _ => {}
            }
        }
        // The executor has no access to the unread tail. A rollover could
        // silently discard carryover records, so require an uncut delivery.
        ensure!(
            !renew || processed.is_none(),
            "rewind or continue-as-new requires the full delivery"
        );
        let prior = response.orchestration_trace_context.clone();
        if renew && let Some(context) = &logical {
            response.orchestration_trace_context =
                orchestration_trace_context(Some(timestamp()), Some(&context.child()));
        }
        if !response.actions.iter().any(|a| {
            matches!(
                a.orchestrator_action_type,
                Some(Action::CompleteOrchestration(_))
            )
        }) {
            response.num_events_processed = processed;
        }
        let completion = bound_completion(response, limit, locks)?;
        let mut response = completion.response;
        let mut outcome = None;
        for action in &response.actions {
            if let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type {
                let final_status = OrchestrationStatus::try_from(end.orchestration_status)?;
                if renew && final_status == OrchestrationStatus::Failed {
                    response.orchestration_trace_context = prior.clone();
                }
                outcome = Some(final_status);
            }
        }
        trace.attach(&mut turn, &response, logical.as_ref(), sends, prepared);
        let _ = delivery.set(Delivery {
            status: outcome,
            prepared,
        });
        Ok(PendingTurn {
            prepared,
            response,
            turn,
            dropped_unlocks: completion.dropped_unlocks,
        })
    }

    fn begin(
        &self,
        request: &mut OrchestratorRequest,
        delivery: Arc<OnceLock<Delivery>>,
    ) -> Result<(Turn, Option<SpanContext>)> {
        if self.sink.is_none() {
            return Ok((Tracer::propagate_only().begin_turn(request), None));
        }
        let provider = self.clone();
        let mut parent = None;
        let mut version = String::new();
        let mut execution = String::new();
        let mut missing_start = HashSet::new();
        let mut started = false;
        for record in request.past_events.iter().chain(&request.new_events) {
            match &record.event_type {
                Some(Event::TaskScheduled(_) | Event::SubOrchestrationInstanceCreated(_))
                    if record.timestamp.is_none() =>
                {
                    missing_start.insert(record.event_id.to_string());
                }
                Some(Event::ExecutionStarted(start)) => {
                    started = true;
                    parent = start
                        .parent_trace_context
                        .as_ref()
                        .and_then(|p| SpanContext::try_from(p).ok());
                    version = start.version.clone().unwrap_or_default();
                    execution = start
                        .orchestration_instance
                        .as_ref()
                        .and_then(|i| i.execution_id.clone())
                        .unwrap_or_default();
                }
                Some(Event::ExecutionRewound(rewind)) => {
                    if let Some(next) = rewind
                        .parent_trace_context
                        .as_ref()
                        .and_then(|p| SpanContext::try_from(p).ok())
                    {
                        parent = Some(next);
                    }
                }
                _ => {}
            }
        }
        let previous = request
            .orchestration_trace_context
            .as_ref()
            .and_then(|saved| {
                let text = saved.span_id.as_deref()?;
                if !text.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                let id = u64::from_str_radix(text, 16).ok()?;
                (text.len() == 16 && id != 0 && saved.span_start_time.is_some()).then_some(id)
            });
        let id = previous.unwrap_or_else(span_id);
        ensure!(started, "missing execution start");
        let root = parent.is_none();
        let mut sampling = Sampling::new(Decision::Sample);
        let logical = if let Some(parent) = &parent {
            parent
                .with_span_id(&format!("{id:016x}"))
                .context("invalid span ID")?
                .into_remote()
        } else {
            let trace = root_trace_id(&request.instance_id, &execution, id);
            if let Some(sample) = &self.root_sampler {
                sampling = catch_unwind(AssertUnwindSafe(|| sample(trace)))
                    .unwrap_or_else(|_| Sampling::new(Decision::Drop));
            }
            SpanContext::reserved(
                trace,
                id,
                sampling.decision == Decision::Sample,
                sampling.state.take(),
            )
        };
        if let Some(generate) = &self.reconstruction_ids {
            let actual = catch_unwind(AssertUnwindSafe(|| generate(logical.trace_id(), Some(id))));
            if !matches!(actual, Ok(generated) if generated == id) {
                return Err(UnsupportedProvider {
                    ids: true,
                    sampler: false,
                }
                .into());
            }
        }
        if let Some(saved) = request
            .orchestration_trace_context
            .as_mut()
            .filter(|_| previous.is_some())
        {
            saved.span_id = Some(format!("{id:016x}"));
        } else {
            request.orchestration_trace_context =
                orchestration_trace_context(Some(timestamp()), Some(&logical));
        }
        let instance = request.instance_id.clone();
        let record_only = sampling.decision == Decision::RecordOnly;
        let tracer = Tracer::new(move |span: &Span| {
            let mut span = span.clone();
            match span.kind {
                SpanKind::Server => {
                    if root {
                        span.parent = None;
                        for (key, value) in &sampling.attributes {
                            span.attributes
                                .entry(key.clone())
                                .or_insert_with(|| value.clone());
                        }
                    }
                    versioned(&mut span, "orchestration", &version);
                    if !execution.is_empty() {
                        span.attributes
                            .insert("durabletask.task.execution_id".into(), execution.clone());
                    }
                    if let Some(status) = delivery.get().and_then(|delivery| delivery.status) {
                        span.attributes
                            .insert(attribute::STATUS.into(), status_name(status).into());
                    }
                }
                SpanKind::Producer => {
                    if !execution.is_empty() {
                        span.attributes
                            .insert("durabletask.task.execution_id".into(), execution.clone());
                    }
                    if let Some(delivery) = delivery.get() {
                        span.start_unix_nanos = delivery.prepared;
                        span.end_unix_nanos = delivery.prepared;
                    }
                }
                SpanKind::Client => {
                    span.attributes
                        .insert(attribute::INSTANCE_ID.into(), instance.clone());
                    if span
                        .attributes
                        .get(attribute::TASK_ID)
                        .is_some_and(|id| missing_start.contains(id))
                    {
                        span.start_unix_nanos = span.end_unix_nanos;
                    }
                }
                _ => {}
            }
            provider.publish(&mut span);
        });
        let turn = tracer.capture_turn(request, Some((parent, logical.clone())), record_only);
        Ok((turn, Some(logical)))
    }
}

impl crate::entity_locks::EntityLocks {
    /// Confirm a Go call marker against the destination used by the workflow.
    ///
    /// Older receipts can omit the target or carry an unusable entity ID.
    /// Supply the original destination only for matching that receipt. The
    /// history used for tracing remains unchanged, so no destination is
    /// attributed to a span from a damaged record.
    ///
    /// # Errors
    /// Rejects an unknown action, a changed request, operation or input and
    /// any valid destination that differs from the pending operation.
    pub fn confirm_go_call(
        &mut self,
        id: i32,
        recorded: &crate::wire::EntityOperationCalledEvent,
        destination: &crate::EntityId,
        next: &mut i32,
    ) -> Result<()> {
        let mut marker = recorded.clone();
        if marker
            .target_instance_id
            .as_deref()
            .is_none_or(|s| s.parse::<crate::EntityId>().is_err())
        {
            marker.target_instance_id = Some(destination.to_string());
        }
        self.observe(id, &Event::EntityOperationCalled(marker), next)?;
        Ok(())
    }
}
