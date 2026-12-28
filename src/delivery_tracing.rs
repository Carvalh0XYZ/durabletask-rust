//! Entity delivery, orchestration replay tracing and OTLP collector verification.
//!
//! V2 requests carry no parent. Each handler gets a separate root. The worker
//! propagates it to committed actions, then waits for completion acceptance
//! before reporting the operation. Application spans have their own lifetime.

pub mod logger;

use crate::{
    EntityId,
    tracing::{
        ActiveSpan, InvalidTraceParent, Span, SpanContext, SpanKind, SpanSink, SpanStatus,
        attribute, now, unix_nanos,
    },
    wire::{
        EntityBatchRequest, EntityBatchResult, OperationInfo, TraceContext,
        operation_result::ResultType as Outcome,
    },
};
use prost::Message;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

/// Reserve a distinct schedule identity while retaining the parent trace and flags.
///
/// # Errors
/// Rejects a malformed or zero W3C identity.
pub fn action_trace_context(
    parent: Option<&TraceContext>,
) -> Result<Option<TraceContext>, InvalidTraceParent> {
    parent
        .map(|p| SpanContext::try_from(p).map(|context| (&context.child()).into()))
        .transpose()
}

/// Mark an available span as failed. Only supply messages safe for export.
pub fn set_span_error(span: Option<&mut ActiveSpan>, error: impl std::fmt::Display) {
    if let Some(span) = span {
        span.fail(error);
    }
}

/// Recording policy for one root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Propagate an unsampled identity.
    Drop,
    /// Report the unsampled span to the local processor.
    RecordOnly,
    /// Report to the processor and sampled exporter.
    Sample,
}

/// Owned sampler output retained until the service accepts the result.
pub struct Sampling {
    /// Recording and propagation decision.
    pub decision: Decision,
    /// Optional W3C vendor state.
    pub state: Option<String>,
    /// Additional attributes. Durable Task fields take precedence.
    pub attributes: BTreeMap<String, String>,
}
impl Sampling {
    /// Use the given decision with no extra attributes or vendor state.
    #[must_use]
    pub fn new(decision: Decision) -> Self {
        Self {
            decision,
            state: None,
            attributes: BTreeMap::new(),
        }
    }
}

type Sampler = dyn Fn(&str, SpanKind) -> Sampling + Send + Sync;
type Processor = dyn Fn(&Span) + Send + Sync;

/// Entity tracing policy for [`crate::entity_worker::EntityWorker::with_tracing`].
#[derive(Clone)]
pub struct EntityTracer {
    sink: Arc<dyn SpanSink>,
    processor: Option<Arc<Processor>>,
    sampler: Arc<Sampler>,
}
impl EntityTracer {
    /// Sample every operation and send accepted spans to the exporter.
    #[must_use]
    pub fn new(sink: impl SpanSink + 'static) -> Self {
        Self {
            sink: Arc::new(sink),
            processor: None,
            sampler: Arc::new(|_, _| Sampling::new(Decision::Sample)),
        }
    }

    /// Select a policy once per operation using its full name and role.
    #[must_use]
    pub fn with_sampler(
        mut self,
        sampler: impl Fn(&str, SpanKind) -> Sampling + Send + Sync + 'static,
    ) -> Self {
        self.sampler = Arc::new(sampler);
        self
    }

    /// Observe all recorded operations, including record-only decisions.
    #[must_use]
    pub fn with_processor(mut self, processor: impl Fn(&Span) + Send + Sync + 'static) -> Self {
        self.processor = Some(Arc::new(processor));
        self
    }
}

struct Reservation {
    request_id: String,
    decision: Decision,
    span: Span,
}

/// A single completion boundary. Dropping it discards unpublished operations.
#[must_use]
pub struct EntityDelivery {
    token: String,
    max: usize,
    tracer: Option<EntityTracer>,
    operations: Vec<Reservation>,
}

impl EntityDelivery {
    pub(crate) fn reserve(
        tracer: Option<&EntityTracer>,
        id: &EntityId,
        batch: &EntityBatchRequest,
        routes: &[OperationInfo],
        token: &str,
        max: usize,
    ) -> Self {
        let Some(tracer) = tracer.filter(|_| !routes.is_empty()) else {
            return Self {
                token: token.into(),
                max,
                tracer: None,
                operations: Vec::new(),
            };
        };
        let start = now();
        let operations = batch
            .operations
            .iter()
            .zip(routes)
            .map(|(op, route)| {
                let (kind, verb) = if route.response_destination.is_none() {
                    (SpanKind::Consumer, "signal_entity")
                } else {
                    (SpanKind::Server, "call_entity")
                };
                let name = format!("entity:{}:{}", id.name(), op.operation);
                let Sampling {
                    decision,
                    state,
                    mut attributes,
                } = catch_unwind(AssertUnwindSafe(|| (tracer.sampler)(&name, kind)))
                    .unwrap_or_else(|_| Sampling::new(Decision::Drop));
                attributes.remove("durabletask.entity.error_message");
                attributes.extend([
                    (attribute::TYPE.into(), "entity".into()),
                    (attribute::NAME.into(), id.name().into()),
                    (attribute::INSTANCE_ID.into(), id.to_string()),
                    ("durabletask.task.operation".into(), verb.into()),
                    ("durabletask.entity.operation".into(), op.operation.clone()),
                ]);
                Reservation {
                    request_id: route.request_id.clone(),
                    decision,
                    span: Span {
                        instrumentation_scope: crate::go_tracing::SCOPE,
                        events: Vec::new(),
                        context: SpanContext::entity_root(decision == Decision::Sample, state),
                        name,
                        kind,
                        attributes,
                        parent: None,
                        status: SpanStatus::Unset,
                        start_unix_nanos: start,
                        end_unix_nanos: start,
                    },
                }
            })
            .collect();
        Self {
            token: token.into(),
            max,
            tracer: Some(tracer.clone()),
            operations,
        }
    }

    pub(crate) fn context(&self, index: usize, request_id: &str) -> Option<&SpanContext> {
        self.operations
            .get(index)
            .filter(|r| r.request_id == request_id)
            .map(|r| &r.span.context)
    }

    /// Submit the final bounded result exactly once. Only a successful callback
    /// confirms acceptance. A canceled future discards the reserved operations.
    ///
    /// # Errors
    /// Rejects a changed lease or oversized result before sending. Returns a
    /// transport error without attempting a second settlement.
    pub async fn submit<F: Future<Output = anyhow::Result<()>>>(
        self,
        result: EntityBatchResult,
        send: impl FnOnce(EntityBatchResult) -> F,
    ) -> anyhow::Result<()> {
        self.submit_stage(result, None, send).await
    }

    async fn submit_stage<F: Future<Output = anyhow::Result<()>>>(
        mut self,
        result: EntityBatchResult,
        stage: Option<&str>,
        send: impl FnOnce(EntityBatchResult) -> F,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            result.completion_token == self.token,
            "entity completion lease changed"
        );
        anyhow::ensure!(
            result.encoded_len() <= self.max,
            "entity completion exceeds worker limit"
        );
        let end = now();
        for (index, reservation) in self.operations.iter_mut().enumerate() {
            if reservation.decision != Decision::Drop {
                finish(&mut reservation.span, &result, index, end);
                if let Some(stage) = stage
                    && let SpanStatus::Error(message) = &mut reservation.span.status
                {
                    *message = format!("{stage} failed: {message}");
                    reservation
                        .span
                        .attributes
                        .insert("durabletask.entity.error_message".into(), message.clone());
                }
            }
        }
        send(result).await?;
        if let Some(tracer) = self.tracer {
            for Reservation { span, decision, .. } in self.operations {
                if decision == Decision::Drop {
                    continue;
                }
                if let Some(processor) = &tracer.processor {
                    let _ = catch_unwind(AssertUnwindSafe(|| processor(&span)));
                }
                if decision == Decision::Sample {
                    let _ = catch_unwind(AssertUnwindSafe(|| tracer.sink.export(&span)));
                }
            }
        }
        Ok(())
    }
}

fn finish(span: &mut Span, result: &EntityBatchResult, index: usize, end: u64) {
    let (start, stop, error) = if let Some(batch) = &result.failure_details {
        (None, None, Some(batch.error_message.as_str()))
    } else {
        match result
            .results
            .get(index)
            .and_then(|r| r.result_type.as_ref())
        {
            Some(Outcome::Success(s)) => (s.start_time_utc, s.end_time_utc, None),
            Some(Outcome::Failure(f)) => (
                f.start_time_utc,
                f.end_time_utc,
                Some(
                    f.failure_details
                        .as_ref()
                        .map_or("entity operation failed", |d| d.error_message.as_str()),
                ),
            ),
            None => (
                None,
                None,
                Some("entity executor returned an operation result without success or failure"),
            ),
        }
    };
    span.start_unix_nanos = start
        .as_ref()
        .and_then(unix_nanos)
        .unwrap_or(span.start_unix_nanos);
    span.end_unix_nanos = stop.as_ref().and_then(unix_nanos).unwrap_or(end);
    if let Some(message) = error {
        span.status = SpanStatus::Error(message.into());
        span.attributes
            .insert("durabletask.entity.error_message".into(), message.into());
    }
}

/// Return missing OTLP spans in request order. A missing role accepts any kind.
/// Collector exports may contain multiple consecutive JSON documents.
///
/// # Errors
/// Rejects malformed JSON, including a partial last document.
pub fn missing_spans(
    body: &str,
    trace_id: &str,
    expected: &[(&str, Option<SpanKind>)],
) -> serde_json::Result<Vec<String>> {
    let mut missing = expected.to_vec();
    for doc in serde_json::Deserializer::from_str(body).into_iter::<Value>() {
        visit(&doc?, trace_id, &mut missing);
    }
    Ok(missing
        .into_iter()
        .map(|(name, kind)| match kind {
            Some(kind) => format!("{name} ({})", kind_name(kind)),
            None => name.to_owned(),
        })
        .collect())
}

fn visit(value: &Value, trace_id: &str, missing: &mut Vec<(&str, Option<SpanKind>)>) {
    match value {
        Value::Object(fields) => {
            let id = ["traceId", "traceID", "trace_id"]
                .iter()
                .find_map(|key| fields.get(*key)?.as_str());
            if let Some(name) = fields.get("name").and_then(Value::as_str)
                && !name.is_empty()
                && !trace_id.is_empty()
                && id.is_some_and(|id| id.eq_ignore_ascii_case(trace_id))
            {
                let kind = fields.get("kind").and_then(parse_kind);
                missing
                    .retain(|(wanted, role)| *wanted != name || (role.is_some() && *role != kind));
            }
            for child in fields.values() {
                visit(child, trace_id, missing);
            }
        }
        Value::Array(entries) => {
            for child in entries {
                visit(child, trace_id, missing);
            }
        }
        _ => {}
    }
}

fn parse_kind(value: &Value) -> Option<SpanKind> {
    match (value.as_u64(), value.as_str()) {
        (Some(1), _) | (_, Some("SPAN_KIND_INTERNAL")) => Some(SpanKind::Internal),
        (Some(2), _) | (_, Some("SPAN_KIND_SERVER")) => Some(SpanKind::Server),
        (Some(3), _) | (_, Some("SPAN_KIND_CLIENT")) => Some(SpanKind::Client),
        (Some(4), _) | (_, Some("SPAN_KIND_PRODUCER")) => Some(SpanKind::Producer),
        (Some(5), _) | (_, Some("SPAN_KIND_CONSUMER")) => Some(SpanKind::Consumer),
        _ => None,
    }
}
fn kind_name(kind: SpanKind) -> &'static str {
    match kind {
        SpanKind::Internal => "internal",
        SpanKind::Client => "client",
        SpanKind::Server => "server",
        SpanKind::Producer => "producer",
        SpanKind::Consumer => "consumer",
    }
}

// Capture the workflow's replay flag at the send, before reading ahead for
// its confirmation. An unrelated receipt can change the flag during that read.
use crate::wire::{
    OrchestratorRequest, OrchestratorResponse, history_event::EventType as Event,
    orchestrator_action::OrchestratorActionType as Action,
    send_entity_message_action::EntityMessageType as MessageType,
};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
};

tokio::task_local! {
    static SENDS: RefCell<HashMap<i32,bool>>;
    static RELEASED: std::cell::Cell<bool>;
}

// A newly admitted resume releases receipts from earlier history. Only
// decisions made after this transition belong to the resumed turn.
pub(crate) fn released() {
    let _ = RELEASED.try_with(|seen| seen.set(true));
}

pub(crate) fn replayed(replaying: bool) -> bool {
    replaying && !RELEASED.try_with(std::cell::Cell::get).unwrap_or(false)
}

pub(crate) fn sent(id: i32, replaying: bool) {
    let _ = SENDS.try_with(|s| s.borrow_mut().insert(id, replaying));
}

pub(crate) fn observe<T>(run: impl FnOnce() -> T) -> (T, HashMap<i32, bool>) {
    SENDS.sync_scope(RefCell::default(), || {
        let output = RELEASED.sync_scope(std::cell::Cell::new(false), run);
        (output, SENDS.with(|s| s.take()))
    })
}

struct EntityEffect<'a> {
    target: &'a str,
    operation: &'a str,
    scheduled: Option<prost_types::Timestamp>,
    id: i32,
}

impl EntityEffect<'_> {
    fn span(
        &self,
        parent: &SpanContext,
        instance: &str,
        kind: SpanKind,
        start: u64,
        end: u64,
        status: SpanStatus,
    ) -> Option<Span> {
        let target = self.target.parse::<EntityId>().ok()?;
        let verb = if kind == SpanKind::Producer {
            "signal_entity"
        } else {
            "call_entity"
        };
        let mut attributes = BTreeMap::from([
            (attribute::TYPE.into(), "entity".into()),
            (attribute::INSTANCE_ID.into(), instance.into()),
            (attribute::TASK_ID.into(), self.id.to_string()),
            (attribute::EVENT_TARGET.into(), target.to_string()),
            ("durabletask.task.operation".into(), verb.into()),
            ("durabletask.entity.operation".into(), self.operation.into()),
        ]);
        if let Some(at) = self.scheduled
            && let Ok(ns) = u32::try_from(at.nanos)
            && ns < 1_000_000_000
            && let Some(time) = chrono::DateTime::from_timestamp(at.seconds, ns)
        {
            let base = time.format("%Y-%m-%dT%H:%M:%S");
            let fraction = if ns == 0 {
                String::new()
            } else {
                format!(".{ns:09}").trim_end_matches('0').to_owned()
            };
            attributes.insert(
                "durabletask.task.scheduled_time".into(),
                format!("{base}{fraction}Z"),
            );
        }
        Some(Span {
            name: format!("entity:{}:{}", target.name(), self.operation),
            context: parent.child(),
            parent: Some(parent.clone()),
            kind,
            attributes,
            start_unix_nanos: start,
            end_unix_nanos: end,
            status,
            instrumentation_scope: crate::go_tracing::SCOPE,
            events: Vec::new(),
        })
    }
}

fn signal_span(
    signal: &crate::wire::EntityOperationSignaledEvent,
    id: i32,
    parent: &SpanContext,
    instance: &str,
    at: u64,
) -> Option<Span> {
    EntityEffect {
        target: signal.target_instance_id.as_deref()?,
        operation: &signal.operation,
        scheduled: signal.scheduled_time,
        id,
    }
    .span(
        parent,
        instance,
        SpanKind::Producer,
        at,
        at,
        SpanStatus::Unset,
    )
}

/// Only admitted records participate. A past completion consumes the matching
/// request too, so a repeated completion cannot open a second client span.
#[derive(Default)]
pub(crate) struct ReplayTrace {
    completed: Vec<Span>,
    confirmations: BTreeMap<i32, Span>,
}
impl ReplayTrace {
    pub(crate) fn read(request: &OrchestratorRequest, parent: Option<&SpanContext>) -> Self {
        let mut trace = Self::default();
        let Some(parent) = parent.filter(|p| p.is_sampled()) else {
            return trace;
        };
        let mut calls = HashMap::new();
        let instance = &request.instance_id;
        for (i, record) in request
            .past_events
            .iter()
            .chain(&request.new_events)
            .enumerate()
        {
            let fresh = i >= request.past_events.len();
            let at = record.timestamp.as_ref().and_then(unix_nanos);
            let (id, status) = match &record.event_type {
                Some(Event::EntityOperationCalled(call)) => {
                    calls.insert(&call.request_id, (record.event_id, call, at));
                    continue;
                }
                Some(Event::EntityOperationCompleted(c)) => (&c.request_id, SpanStatus::Unset),
                Some(Event::EntityOperationFailed(f)) => (
                    &f.request_id,
                    SpanStatus::Error(
                        f.failure_details
                            .as_ref()
                            .map_or("entity failed", |d| &d.error_message)
                            .to_owned(),
                    ),
                ),
                Some(Event::EntityOperationSignaled(s)) if fresh => {
                    if let Some(span) =
                        signal_span(s, record.event_id, parent, instance, at.unwrap_or_else(now))
                    {
                        trace.confirmations.insert(record.event_id, span);
                    }
                    continue;
                }
                Some(Event::EventSent(s)) if fresh => {
                    let at = at.unwrap_or_else(now);
                    trace.confirmations.insert(
                        record.event_id,
                        Span {
                            name: crate::tracing::span_name("orchestration_event", &s.name, None),
                            parent: Some(parent.clone()),
                            context: parent.child(),
                            kind: SpanKind::Producer,
                            attributes: BTreeMap::from([
                                (attribute::TYPE.into(), "event".into()),
                                (attribute::NAME.into(), s.name.clone()),
                                (attribute::INSTANCE_ID.into(), instance.clone()),
                                (attribute::EVENT_TARGET.into(), s.instance_id.clone()),
                            ]),
                            start_unix_nanos: at,
                            end_unix_nanos: at,
                            status: SpanStatus::Unset,
                            instrumentation_scope: crate::go_tracing::SCOPE,
                            events: Vec::new(),
                        },
                    );
                    continue;
                }
                _ => continue,
            };
            if let Some((id, call, start)) = calls.remove(id)
                && fresh
                && let Some(target) = call.target_instance_id.as_deref()
            {
                let end = at.unwrap_or_else(now);
                let effect = EntityEffect {
                    target,
                    operation: &call.operation,
                    scheduled: call.scheduled_time,
                    id,
                };
                trace.completed.extend(effect.span(
                    parent,
                    instance,
                    SpanKind::Client,
                    start.unwrap_or(end),
                    end,
                    status,
                ));
            }
        }
        trace
    }

    pub(crate) fn attach(
        mut self,
        turn: &mut crate::tracing::Turn,
        response: &OrchestratorResponse,
        parent: Option<&SpanContext>,
        sends: HashMap<i32, bool>,
        prepared: u64,
    ) {
        let Some(parent) = parent.filter(|p| p.is_sampled()) else {
            return;
        };
        turn.finished.append(&mut self.completed);
        let mut emitted = HashSet::new();
        for action in &response.actions {
            let replayed = sends.get(&action.id) == Some(&true);
            if replayed {
                turn.replayed_sends.insert(action.id);
                continue;
            }
            match &action.orchestrator_action_type {
                Some(Action::SendEntityMessage(m)) => {
                    if let Some(MessageType::EntityOperationSignaled(signal)) =
                        &m.entity_message_type
                        && emitted.insert(action.id)
                    {
                        turn.finished.extend(signal_span(
                            signal,
                            action.id,
                            parent,
                            &response.instance_id,
                            prepared,
                        ));
                    }
                }
                Some(Action::SendEvent(_)) => {
                    emitted.insert(action.id);
                }
                _ => {}
            }
        }
        // An accepted confirmation can consume a newly issued action before
        // it ever appears in the response. Require the matching replay hook.
        for (id, span) in self.confirmations {
            if sends.get(&id) == Some(&false) && emitted.insert(id) {
                turn.finished.push(span);
            }
        }
    }
}

impl EntityTracer {
    /// Process an entity-only V2 lease using the SDK's payload codec. Validate
    /// its route before fetching input. Only a confirmed completion publishes
    /// operation spans. The callbacks perform a single settlement attempt.
    ///
    /// # Errors
    /// Pre-send failures and explicit invalid-argument rejections abandon the
    /// entity lease. Ambiguous transport failures leave settlement to DTS.
    /// Rejects non-V2 deliveries without touching their leases.
    pub async fn dispatch_payload<S: crate::payload::AsyncPayloadStore>(
        &self,
        registry: Arc<crate::entity_dispatch::EntityRegistry>,
        codec: &crate::payload::PayloadCodec<'_, S>,
        item: crate::wire::WorkItem,
        max: usize,
        send: impl AsyncFnOnce(EntityBatchResult) -> Result<(), tonic::Status>,
        abandon: impl AsyncFnOnce(String) -> Result<(), tonic::Status>,
    ) -> anyhow::Result<()> {
        let token = item.completion_token;
        anyhow::ensure!(!token.is_empty(), "missing entity completion token");
        let Some(crate::wire::work_item::Request::EntityRequestV2(request)) = item.request else {
            anyhow::bail!("expected a V2 entity work item");
        };
        let prepared = async {
            let (batch, routes) = request.into_batch()?;
            let id = batch.instance_id.parse::<EntityId>()?;
            anyhow::ensure!(
                crate::worker::exact(id.name()) && registry.names().any(|name| name == id.name()),
                "unregistered entity delivery"
            );
            let delivery = Arc::new(EntityDelivery::reserve(
                Some(self),
                &id,
                &batch,
                &routes,
                &token,
                max,
            ));
            let mut executed = false;
            let result = codec
                .entity_response(batch, routes, token.clone(), max, async |batch, routes| {
                    executed = true;
                    let delivery = Arc::clone(&delivery);
                    let lease = token.clone();
                    tokio::task::spawn_blocking(move || {
                        registry.execute_batch_traced(batch, routes, lease, Some(&delivery))
                    })
                    .await?
                })
                .await?;
            let delivery = Arc::into_inner(delivery)
                .ok_or_else(|| anyhow::anyhow!("entity executor still active"))?;
            // Only annotate the local record. Keep the codec's redacted
            // diagnostic and its bounded completion unchanged on the wire.
            let stage = result
                .failure_details
                .as_ref()
                .filter(|d| d.error_type == "PayloadError")
                .map(|_| if executed { "externalize" } else { "hydrate" });
            Ok::<_, anyhow::Error>((delivery, result, stage))
        }
        .await;
        let (delivery, result, stage) = match prepared {
            Ok(value) => value,
            Err(error) => {
                abandon(token).await?;
                return Err(error);
            }
        };
        let settled = delivery
            .submit_stage(result, stage, |response| async move {
                send(response).await?;
                Ok(())
            })
            .await;
        if let Err(error) = &settled
            && error
                .downcast_ref::<tonic::Status>()
                .is_some_and(|s| s.code() == tonic::Code::InvalidArgument)
        {
            abandon(token).await?;
        }
        settled
    }
}
