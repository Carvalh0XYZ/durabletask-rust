//! Span propagation and lifecycle records from durabletask-python's internal/tracing.py.
//!
//! The SDK depends on no tracing backend. A [`SpanSink`] receives finished spans
//! and can forward them to any exporter. Contexts use the W3C traceparent format.
//!
//! # Examples
//!
//! ```
//! use durabletask::tracing::{Span, SpanContext, SpanOptions, Tracer};
//! use std::sync::{Arc, Mutex};
//!
//! let names = Arc::new(Mutex::new(Vec::new()));
//! let sink = Arc::clone(&names);
//! let tracer = Tracer::new(move |span: &Span| sink.lock().unwrap().push(span.name.clone()));
//! let parent: SpanContext = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".parse()?;
//! let mut options = SpanOptions::new("import");
//! options.parent = Some(parent.clone());
//! let inherited = tracer.in_span(options, |_| SpanContext::current()).unwrap();
//! assert_eq!(inherited.trace_id(), parent.trace_id());
//! assert_eq!(*names.lock().unwrap(), ["import"]);
//! # Ok::<(), durabletask::tracing::InvalidTraceParent>(())
//! ```

use crate::{
    Workflow,
    retry_policy::RetryTarget,
    rollover::RolloverProtocol,
    wire::{
        CreateInstanceRequest, OrchestrationStatus, OrchestrationTraceContext, OrchestratorRequest,
        OrchestratorResponse, TaskFailureDetails, TraceContext, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::Result;
use chrono::DateTime;
use prost_types::Timestamp;
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    str::FromStr,
    sync::Arc,
    time::SystemTime,
};
use uuid::Uuid;

const NANOS: u64 = 1_000_000_000;
const SAMPLED: u8 = 1;

/// Attribute keys shared with the .NET and Python SDKs.
pub mod attribute {
    /// Kind of work: `orchestration`, `activity`, `timer` or `event`.
    pub const TYPE: &str = "durabletask.type";
    /// Orchestration, activity or event name.
    pub const NAME: &str = "durabletask.task.name";
    /// Requested version, when present.
    pub const VERSION: &str = "durabletask.task.version";
    /// Instance that owns the work.
    pub const INSTANCE_ID: &str = "durabletask.task.instance_id";
    /// Terminal status of an orchestration span.
    pub const STATUS: &str = "durabletask.task.status";
    /// History ID of an activity, child or timer.
    pub const TASK_ID: &str = "durabletask.task.task_id";
    /// Instance that receives an event.
    pub const EVENT_TARGET: &str = "durabletask.event.target_instance_id";
    /// Timer deadline in ISO 8601 format.
    pub const FIRE_AT: &str = "durabletask.fire_at";
}

tokio::task_local! {
    static CURRENT: SpanContext;
}

/// The text is not a valid W3C traceparent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidTraceParent;

impl fmt::Display for InvalidTraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid W3C traceparent")
    }
}

impl std::error::Error for InvalidTraceParent {}

/// Identity of one span, with nonzero trace and span IDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpanContext {
    trace_id: u128,
    span_id: u64,
    flags: u8,
    remote: bool,
    state: Option<String>,
}

impl SpanContext {
    pub(crate) fn entity_root(sampled: bool, state: Option<String>) -> Self {
        Self {
            flags: if sampled { SAMPLED } else { 0 },
            state: state.filter(|s| !s.is_empty()),
            ..Self::root()
        }
    }

    fn root() -> Self {
        Self {
            remote: false,
            trace_id: Uuid::new_v4().as_u128(),
            span_id: new_span_id(0),
            flags: SAMPLED,
            state: None,
        }
    }

    /// Derive a new span in the same trace. Keeps the flags and trace state.
    #[must_use]
    pub fn child(&self) -> Self {
        Self {
            remote: false,
            span_id: new_span_id(self.span_id),
            ..self.clone()
        }
    }

    /// Replace the span ID with 16 lowercase hexadecimal digits.
    #[must_use]
    pub fn with_span_id(&self, id: &str) -> Option<Self> {
        let span_id = u64::try_from(hex(id, 16)?).ok().filter(|id| *id != 0)?;
        Some(Self {
            span_id,
            ..self.clone()
        })
    }

    /// Whether the context represents an orchestration owned by the scheduler.
    #[must_use]
    pub fn is_remote(&self) -> bool {
        self.remote
    }

    pub(crate) fn reserved(
        trace_id: u128,
        span_id: u64,
        sampled: bool,
        state: Option<String>,
    ) -> Self {
        Self {
            trace_id,
            span_id,
            flags: u8::from(sampled),
            state,
            remote: true,
        }
    }

    pub(crate) fn into_remote(mut self) -> Self {
        self.remote = true;
        self
    }

    /// Return the trace ID.
    #[must_use]
    pub fn trace_id(&self) -> u128 {
        self.trace_id
    }

    /// Return the span ID.
    #[must_use]
    pub fn span_id(&self) -> u64 {
        self.span_id
    }

    /// Return the W3C trace flags.
    #[must_use]
    pub fn flags(&self) -> u8 {
        self.flags
    }

    /// Return the vendor trace state.
    #[must_use]
    pub fn trace_state(&self) -> Option<&str> {
        self.state.as_deref()
    }

    /// Return whether the trace is recorded.
    #[must_use]
    pub fn is_sampled(&self) -> bool {
        self.flags & SAMPLED != 0
    }

    /// Return the context of the innermost scope on this task.
    #[must_use]
    pub fn current() -> Option<Self> {
        CURRENT.try_with(Clone::clone).ok()
    }

    /// Make this context current while a synchronous call runs.
    pub fn scope<T>(&self, call: impl FnOnce() -> T) -> T {
        CURRENT.sync_scope(self.clone(), call)
    }

    /// Make this context current while a future runs. Spawned tasks do not inherit it.
    pub async fn scope_async<F: Future>(self, future: F) -> F::Output {
        CURRENT.scope(self, future).await
    }
}

// The halves of a version 4 UUID fix different bits, so their XOR is uniform.
fn new_span_id(parent: u64) -> u64 {
    loop {
        let (high, low) = Uuid::new_v4().as_u64_pair();
        let id = high ^ low;
        if id != 0 && id != parent {
            return id;
        }
    }
}

fn hex(text: &str, digits: usize) -> Option<u128> {
    let valid =
        text.len() == digits && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    valid.then(|| u128::from_str_radix(text, 16).ok()).flatten()
}

fn parse(text: &str) -> Option<SpanContext> {
    let mut fields = text.split('-');
    let version = hex(fields.next()?, 2)?;
    let trace_id = hex(fields.next()?, 32)?;
    let span_id = u64::try_from(hex(fields.next()?, 16)?).ok()?;
    let flags = u8::try_from(hex(fields.next()?, 2)?).ok()?;
    // Later versions can append fields. Version 255 is forbidden.
    let malformed = version == 255 || (version == 0 && fields.next().is_some());
    (!malformed && trace_id != 0 && span_id != 0).then_some(SpanContext {
        trace_id,
        span_id,
        flags,
        remote: false,
        state: None,
    })
}

impl FromStr for SpanContext {
    type Err = InvalidTraceParent;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse(text).ok_or(InvalidTraceParent)
    }
}

/// Formats the W3C traceparent. The trace state travels separately.
impl fmt::Display for SpanContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "00-{:032x}-{:016x}-{:02x}",
            self.trace_id, self.span_id, self.flags
        )
    }
}

impl TryFrom<&TraceContext> for SpanContext {
    type Error = InvalidTraceParent;

    fn try_from(value: &TraceContext) -> Result<Self, Self::Error> {
        let mut context: Self = value.trace_parent.parse()?;
        context.state = value.trace_state.clone().filter(|state| !state.is_empty());
        Ok(context)
    }
}

impl From<&SpanContext> for TraceContext {
    #[expect(deprecated, reason = "older services and SDKs still read spanID")]
    fn from(value: &SpanContext) -> Self {
        Self {
            trace_parent: value.to_string(),
            span_id: format!("{:016x}", value.span_id),
            trace_state: value.state.clone(),
        }
    }
}

/// Role of a span in a distributed call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpanKind {
    /// Work inside one process.
    #[default]
    Internal,
    /// A caller that waits for remote work.
    Client,
    /// The remote side of a call.
    Server,
    /// The origin of a message that is handled later.
    Producer,
    /// The receiver of an asynchronous message.
    Consumer,
}

/// Outcome of a span.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SpanStatus {
    /// No error was reported.
    #[default]
    Unset,
    /// The work failed with this message.
    Error(String),
}

/// An event recorded while the span was active.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpanEvent {
    /// Semantic event name.
    pub name: &'static str,
    /// Public diagnostic, subject to the same redaction as span status.
    pub message: String,
    /// Observation time in nanoseconds since the Unix epoch.
    pub unix_nanos: u64,
}

/// A finished span.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Span {
    /// Instrumentation library that emitted this span.
    pub instrumentation_scope: &'static str,
    /// Events in recording order.
    pub events: Vec<SpanEvent>,
    /// Display name.
    pub name: String,
    /// Identity of this span.
    pub context: SpanContext,
    /// Identity of the parent. Absent for a root span.
    pub parent: Option<SpanContext>,
    /// Role in the call.
    pub kind: SpanKind,
    /// Descriptive values keyed by [`attribute`] constants or caller keys.
    pub attributes: BTreeMap<String, String>,
    /// Start in nanoseconds since the Unix epoch.
    pub start_unix_nanos: u64,
    /// End in nanoseconds since the Unix epoch.
    pub end_unix_nanos: u64,
    /// Outcome.
    pub status: SpanStatus,
}

/// Receiver of finished, sampled spans.
///
/// Calls run on the worker or client task. Queue the span and return promptly.
/// Redelivered work can export the same span IDs again.
pub trait SpanSink: Send + Sync {
    /// Accept one finished span.
    fn export(&self, span: &Span);
}

impl<F: Fn(&Span) + Send + Sync> SpanSink for F {
    fn export(&self, span: &Span) {
        self(span);
    }
}

// Telemetry must never alter a decision or an acknowledgement.
fn deliver(sink: &dyn SpanSink, span: &Span) {
    if span.context.is_sampled() {
        // The application owns panic reporting. Do not print telemetry or payloads.
        let _ = catch_unwind(AssertUnwindSafe(|| sink.export(span)));
    }
}

/// Settings for a new span.
#[derive(Clone, Debug, Default)]
pub struct SpanOptions {
    /// Display name.
    pub name: String,
    /// Role in the call.
    pub kind: SpanKind,
    /// Explicit parent. The current context applies when absent.
    pub parent: Option<SpanContext>,
    /// Descriptive values.
    pub attributes: BTreeMap<String, String>,
}

impl SpanOptions {
    /// Describe an internal span under the current context.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Default::default()
        }
    }
}

/// A running span that is exported on drop.
#[must_use = "dropping the span ends it"]
pub struct ActiveSpan {
    span: Span,
    sink: Arc<dyn SpanSink>,
}

impl ActiveSpan {
    /// Return the identity to propagate to children.
    pub fn context(&self) -> &SpanContext {
        &self.span.context
    }

    /// Mark the span as failed. The message is exported without redaction.
    pub fn fail(&mut self, error: impl fmt::Display) {
        let message = error.to_string();
        self.span.events.push(SpanEvent {
            name: "exception",
            message: message.clone(),
            unix_nanos: now(),
        });
        self.span.status = SpanStatus::Error(message);
    }
}

impl Drop for ActiveSpan {
    fn drop(&mut self) {
        self.span.end_unix_nanos = now();
        deliver(&*self.sink, &self.span);
    }
}

/// Build `type:name`, with an `@(version)` suffix for a nonempty version.
#[must_use]
pub fn span_name(kind: &str, name: &str, version: Option<&str>) -> String {
    match version.filter(|v| !v.is_empty()) {
        Some(version) => format!("{kind}:{name}@({version})"),
        None => format!("{kind}:{name}"),
    }
}

/// Build the span name of a timer in the named orchestration.
#[must_use]
pub fn timer_span_name(orchestration: &str) -> String {
    format!("orchestration:{orchestration}:timer")
}

/// Build the state that keeps one orchestration span across turns.
///
/// Returns `None` without a start time.
#[must_use]
pub fn orchestration_trace_context(
    start_unix_nanos: Option<u64>,
    span: Option<&SpanContext>,
) -> Option<OrchestrationTraceContext> {
    let start = start_unix_nanos?;
    Some(OrchestrationTraceContext {
        span_id: span.map(|span| format!("{:016x}", span.span_id)),
        span_start_time: Some(Timestamp {
            // Both values fit after division by one billion.
            seconds: (start / NANOS) as i64,
            nanos: (start % NANOS) as i32,
        }),
    })
}

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())
        .unwrap_or_default()
}

// Treat a time before the epoch or beyond the range as absent.
pub(crate) fn unix_nanos(time: &Timestamp) -> Option<u64> {
    if !(0..1_000_000_000).contains(&time.nanos) {
        return None;
    }
    u64::try_from(time.seconds)
        .ok()?
        .checked_mul(NANOS)?
        .checked_add(u64::try_from(time.nanos).ok()?)
}

fn attributes<const N: usize>(values: [(&str, &str); N]) -> BTreeMap<String, String> {
    values
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn versioned(
    mut values: BTreeMap<String, String>,
    version: Option<&str>,
) -> BTreeMap<String, String> {
    if let Some(version) = version.filter(|v| !v.is_empty()) {
        values.insert(attribute::VERSION.into(), version.into());
    }
    values
}

fn child_or_root(parent: Option<&SpanContext>) -> SpanContext {
    parent.map_or_else(SpanContext::root, SpanContext::child)
}

/// A completed orchestration execution.
#[derive(Clone, Copy, Debug, Default)]
pub struct OrchestrationSpan<'a> {
    /// Orchestration name.
    pub name: &'a str,
    /// Instance ID.
    pub instance_id: &'a str,
    /// Version, when it must appear in the span name.
    pub version: Option<&'a str>,
    /// Start of the first turn. The current time applies when absent.
    pub start_unix_nanos: Option<u64>,
    /// Failure message. Absent for a completed orchestration.
    pub failure: Option<&'a str>,
    /// Span that requested the orchestration.
    pub parent: Option<&'a SpanContext>,
    /// Identity already given to the children. A new one applies when absent.
    pub context: Option<&'a SpanContext>,
}

/// A finished activity or child call, reconstructed from history.
#[derive(Clone, Copy, Debug)]
pub struct ClientSpan<'a> {
    /// Whether the call started an activity or a child orchestration.
    pub target: RetryTarget,
    /// Activity or orchestration name.
    pub name: &'a str,
    /// Calling instance for an activity, or the child instance.
    pub instance_id: &'a str,
    /// Action ID of the call.
    pub task_id: i32,
    /// Requested version.
    pub version: Option<&'a str>,
    /// Identity sent with the scheduled work.
    pub context: &'a TraceContext,
    /// Span of the calling orchestration.
    pub parent: Option<&'a SpanContext>,
    /// Time of the scheduling record.
    pub start_unix_nanos: Option<u64>,
    /// Time of the completion record.
    pub end_unix_nanos: Option<u64>,
    /// Failure message.
    pub error: Option<&'a str>,
}

impl ClientSpan<'_> {
    fn build(&self) -> Option<Span> {
        let context = SpanContext::try_from(self.context).ok()?;
        let kind = match self.target {
            RetryTarget::Activity => "activity",
            RetryTarget::SubOrchestration => "orchestration",
        };
        let values = attributes([
            (attribute::TYPE, kind),
            (attribute::NAME, self.name),
            (attribute::INSTANCE_ID, self.instance_id),
            (attribute::TASK_ID, &self.task_id.to_string()),
        ]);
        Some(Span {
            instrumentation_scope: "durabletask",
            events: Vec::new(),
            name: span_name(kind, self.name, self.version),
            context,
            parent: self.parent.cloned(),
            kind: SpanKind::Client,
            attributes: versioned(values, self.version),
            start_unix_nanos: self.start_unix_nanos.unwrap_or_else(now),
            end_unix_nanos: self.end_unix_nanos.unwrap_or_else(now),
            status: self
                .error
                .map_or(SpanStatus::Unset, |e| SpanStatus::Error(e.into())),
        })
    }
}

/// A fired timer.
#[derive(Clone, Copy, Debug)]
pub struct TimerSpan<'a> {
    /// Name of the waiting orchestration.
    pub orchestration: &'a str,
    /// Waiting instance.
    pub instance_id: &'a str,
    /// Action ID of the timer.
    pub timer_id: i32,
    /// Timer deadline.
    pub fire_at: Timestamp,
    /// Time of the creation record. The current time applies when absent.
    pub start_unix_nanos: Option<u64>,
    /// Span of the waiting orchestration.
    pub parent: Option<&'a SpanContext>,
}

impl TimerSpan<'_> {
    fn build(&self) -> Span {
        let mut values = attributes([
            (attribute::TYPE, "timer"),
            (attribute::NAME, self.orchestration),
            (attribute::INSTANCE_ID, self.instance_id),
            (attribute::TASK_ID, &self.timer_id.to_string()),
        ]);
        if let Ok(nanos) = u32::try_from(self.fire_at.nanos)
            && nanos < 1_000_000_000
            && let Some(time) = DateTime::from_timestamp(self.fire_at.seconds, nanos)
        {
            let precision = if nanos < 1_000 {
                chrono::SecondsFormat::Secs
            } else {
                chrono::SecondsFormat::Micros
            };
            values.insert(
                attribute::FIRE_AT.into(),
                time.to_rfc3339_opts(precision, false),
            );
        }
        let end = now();
        Span {
            instrumentation_scope: "durabletask",
            events: Vec::new(),
            name: timer_span_name(self.orchestration),
            context: child_or_root(self.parent),
            parent: self.parent.cloned(),
            kind: SpanKind::Internal,
            attributes: values,
            start_unix_nanos: self.start_unix_nanos.unwrap_or(end),
            end_unix_nanos: end,
            status: SpanStatus::Unset,
        }
    }
}

#[derive(Clone, Default)]
enum Mode {
    #[default]
    Disabled,
    Propagate,
    Emit(Arc<dyn SpanSink>),
}

pub(crate) type ActivityIds = dyn Fn(u128) -> u64 + Send + Sync;

/// Tracing policy of a client and its worker.
///
/// The default is disabled. It reads and writes no trace metadata.
#[derive(Clone, Default)]
pub struct Tracer(Mode);

impl fmt::Debug for Tracer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            Mode::Disabled => "Tracer(disabled)",
            Mode::Propagate => "Tracer(propagate only)",
            Mode::Emit(_) => "Tracer(emit)",
        })
    }
}

impl Tracer {
    /// Propagate contexts and export lifecycle spans to a sink.
    #[must_use]
    pub fn new(sink: impl SpanSink + 'static) -> Self {
        Self(Mode::Emit(Arc::new(sink)))
    }

    /// Propagate caller contexts without exporting lifecycle spans.
    #[must_use]
    pub fn propagate_only() -> Self {
        Self(Mode::Propagate)
    }

    /// Ignore all trace metadata.
    #[must_use]
    pub fn disabled() -> Self {
        Self::default()
    }

    fn is_disabled(&self) -> bool {
        matches!(self.0, Mode::Disabled)
    }

    fn emits(&self) -> bool {
        matches!(self.0, Mode::Emit(_))
    }

    /// Return the current context in wire format.
    #[must_use]
    pub fn current_trace_context(&self) -> Option<TraceContext> {
        if self.is_disabled() {
            return None;
        }
        SpanContext::current().as_ref().map(TraceContext::from)
    }

    /// Decode an inbound context. Returns `None` for an invalid one.
    #[must_use]
    pub fn extract(&self, context: Option<&TraceContext>) -> Option<SpanContext> {
        if self.is_disabled() {
            return None;
        }
        SpanContext::try_from(context?).ok()
    }

    /// Reserve an identity for a call that is exported when it completes.
    ///
    /// Returns `None` when this tracer exports no spans or the parent is invalid.
    #[must_use]
    pub fn client_trace_context(&self, parent: Option<&TraceContext>) -> Option<TraceContext> {
        if !self.emits() {
            return None;
        }
        crate::delivery_tracing::action_trace_context(parent)
            .ok()
            .flatten()
    }

    /// Rebuild the identity of a span that an earlier turn reserved.
    ///
    /// Returns `None` when this tracer exports no spans or either value is invalid.
    #[must_use]
    pub fn reconstruct(&self, parent: &TraceContext, span_id: &str) -> Option<TraceContext> {
        if !self.emits() {
            return None;
        }
        Some((&self.extract(Some(parent))?.with_span_id(span_id)?).into())
    }

    /// Start a span. Returns `None` when this tracer exports no spans.
    pub fn start(&self, options: SpanOptions) -> Option<ActiveSpan> {
        let Mode::Emit(sink) = &self.0 else {
            return None;
        };
        let parent = options.parent.or_else(SpanContext::current);
        let start = now();
        Some(ActiveSpan {
            span: Span {
                instrumentation_scope: "durabletask",
                events: Vec::new(),
                name: options.name,
                context: child_or_root(parent.as_ref()),
                parent,
                kind: options.kind,
                attributes: options.attributes,
                start_unix_nanos: start,
                end_unix_nanos: start,
                status: SpanStatus::Unset,
            },
            sink: Arc::clone(sink),
        })
    }

    /// Run a call inside a span. Without a span, the call sees the explicit parent.
    pub fn in_span<T>(
        &self,
        options: SpanOptions,
        call: impl FnOnce(Option<&mut ActiveSpan>) -> T,
    ) -> T {
        self.in_span_with_id(options, None, call)
    }

    fn in_span_with_id<T>(
        &self,
        options: SpanOptions,
        ids: Option<&ActivityIds>,
        call: impl FnOnce(Option<&mut ActiveSpan>) -> T,
    ) -> T {
        let inbound = options.parent.clone().filter(|_| !self.is_disabled());
        match self.start(options) {
            Some(mut span) => {
                // Install the chosen identity before entering application code.
                // Never give a child its parent's ID, even for a faulty generator.
                if let Some(generate) = ids
                    && let Ok(id) =
                        catch_unwind(AssertUnwindSafe(|| generate(span.context().trace_id())))
                    && id != 0
                    && span.span.parent.as_ref().is_none_or(|p| p.span_id() != id)
                {
                    span.span.context.span_id = id;
                }
                let context = span.context().clone();
                context.scope(|| call(Some(&mut span)))
            }
            None => match inbound {
                Some(context) => context.scope(|| call(None)),
                None => call(None),
            },
        }
    }

    /// Start the producer span of an orchestration request.
    pub fn start_orchestration(
        &self,
        name: &str,
        instance_id: &str,
        version: Option<&str>,
        parent: Option<SpanContext>,
    ) -> Option<ActiveSpan> {
        if !self.emits() {
            return None;
        }
        let values = attributes([
            (attribute::TYPE, "orchestration"),
            (attribute::NAME, name),
            (attribute::INSTANCE_ID, instance_id),
        ]);
        self.start(SpanOptions {
            name: span_name("create_orchestration", name, version),
            kind: SpanKind::Producer,
            parent,
            attributes: versioned(values, version),
        })
    }

    /// Start the producer span of a client event.
    pub fn start_event(&self, name: &str, target: &str) -> Option<ActiveSpan> {
        if !self.emits() {
            return None;
        }
        self.start(SpanOptions {
            name: span_name("orchestration_event", name, None),
            kind: SpanKind::Producer,
            parent: None,
            attributes: attributes([
                (attribute::TYPE, "event"),
                (attribute::NAME, name),
                (attribute::EVENT_TARGET, target),
            ]),
        })
    }

    /// Prepare a start request for transport. Keep the returned span until the RPC ends.
    /// A valid explicit wire parent takes precedence over the current task context.
    pub fn trace_request(&self, request: &mut CreateInstanceRequest) -> Option<ActiveSpan> {
        let parent = self.extract(request.parent_trace_context.as_ref());
        let span = self.start_orchestration(
            &request.name,
            &request.instance_id,
            request.version.as_deref(),
            parent,
        );
        if let Some(span) = &span {
            request.parent_trace_context = Some(span.context().into());
        } else if request.parent_trace_context.is_none() {
            request.parent_trace_context = self.current_trace_context();
        }
        span
    }

    /// Run an RPC under its producer span and record a returned error.
    ///
    /// # Errors
    /// Returns the original RPC error, including request preparation failures.
    pub async fn rpc<T>(
        span: Option<ActiveSpan>,
        call: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(mut span) = span else {
            return call.await;
        };
        let result = span.context().clone().scope_async(call).await;
        if let Err(error) = &result {
            span.fail(error);
        }
        result
    }

    /// Run activity code inside its server span and record its failure.
    ///
    /// # Errors
    /// Returns the error of the activity unchanged.
    pub fn activity<T>(
        &self,
        instance_id: &str,
        task_id: i32,
        name: &str,
        parent: Option<&TraceContext>,
        call: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.activity_with_ids(instance_id, task_id, name, parent, None, |_| call())
    }

    pub(crate) fn activity_with_ids<T>(
        &self,
        instance_id: &str,
        task_id: i32,
        name: &str,
        parent: Option<&TraceContext>,
        ids: Option<&ActivityIds>,
        call: impl FnOnce(Option<&mut ActiveSpan>) -> Result<T>,
    ) -> Result<T> {
        if self.is_disabled() {
            return call(None);
        }
        let options = SpanOptions {
            name: span_name("activity", name, None),
            kind: SpanKind::Server,
            parent: self.extract(parent),
            attributes: attributes([
                (attribute::TYPE, "activity"),
                (attribute::NAME, name),
                (attribute::INSTANCE_ID, instance_id),
                (attribute::TASK_ID, &task_id.to_string()),
            ]),
        };
        self.in_span_with_id(options, ids, |mut span| {
            let result = call(span.as_deref_mut());
            if let Err(error) = &result {
                crate::delivery_tracing::set_span_error(span, error);
            }
            result
        })
    }

    fn record(&self, build: impl FnOnce() -> Option<Span>) {
        if let Mode::Emit(sink) = &self.0
            && let Some(span) = build()
        {
            deliver(&**sink, &span);
        }
    }

    /// Export a finished orchestration.
    pub fn record_orchestration(&self, end: &OrchestrationSpan<'_>) {
        self.finish_orchestration(end, false)
    }

    fn finish_orchestration(&self, end: &OrchestrationSpan<'_>, record_only: bool) {
        let Mode::Emit(sink) = &self.0 else { return };
        let ambient = SpanContext::current().filter(|_| end.context.is_none());
        let parent = end.parent.or(ambient.as_ref());
        let status = if end.failure.is_some() {
            "Failed"
        } else {
            "Completed"
        };
        let values = attributes([
            (attribute::TYPE, "orchestration"),
            (attribute::NAME, end.name),
            (attribute::INSTANCE_ID, end.instance_id),
            (attribute::STATUS, status),
        ]);
        let now = now();
        let span = Span {
            instrumentation_scope: "durabletask",
            events: Vec::new(),
            name: span_name("orchestration", end.name, end.version),
            context: end
                .context
                .cloned()
                .unwrap_or_else(|| child_or_root(parent)),
            parent: parent.cloned(),
            kind: SpanKind::Server,
            attributes: versioned(values, end.version),
            start_unix_nanos: end.start_unix_nanos.unwrap_or(now),
            end_unix_nanos: now,
            status: end
                .failure
                .map_or(SpanStatus::Unset, |e| SpanStatus::Error(e.into())),
        };
        if record_only {
            // This internal Go adapter routes unsampled records to a processor only.
            let _ = catch_unwind(AssertUnwindSafe(|| sink.export(&span)));
        } else {
            deliver(&**sink, &span)
        }
    }

    /// Export a finished call. An invalid call identity exports nothing.
    pub fn record_client(&self, call: &ClientSpan<'_>) {
        self.record(|| call.build());
    }

    /// Export a fired timer.
    pub fn record_timer(&self, timer: &TimerSpan<'_>) {
        self.record(|| {
            let ambient = SpanContext::current();
            let parent = timer.parent.or(ambient.as_ref());
            Some(TimerSpan { parent, ..*timer }.build())
        });
    }

    /// Export an event that an orchestration raised.
    pub fn record_event(
        &self,
        name: &str,
        instance_id: &str,
        target: Option<&str>,
        parent: Option<&SpanContext>,
    ) {
        if !self.emits() {
            return;
        }
        let mut values = attributes([
            (attribute::TYPE, "event"),
            (attribute::NAME, name),
            (attribute::INSTANCE_ID, instance_id),
        ]);
        if let Some(target) = target.filter(|t| !t.is_empty()) {
            values.insert(attribute::EVENT_TARGET.into(), target.into());
        }
        drop(self.start(SpanOptions {
            name: span_name("orchestration_event", name, None),
            kind: SpanKind::Producer,
            parent: parent.cloned(),
            attributes: values,
        }));
    }

    /// Replay one inline turn with this tracing policy.
    ///
    /// Spans are exported after replay accepts the turn. Return the response's
    /// orchestration trace context with the next turn to keep one span ID.
    ///
    /// # Errors
    /// Returns the replay errors of [`RolloverProtocol::replay_turn`] and exports nothing.
    pub fn replay_turn(
        &self,
        workflow: &impl Workflow,
        request: OrchestratorRequest,
        protocol: RolloverProtocol,
    ) -> Result<OrchestratorResponse> {
        let turn = self.begin_turn(&request);
        let mut response = turn.scope(|| protocol.replay_turn(workflow, request))?;
        turn.annotate(&mut response);
        turn.emit(&response);
        Ok(response)
    }

    // Read the complete history before replay consumes it.
    pub(crate) fn begin_turn(&self, request: &OrchestratorRequest) -> Turn {
        self.capture_turn(request, None, false)
    }

    pub(crate) fn capture_turn(
        &self,
        request: &OrchestratorRequest,
        reserved: Option<(Option<SpanContext>, SpanContext)>,
        record_only_root: bool,
    ) -> Turn {
        let mut turn = Turn {
            record_only_root,
            tracer: self.clone(),
            name: String::new(),
            instance_id: String::new(),
            started: 0,
            inbound: None,
            orchestration: None,
            previous: None,
            finished: Vec::new(),
            replayed_sends: Default::default(),
        };
        if self.is_disabled() {
            return turn;
        }
        turn.previous
            .clone_from(&request.orchestration_trace_context);
        let start = request
            .past_events
            .iter()
            .chain(&request.new_events)
            .find_map(|event| match &event.event_type {
                Some(Event::ExecutionStarted(start)) => Some(start),
                _ => None,
            });
        turn.inbound = self.extract(start.and_then(|s| s.parent_trace_context.as_ref()));
        if !self.emits() {
            return turn;
        }
        turn.name = start.map(|s| s.name.clone()).unwrap_or_default();
        turn.instance_id.clone_from(&request.instance_id);
        let saved = request.orchestration_trace_context.as_ref();
        turn.started = saved
            .and_then(|s| s.span_start_time.as_ref())
            .and_then(unix_nanos)
            .unwrap_or_else(now);
        if let Some((parent, logical)) = reserved {
            turn.inbound = parent;
            turn.orchestration = Some(logical);
        } else {
            turn.orchestration = turn.inbound.as_ref().map(|inbound| {
                saved
                    .and_then(|s| s.span_id.as_deref())
                    .and_then(|id| inbound.with_span_id(id))
                    .unwrap_or_else(|| inbound.child())
            });
        }
        turn.finished = finished(request, &turn.name, turn.orchestration.as_ref());
        turn
    }
}

fn message(details: Option<&TaskFailureDetails>) -> &str {
    details.map_or("", |details| &details.error_message)
}

// Only a completion that is new in this turn ends a call or a timer.
fn finished(
    request: &OrchestratorRequest,
    orchestration: &str,
    parent: Option<&SpanContext>,
) -> Vec<Span> {
    let mut calls = HashMap::new();
    let mut timers = HashMap::new();
    let mut spans = Vec::new();
    let past = request.past_events.iter().map(|event| (event, false));
    let new = request.new_events.iter().map(|event| (event, true));
    for (event, is_new) in past.chain(new) {
        let at = event.timestamp.as_ref().and_then(unix_nanos);
        let mut call = |target, name, instance_id, version, context| {
            calls.insert(
                event.event_id,
                ClientSpan {
                    target,
                    name,
                    instance_id,
                    task_id: event.event_id,
                    version,
                    context,
                    parent,
                    start_unix_nanos: at,
                    end_unix_nanos: None,
                    error: None,
                },
            );
        };
        let (id, error) = match &event.event_type {
            Some(Event::TaskScheduled(e)) => {
                if let Some(context) = &e.parent_trace_context {
                    let instance = request.instance_id.as_str();
                    let version = e.version.as_deref();
                    call(
                        RetryTarget::Activity,
                        e.name.as_str(),
                        instance,
                        version,
                        context,
                    );
                }
                continue;
            }
            Some(Event::SubOrchestrationInstanceCreated(e)) => {
                if let Some(context) = &e.parent_trace_context {
                    let instance = e.instance_id.as_str();
                    let version = e.version.as_deref();
                    let target = RetryTarget::SubOrchestration;
                    call(target, e.name.as_str(), instance, version, context);
                }
                continue;
            }
            Some(Event::TimerCreated(e)) => {
                timers.insert(event.event_id, (e.fire_at, at));
                continue;
            }
            Some(Event::TimerFired(e)) => {
                if let Some((planned, start)) = timers.remove(&e.timer_id)
                    && is_new
                    && let Some(fire_at) = planned.or(e.fire_at)
                {
                    let timer = TimerSpan {
                        orchestration,
                        instance_id: &request.instance_id,
                        timer_id: e.timer_id,
                        fire_at,
                        start_unix_nanos: start,
                        parent,
                    };
                    spans.push(timer.build());
                }
                continue;
            }
            Some(Event::TaskCompleted(e)) => (e.task_scheduled_id, None),
            Some(Event::SubOrchestrationInstanceCompleted(e)) => (e.task_scheduled_id, None),
            Some(Event::TaskFailed(e)) => (
                e.task_scheduled_id,
                Some(message(e.failure_details.as_ref())),
            ),
            Some(Event::SubOrchestrationInstanceFailed(e)) => (
                e.task_scheduled_id,
                Some(message(e.failure_details.as_ref())),
            ),
            _ => continue,
        };
        // Removal also ignores a duplicate completion.
        if let Some(call) = calls.remove(&id)
            && is_new
        {
            let call = ClientSpan {
                end_unix_nanos: at,
                error,
                ..call
            };
            spans.extend(call.build());
        }
    }
    spans
}

/// Trace state of one orchestration work item.
#[must_use]
pub(crate) struct Turn {
    record_only_root: bool,
    tracer: Tracer,
    name: String,
    instance_id: String,
    started: u64,
    inbound: Option<SpanContext>,
    orchestration: Option<SpanContext>,
    previous: Option<OrchestrationTraceContext>,
    pub(crate) finished: Vec<Span>,
    pub(crate) replayed_sends: std::collections::HashSet<i32>,
}

impl Turn {
    // As in Python, user code sees the caller only when the SDK exports no spans.
    pub(crate) fn scope<T>(&self, call: impl FnOnce() -> T) -> T {
        match self.inbound.as_ref().filter(|_| !self.tracer.emits()) {
            Some(context) => context.scope(call),
            None => call(),
        }
    }

    /// Give each new call its own identity and save the orchestration span.
    pub(crate) fn annotate(&self, response: &mut OrchestratorResponse) {
        if self.tracer.is_disabled() {
            return;
        }
        for action in &mut response.actions {
            let parent = match &mut action.orchestrator_action_type {
                Some(Action::ScheduleTask(task)) => &mut task.parent_trace_context,
                Some(Action::CreateSubOrchestration(child)) => &mut child.parent_trace_context,
                _ => continue,
            };
            if parent.is_none() {
                *parent = match &self.orchestration {
                    Some(span) => Some((&span.child()).into()),
                    None => self.inbound.as_ref().map(TraceContext::from),
                };
            }
        }
        let saved = if self.tracer.emits() {
            orchestration_trace_context(Some(self.started), self.orchestration.as_ref())
        } else {
            self.previous.clone()
        };
        response.orchestration_trace_context = saved;
    }

    /// Export the spans that ended in this turn. Call this on the final response.
    pub(crate) fn emit(&self, response: &OrchestratorResponse) {
        let Mode::Emit(sink) = &self.tracer.0 else {
            return;
        };
        for span in &self.finished {
            deliver(&**sink, span);
        }
        for action in &response.actions {
            if let Some(Action::SendEvent(event)) = &action.orchestrator_action_type {
                if self.replayed_sends.contains(&action.id) {
                    continue;
                }
                self.tracer.record_event(
                    &event.name,
                    &self.instance_id,
                    event
                        .instance
                        .as_ref()
                        .map(|target| target.instance_id.as_str()),
                    self.orchestration.as_ref(),
                );
                continue;
            }
            let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
                continue;
            };
            let failed = end.orchestration_status == i32::from(OrchestrationStatus::Failed);
            self.tracer.finish_orchestration(
                &OrchestrationSpan {
                    name: &self.name,
                    instance_id: &self.instance_id,
                    version: None,
                    start_unix_nanos: Some(self.started),
                    failure: failed.then(|| message(end.failure_details.as_ref())),
                    parent: self.inbound.as_ref(),
                    context: self.orchestration.as_ref(),
                },
                self.record_only_root,
            );
        }
    }
}

impl crate::Client {
    /// Submit a start request with a typed JSON input. The input replaces
    /// any raw input in the request. A producer span covers configuration,
    /// serialization and the single scheduler call.
    ///
    /// # Errors
    /// Returns [crate::ClientError::InvalidArgument] for an invalid workflow
    /// identity or serialization failure. Propagates authentication and RPC errors.
    pub async fn schedule_json<T: serde::Serialize + ?Sized>(
        &mut self,
        mut request: CreateInstanceRequest,
        input: &T,
    ) -> Result<String> {
        // Entity IDs are not accepted workflow IDs. Never attribute a failed
        // start to the entity or manufacture a replacement instance ID.
        if request.instance_id.parse::<crate::EntityId>().is_ok() {
            request.instance_id.clear();
        }
        let span = self.tracer.trace_request(&mut request);
        Tracer::rpc(span, async {
            request.input = Some(configure_input(&request.name, &request.instance_id, input)?);
            self.submit_start(request).await
        })
        .await
    }

    /// Serialize a typed JSON event inside its producer span and submit once.
    ///
    /// # Errors
    /// Returns [crate::ClientError::InvalidArgument] for missing destinations
    /// or serialization failures. Propagates authentication and RPC errors.
    pub async fn raise_event_json<T: serde::Serialize + ?Sized>(
        &mut self,
        instance_id: &str,
        name: &str,
        input: &T,
    ) -> Result<()> {
        let span = self.tracer.start_event(name, instance_id);
        Tracer::rpc(span, async {
            self.submit_event(crate::wire::RaiseEventRequest {
                name: name.into(),
                instance_id: instance_id.into(),
                input: Some(configure_input(name, instance_id, input)?),
            })
            .await
        })
        .await
    }
}

fn configure_input<T: serde::Serialize + ?Sized>(
    name: &str,
    instance_id: &str,
    input: &T,
) -> Result<String> {
    let invalid = crate::ClientError::InvalidArgument;
    if name.is_empty() || instance_id.is_empty() {
        return Err(anyhow::Error::new(invalid).context("failed to configure request identity"));
    }
    serde_json::to_string(input).map_err(|error| {
        anyhow::Error::new(error)
            .context(invalid)
            .context("failed to configure JSON input")
    })
}

impl Tracer {
    pub(crate) fn exporter(&self) -> Option<Arc<dyn SpanSink>> {
        match &self.0 {
            Mode::Emit(sink) => Some(Arc::clone(sink)),
            _ => None,
        }
    }

    pub(crate) fn finish_probe(&self, parent: &SpanContext, id: u64) {
        let mut options = SpanOptions::new("durabletask.probe");
        options.parent = Some(parent.clone());
        if let Some(mut active) = self.start(options) {
            active.span.instrumentation_scope = crate::go_tracing::SCOPE;
            active.span.context.flags |= SAMPLED;
            if id != 0 {
                active.span.context.span_id = id;
            }
        }
    }
}
