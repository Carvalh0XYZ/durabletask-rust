//! Local diagnostics for decoded Durable Task histories and metadata.
//!
//! Native properties stay on the caller's machine. They are never serialized
//! into a scheduler message. The optional collector applies one budget to the
//! events and the corresponding application-owned details.
//! Adapted from durabletask-go/internal/historyconv, api and samples.
use crate::{
    HistoryError, HistoryQuery, HistorySnapshot, ReplayLogLevel as Level, ReplaySafeLogger,
    payload::read_with,
    retained_history::{add_size, approximate_event_size, multiply_size},
    wire::{
        EntityMetadata, HistoryEvent, OrchestrationState, TaskFailedEvent, TaskFailureDetails,
        history_event::EventType as Event,
    },
};
use anyhow::{Context as _, Result, ensure};
use prost_types::{Timestamp, Value, value::Kind};
use serde::Deserialize;
use std::{
    cell::RefCell, collections::HashMap, error::Error, fmt, hash::BuildHasher, io::Write as _,
    mem::size_of_val, rc::Rc, sync::Arc,
};

/// Describe allocations reachable from a native failure property.
///
/// The meter counts the inline value. Implementations must visit every owned
/// field that can retain storage, including fields outside a visible view.
/// Use [RetainedSize::child] for nested values so depth limits remain active.
/// Implementations must be deterministic and must not change the object graph.
pub trait RetainedContent {
    /// Visit retained fields. Use [RetainedSize::reject] for inaccessible storage.
    fn visit(&self, size: &mut RetainedSize);
}

/// A saturating estimate for one event and its native details.
pub struct RetainedSize {
    bytes: usize,
    depth: usize,
}

impl RetainedSize {
    /// Include an allocation measured in bytes.
    pub fn charge(&mut self, amount: usize) {
        self.bytes = add_size(self.bytes, amount);
    }
    /// Refuse values that cannot safely be inspected.
    pub fn reject(&mut self) {
        self.charge(usize::MAX);
    }
    fn full(&self) -> bool {
        self.bytes == add_size(0, usize::MAX)
    }
    /// Traverse a member with a bounded depth. Repeated references count
    /// once per occurrence, even when two branches share the same allocation.
    pub fn child<T: RetainedContent + ?Sized>(&mut self, value: &T) {
        if self.full() {
            return;
        }
        if self.depth >= 64 {
            self.reject();
            return;
        }
        self.depth += 1;
        value.visit(self);
        self.depth -= 1;
    }
    fn allocation<T: RetainedContent + ?Sized>(&mut self, value: &T) {
        self.charge(size_of_val(value));
        self.child(value);
    }
}

impl RetainedContent for u8 {
    fn visit(&self, _: &mut RetainedSize) {}
}

impl RetainedContent for String {
    fn visit(&self, size: &mut RetainedSize) {
        size.charge(self.capacity());
    }
}

impl<T: RetainedContent> RetainedContent for Option<T> {
    fn visit(&self, size: &mut RetainedSize) {
        if let Some(value) = self {
            size.child(value);
        }
    }
}

impl<T: RetainedContent> RetainedContent for [T] {
    fn visit(&self, size: &mut RetainedSize) {
        for item in self {
            if size.full() {
                break;
            }
            size.child(item);
        }
    }
}

impl<T: RetainedContent> RetainedContent for Vec<T> {
    fn visit(&self, size: &mut RetainedSize) {
        size.charge(multiply_size(self.capacity(), size_of::<T>()));
        size.child(self.as_slice());
    }
}

impl<T: RetainedContent, S: BuildHasher> RetainedContent for HashMap<String, T, S> {
    fn visit(&self, size: &mut RetainedSize) {
        size.charge(multiply_size(self.capacity(), size_of::<(String, T)>()));
        for (key, value) in self {
            if size.full() {
                break;
            }
            size.child(key);
            size.child(value);
        }
    }
}

impl<T: RetainedContent + ?Sized> RetainedContent for Box<T> {
    fn visit(&self, size: &mut RetainedSize) {
        size.allocation(self.as_ref());
    }
}

impl<T: RetainedContent + ?Sized> RetainedContent for Rc<T> {
    fn visit(&self, size: &mut RetainedSize) {
        size.charge(2 * size_of::<usize>());
        size.allocation(self.as_ref());
    }
}

impl<T: RetainedContent + ?Sized> RetainedContent for Arc<T> {
    fn visit(&self, size: &mut RetainedSize) {
        size.charge(2 * size_of::<usize>());
        size.allocation(self.as_ref());
    }
}

impl<T: RetainedContent> RetainedContent for RefCell<T> {
    fn visit(&self, size: &mut RetainedSize) {
        if let Ok(value) = self.try_borrow() {
            size.child(&*value);
        } else {
            size.reject();
        }
    }
}

// A local record can own a task failure alongside a different event kind.
// Its inline fields are already charged by the enclosing allocation.
impl RetainedContent for TaskFailedEvent {
    fn visit(&self, size: &mut RetainedSize) {
        size.child(&self.failure_details);
    }
}

const MAX_CAUSES: usize = 32;

impl RetainedContent for TaskFailureDetails {
    fn visit(&self, size: &mut RetainedSize) {
        let mut frame = self;
        for depth in 0..MAX_CAUSES {
            if depth > 0 {
                // The inner frame lives in a separate Box.
                size.charge(size_of_val(frame));
            }
            size.child(&frame.error_type);
            size.child(&frame.error_message);
            size.child(&frame.stack_trace);
            size.child(&frame.properties);
            let Some(inner) = frame.inner_failure.as_deref() else {
                return;
            };
            frame = inner;
        }
        size.reject();
    }
}

impl RetainedContent for Value {
    fn visit(&self, size: &mut RetainedSize) {
        match self.kind.as_ref() {
            Some(Kind::StringValue(text)) => size.child(text),
            Some(Kind::ListValue(list)) => size.child(&list.values),
            Some(Kind::StructValue(object)) => {
                // Prost Struct uses a BTreeMap. Charge each stored pair and
                // traverse its allocations without serializing the property.
                for (key, value) in &object.fields {
                    if size.full() {
                        break;
                    }
                    size.allocation(key);
                    size.allocation(value);
                }
            }
            None | Some(Kind::NullValue(_) | Kind::BoolValue(_) | Kind::NumberValue(_)) => {}
        }
    }
}

// Inspect the diagnostic text and sources of an erased error. Private fields
// beyond this public interface require a concrete RetainedContent implementation.
impl RetainedContent for dyn Error + 'static {
    fn visit(&self, size: &mut RetainedSize) {
        struct Count<'a>(&'a mut RetainedSize);
        impl fmt::Write for Count<'_> {
            fn write_str(&mut self, text: &str) -> fmt::Result {
                self.0.charge(text.len());
                if self.0.full() {
                    Err(fmt::Error)
                } else {
                    Ok(())
                }
            }
        }
        let mut next = Some(self);
        for _ in 0..MAX_CAUSES {
            let Some(cause) = next else { return };
            size.charge(96);
            if fmt::write(&mut Count(size), format_args!("{cause}")).is_err() {
                size.reject();
                return;
            }
            next = cause.source();
        }
        if next.is_some() {
            size.reject();
        }
    }
}

/// Estimate both halves of a decoded event with retained local diagnostics.
#[must_use]
pub fn retained_size<T: RetainedContent + ?Sized>(event: &HistoryEvent, details: &T) -> usize {
    let mut size = RetainedSize {
        bytes: approximate_event_size(event),
        depth: 0,
    };
    size.allocation(details);
    size.bytes
}

impl HistoryQuery {
    /// Collect a validated snapshot and one native detail per event in the same order.
    /// Use `Option<T>` when only some events have details. The estimate applies at
    /// collection time. Mutations through shared pointers can change later usage.
    /// A [TaskFailedEvent] retained beside a start record contributes its full
    /// failure chain without changing the start or consuming another event slot.
    ///
    /// # Errors
    /// Returns the usual history query errors and rejects over-budget,
    /// excessively deep or inaccessible diagnostics without a partial snapshot.
    pub fn collect_with_details<T: RetainedContent>(
        &self,
        instance_id: &str,
        entries: impl IntoIterator<Item = (HistoryEvent, T)>,
    ) -> Result<(HistorySnapshot, Vec<T>)> {
        let mut history = HistorySnapshot::default();
        let mut details = Vec::new();
        let mut total = 0;
        let (id, _) = self.stream_retained(
            instance_id,
            |send| {
                for (event, detail) in entries {
                    total = add_size(total, retained_size(&event, &detail));
                    if total > self.max_bytes() {
                        return Err(HistoryError::LimitExceeded.into());
                    }
                    if send(Some(event)).is_break() {
                        break;
                    }
                    details.push(detail);
                }
                Ok(())
            },
            |event| {
                history.events.push(event);
                Ok(())
            },
        )?;
        history.execution_id = id;
        Ok((history, details))
    }
}

/// Copy a nonempty context map without retaining aliases to its original values.
#[must_use]
pub fn clone_tags(tags: Option<&HashMap<String, String>>) -> Option<HashMap<String, String>> {
    tags.filter(|tags| !tags.is_empty()).cloned()
}

/// Apply a single application decoder to metadata across orchestration and entity reads.
pub struct MetadataReader<F>(F);
impl<F> MetadataReader<F> {
    /// Configure a decoder for present payloads. Missing fields skip conversion.
    pub fn new(decoder: F) -> Self {
        Self(decoder)
    }
}

impl<T, E, F: FnMut(&str) -> Result<T, E>> MetadataReader<F> {
    /// Read the orchestration input.
    ///
    /// # Errors
    /// Propagates the configured decoder's error.
    pub fn input(&mut self, state: &OrchestrationState) -> Result<Option<T>, E> {
        read_with(state.input.as_deref(), &mut self.0)
    }
    /// Read the orchestration output.
    ///
    /// # Errors
    /// Propagates the configured decoder's error.
    pub fn output(&mut self, state: &OrchestrationState) -> Result<Option<T>, E> {
        read_with(state.output.as_deref(), &mut self.0)
    }
    /// Read the orchestration's custom status.
    ///
    /// # Errors
    /// Propagates the configured decoder's error.
    pub fn custom_status(&mut self, state: &OrchestrationState) -> Result<Option<T>, E> {
        read_with(state.custom_status.as_deref(), &mut self.0)
    }
    /// Read entity state only if the query included it.
    ///
    /// # Errors
    /// Propagates the configured decoder's error.
    pub fn entity_state(&mut self, state: &EntityMetadata, included: bool) -> Result<Option<T>, E> {
        if !included {
            return Ok(None);
        }
        read_with(state.serialized_state.as_deref(), &mut self.0)
    }
}

/// A live diagnostic sink outside orchestration replay.
pub type DiagnosticLogger<S> = ReplaySafeLogger<fn() -> bool, fn(Level) -> bool, S>;
/// Route one severity and message per call to an application sink.
/// In workflows use [crate::Context::replay_safe_logger] for replay suppression.
pub fn diagnostic_logger<S: Fn(Level, &str)>(sink: S) -> DiagnosticLogger<S> {
    ReplaySafeLogger::new(|| false, |_| true, sink)
}
/// A zero-configuration logger that writes severity and message to standard error.
pub fn default_logger() -> DiagnosticLogger<fn(Level, &str)> {
    diagnostic_logger(|level, text| {
        let _ = writeln!(std::io::stderr().lock(), "{level:?}: {text}");
    })
}

macro_rules! level_methods {
    ($parts:ident, $formatted:ident, $level:ident) => {
        #[doc = concat!("Join string fragments into one ", stringify!($level), " record.")]
        pub fn $parts(&self, parts: &[&str]) {
            self.log_with(Level::$level, || parts.concat());
        }
        #[doc = concat!("Emit one formatted ", stringify!($level), " record using Rust format arguments.")]
        pub fn $formatted(&self, args: fmt::Arguments<'_>) {
            self.log_with(Level::$level, || args.to_string());
        }
    };
}

impl<R: Fn() -> bool, F: Fn(Level) -> bool, S: Fn(Level, &str)> ReplaySafeLogger<R, F, S> {
    level_methods!(debug_parts, debug_fmt, Debug);
    level_methods!(info_parts, info_fmt, Info);
    level_methods!(warn_parts, warn_fmt, Warning);
    level_methods!(error_parts, error_fmt, Error);
}

/// Verify a timer observation against the physical records in a decoded history.
///
/// # Errors
/// Rejects early delivery, duplicate creations, missing deadlines and unmatched records.
pub fn verify_timer_history(
    events: &[HistoryEvent],
    deadline: Timestamp,
    fired_at: Timestamp,
) -> Result<()> {
    ensure!(
        (fired_at.seconds, fired_at.nanos) >= (deadline.seconds, deadline.nanos),
        "timer fired before logical deadline"
    );
    let mut pending = HashMap::new();
    let mut fired = false;
    for event in events {
        match &event.event_type {
            Some(Event::TimerCreated(timer)) => {
                let at = timer.fire_at.context("missing timer creation deadline")?;
                ensure!(
                    pending.insert(event.event_id, at).is_none(),
                    "duplicate timer creation"
                );
            }
            Some(Event::TimerFired(timer)) => {
                let at = timer.fire_at.context("missing timer fire deadline")?;
                ensure!(
                    pending.remove(&timer.timer_id) == Some(at),
                    "timer fired without a matching creation record"
                );
                fired = true;
            }
            _ => {}
        }
    }
    ensure!(
        fired && pending.is_empty(),
        "incomplete physical timer history"
    );
    Ok(())
}

/// Check the replay-analysis sample's activity echo against the durable ID and input.
///
/// # Errors
/// Rejects missing or invalid output, a zero clock, an empty ID or a mismatched echo.
pub fn verify_replay_output(state: &OrchestrationState, input: &str) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Output {
        started_at: String,
        durable_id: String,
        activity_out: String,
    }
    let output = state
        .decode_output::<Output>()?
        .context("missing replay output")?;
    let at: Timestamp = output.started_at.parse()?;
    ensure!(
        (at.seconds, at.nanos) != (-62_135_596_800, 0),
        "missing durable current time"
    );
    ensure!(!output.durable_id.is_empty(), "missing durable ID");
    ensure!(
        output.activity_out == format!("activity:{input}|{}", output.durable_id),
        "activity output does not match the durable ID"
    );
    Ok(())
}
