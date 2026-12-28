//! Bounded reads of decoded histories using durabletask-go's retained-content allowances.
//!
//! These estimates include event records and nested details. Existing client reads
//! use the encoded protobuf length. No serialization is needed to estimate a record.

use crate::{
    HistoryError, HistoryQuery, HistorySnapshot,
    wire::{
        ExecutionStartedEvent, HistoryEvent, OrchestrationInstance, OrchestrationState,
        ParentInstanceInfo, TaskFailureDetails, TraceContext, history_event::EventType as Event,
    },
};
use anyhow::{Error, Result, anyhow};
use prost_types::{Value, value::Kind};
use std::{collections::HashMap, ops::ControlFlow};

// One byte above the largest valid HistoryQuery budget, including on 32-bit targets.
const SATURATED: usize = 1_073_741_825;
const MAX_FAILURE_DEPTH: usize = 32;
const MAX_PROPERTY_DEPTH: usize = 64;

/// Combine retained byte counts, saturating above every permitted history budget.
#[must_use]
pub fn add_size(bytes: usize, extra: usize) -> usize {
    bytes.saturating_add(extra).min(SATURATED)
}

/// Estimate the space retained by a fixed-width buffer, with the same saturation.
#[must_use]
pub fn multiply_size(count: usize, width: usize) -> usize {
    count.saturating_mul(width).min(SATURATED)
}

fn total(parts: impl IntoIterator<Item = usize>) -> usize {
    let mut bytes = 0;
    for part in parts {
        bytes = add_size(bytes, part);
        if bytes == SATURATED {
            break;
        }
    }
    bytes
}

fn text(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::len)
}

fn tags(values: &HashMap<String, String>) -> usize {
    if values.is_empty() {
        return 0;
    }
    let entries = values.iter().map(|(k, v)| total([32, k.len(), v.len()]));
    add_size(64, total(entries))
}

fn identity(instance: &Option<OrchestrationInstance>) -> usize {
    instance.as_ref().map_or(0, |id| {
        add_size(id.instance_id.len(), text(&id.execution_id))
    })
}

fn parent(info: &Option<ParentInstanceInfo>) -> usize {
    info.as_ref().map_or(0, |p| {
        total([
            96,
            text(&p.name),
            text(&p.version),
            identity(&p.orchestration_instance),
        ])
    })
}

#[allow(deprecated)] // The original span ID still occupies space on older histories.
fn trace(context: &Option<TraceContext>) -> usize {
    context.as_ref().map_or(0, |t| {
        total([
            64,
            t.trace_parent.len(),
            text(&t.trace_state),
            t.span_id.len(),
        ])
    })
}

fn metadata(state: &OrchestrationState) -> usize {
    total([
        384,
        state.instance_id.len(),
        state.name.len(),
        text(&state.version),
        text(&state.execution_id),
        text(&state.parent_instance_id),
        text(&state.input),
        text(&state.output),
        text(&state.custom_status),
        tags(&state.tags),
        failure(&state.failure_details),
    ])
}

fn failure(details: &Option<TaskFailureDetails>) -> usize {
    let mut bytes = 0;
    let mut frame = details.as_ref();
    for _ in 0..MAX_FAILURE_DEPTH {
        let Some(current) = frame else {
            return bytes;
        };
        bytes = total([
            bytes,
            96,
            current.error_type.len(),
            current.error_message.len(),
            text(&current.stack_trace),
            if current.properties.is_empty() {
                0
            } else {
                properties(current.properties.iter(), 0)
            },
        ]);
        if bytes == SATURATED {
            return bytes;
        }
        frame = current.inner_failure.as_deref();
    }
    if frame.is_some() { SATURATED } else { bytes }
}

fn properties<'a>(fields: impl Iterator<Item = (&'a String, &'a Value)>, depth: usize) -> usize {
    if depth >= MAX_PROPERTY_DEPTH {
        return SATURATED;
    }
    let entries = fields.map(|(key, item)| total([32, 16, key.len(), property(item, depth + 1)]));
    add_size(64, total(entries))
}

// A dynamic property retains its value slot and, when present, the nested value.
// Count both layers against the same depth bound as the source SDK.
fn property(value: &Value, depth: usize) -> usize {
    if depth >= MAX_PROPERTY_DEPTH {
        return SATURATED;
    }
    let depth = depth + 1;
    let content = match &value.kind {
        None | Some(Kind::NullValue(_)) => 0,
        Some(_) if depth >= MAX_PROPERTY_DEPTH => return SATURATED,
        Some(Kind::BoolValue(_)) => 1,
        Some(Kind::NumberValue(_)) => 8,
        Some(Kind::StringValue(s)) => add_size(16, s.len()),
        Some(Kind::StructValue(s)) => properties(s.fields.iter(), depth),
        Some(Kind::ListValue(list)) => {
            let spare = list.values.capacity() - list.values.len();
            total([
                24,
                multiply_size(spare, size_of::<Value>()),
                total(list.values.iter().map(|item| property(item, depth + 1))),
            ])
        }
    };
    add_size(16, content)
}

/// Estimate bytes retained by one decoded event, including nested failure properties.
///
/// Uses the original tag map since it holds both user tags and context fields.
/// Excessive nesting saturates the estimate above every valid query budget.
#[must_use]
pub fn approximate_event_size(event: &HistoryEvent) -> usize {
    let Some(kind) = &event.event_type else {
        return add_size(512, "Unknown".len());
    };
    let (name, details) = match kind {
        Event::ExecutionStarted(e) => (
            "ExecutionStarted",
            total([
                e.name.len(),
                text(&e.version),
                identity(&e.orchestration_instance),
                text(&e.input),
                text(&e.orchestration_span_id),
                tags(&e.tags),
                parent(&e.parent_instance),
                trace(&e.parent_trace_context),
            ]),
        ),
        Event::ExecutionCompleted(e) => (
            "ExecutionCompleted",
            add_size(text(&e.result), failure(&e.failure_details)),
        ),
        Event::ExecutionTerminated(e) => ("ExecutionTerminated", text(&e.input)),
        Event::TaskScheduled(e) => (
            "TaskScheduled",
            total([
                e.name.len(),
                text(&e.version),
                text(&e.input),
                tags(&e.tags),
                trace(&e.parent_trace_context),
            ]),
        ),
        Event::TaskCompleted(e) => ("TaskCompleted", text(&e.result)),
        Event::TaskFailed(e) => ("TaskFailed", failure(&e.failure_details)),
        Event::SubOrchestrationInstanceCreated(e) => (
            "SubOrchestrationInstanceCreated",
            total([
                e.instance_id.len(),
                e.name.len(),
                text(&e.version),
                text(&e.input),
                tags(&e.tags),
                trace(&e.parent_trace_context),
            ]),
        ),
        Event::SubOrchestrationInstanceCompleted(e) => {
            ("SubOrchestrationInstanceCompleted", text(&e.result))
        }
        Event::SubOrchestrationInstanceFailed(e) => (
            "SubOrchestrationInstanceFailed",
            failure(&e.failure_details),
        ),
        Event::TimerCreated(_) => ("TimerCreated", 0),
        Event::TimerFired(_) => ("TimerFired", 0),
        Event::OrchestratorStarted(_) => ("OrchestratorStarted", 0),
        Event::OrchestratorCompleted(_) => ("OrchestratorCompleted", 0),
        Event::EventSent(e) => (
            "EventSent",
            total([e.instance_id.len(), e.name.len(), text(&e.input)]),
        ),
        Event::EventRaised(e) => ("EventRaised", add_size(e.name.len(), text(&e.input))),
        Event::GenericEvent(e) => ("Generic", text(&e.data)),
        Event::HistoryState(e) => (
            "HistoryState",
            e.orchestration_state.as_ref().map_or(0, metadata),
        ),
        Event::ContinueAsNew(e) => ("ContinueAsNew", text(&e.input)),
        Event::ExecutionSuspended(e) => ("ExecutionSuspended", text(&e.input)),
        Event::ExecutionResumed(e) => ("ExecutionResumed", text(&e.input)),
        Event::EntityOperationSignaled(e) => (
            "EntityOperationSignaled",
            total([
                e.request_id.len(),
                e.operation.len(),
                text(&e.target_instance_id),
                text(&e.parent_instance_id),
                text(&e.parent_execution_id),
                text(&e.input),
            ]),
        ),
        Event::EntityOperationCalled(e) => (
            "EntityOperationCalled",
            total([
                e.request_id.len(),
                e.operation.len(),
                text(&e.target_instance_id),
                text(&e.parent_instance_id),
                text(&e.parent_execution_id),
                text(&e.input),
            ]),
        ),
        Event::EntityOperationCompleted(e) => (
            "EntityOperationCompleted",
            add_size(e.request_id.len(), text(&e.output)),
        ),
        Event::EntityOperationFailed(e) => (
            "EntityOperationFailed",
            add_size(e.request_id.len(), failure(&e.failure_details)),
        ),
        Event::EntityLockRequested(e) => {
            let target = usize::try_from(e.position)
                .ok()
                .and_then(|i| e.lock_set.get(i));
            (
                "EntityLockRequested",
                total([
                    multiply_size(2, e.critical_section_id.len()),
                    text(&e.parent_instance_id),
                    text(&e.parent_execution_id),
                    target.map_or(0, String::len),
                    24,
                    multiply_size(16, e.lock_set.capacity()),
                    total(e.lock_set.iter().map(String::len)),
                ]),
            )
        }
        Event::EntityLockGranted(e) => (
            "EntityLockGranted",
            multiply_size(2, e.critical_section_id.len()),
        ),
        Event::EntityUnlockSent(e) => (
            "EntityUnlockSent",
            total([
                multiply_size(2, e.critical_section_id.len()),
                text(&e.parent_instance_id),
                text(&e.target_instance_id),
            ]),
        ),
        Event::ExecutionRewound(e) => (
            "ExecutionRewound",
            total([
                text(&e.reason),
                text(&e.name),
                text(&e.version),
                text(&e.instance_id),
                text(&e.parent_execution_id),
                text(&e.input),
                tags(&e.tags),
                parent(&e.parent_instance),
                trace(&e.parent_trace_context),
            ]),
        ),
    };
    total([512, name.len(), details])
}

pub(crate) fn observe_start(
    started: &ExecutionStartedEvent,
    requested: Option<&str>,
    observed: &mut Option<String>,
) -> Result<()> {
    let mismatch = || Error::new(HistoryError::ExecutionMismatch);
    let id = started
        .orchestration_instance
        .as_ref()
        .and_then(|instance| instance.execution_id.as_deref())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            mismatch().context("history ExecutionStarted event is missing an execution ID")
        })?;
    if let Some(pin) = requested
        && id != pin
    {
        return Err(mismatch().context(format!(
            "history execution ID {id:?} does not match requested execution {pin:?}"
        )));
    }
    if let Some(previous) = observed.as_deref()
        && id != previous
    {
        return Err(mismatch().context(format!(
            "history contains conflicting execution IDs {previous:?} and {id:?}"
        )));
    }
    observed.get_or_insert_with(|| id.to_owned());
    Ok(())
}

impl HistoryQuery {
    /// Collect owned, decoded events using retained bytes as the query's byte unit.
    ///
    /// A source can supply either events or optional events. Return the complete
    /// snapshot only after checking the final execution identity.
    ///
    /// # Errors
    /// Fails for an invalid instance, an absent event, inconsistent execution
    /// identity, or a violated byte or event limit.
    pub fn collect_retained<E: Into<Option<HistoryEvent>>>(
        &self,
        instance_id: &str,
        events: impl IntoIterator<Item = E>,
    ) -> Result<HistorySnapshot> {
        let mut snapshot = HistorySnapshot::default();
        let (id, _) = self.stream_retained(
            instance_id,
            |send| {
                for event in events {
                    if send(event.into()).is_break() {
                        break;
                    }
                }
                Ok(())
            },
            |event| {
                snapshot.events.push(event);
                Ok(())
            },
        )?;
        snapshot.execution_id = id;
        Ok(snapshot)
    }

    /// Deliver validated events in order and return the observed ID and count.
    ///
    /// The source should stop on [ControlFlow::Break]. The first delivery error
    /// survives even if the source ignores that signal. Wait for success before
    /// publishing output since a missing start is detected at end of stream.
    ///
    /// # Errors
    /// Propagates destination and source errors. A missing event, invalid request,
    /// exceeded limit or inconsistent execution fails the stream.
    pub fn stream_retained(
        &self,
        instance_id: &str,
        source: impl FnOnce(&mut dyn FnMut(Option<HistoryEvent>) -> ControlFlow<()>) -> Result<()>,
        mut handler: impl FnMut(HistoryEvent) -> Result<()>,
    ) -> Result<(Option<String>, usize)> {
        let requested = self.request(instance_id)?.execution_id;
        let mut observed = None;
        let mut bytes = 0;
        let mut count = 0;
        let mut deliver = |event: Option<HistoryEvent>| {
            let event = event.ok_or_else(|| anyhow!("history event must not be nil"))?;
            if count >= self.max_events() {
                return Err(Error::new(HistoryError::LimitExceeded).context(format!(
                    "orchestration history exceeds the configured event limit: limit {}",
                    self.max_events()
                )));
            }
            if let Some(Event::ExecutionStarted(started)) = &event.event_type {
                observe_start(started, requested.as_deref(), &mut observed)?;
            }
            bytes = add_size(bytes, approximate_event_size(&event));
            if bytes > self.max_bytes() {
                return Err(Error::new(HistoryError::LimitExceeded).context(format!(
                    "orchestration history exceeds the configured event limit: byte limit {}",
                    self.max_bytes()
                )));
            }
            count += 1;
            handler(event)
        };
        let mut failure = None;
        let result = source(&mut |event| {
            if failure.is_none() {
                failure = deliver(event).err();
            }
            if failure.is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        if let Some(error) = failure {
            return Err(error);
        }
        result?;
        if let Some(pin) = requested
            && observed.is_none()
        {
            return Err(Error::new(HistoryError::ExecutionMismatch).context(format!(
                "history is missing an ExecutionStarted event for requested execution {pin:?}"
            )));
        }
        Ok((observed, count))
    }
}
