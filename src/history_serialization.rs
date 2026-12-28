//! Flat history export compatible with durabletask-python's history dataclasses.

use crate::wire::{
    HistoryEvent, OrchestrationInstance, OrchestrationState, OrchestrationStatus,
    ParentInstanceInfo, TaskFailureDetails, TraceContext, history_event::EventType as Event,
};
use prost_types::{Timestamp, Value as ProtoValue, value::Kind};
use serde::{
    Serialize, Serializer,
    ser::{Error, SerializeMap},
};
use serde_json::{Map, Value, map::Entry};
use std::{collections::HashMap, fmt::Write};

impl HistoryEvent {
    /// Export an independent JSON object with the Python SDK's history field names.
    ///
    /// Payloads remain encoded strings. Absent optional event fields are JSON null.
    /// Nested orchestration state follows protobuf JSON and omits absent fields.
    /// To retain declaration order, serialize the event directly with [`serde_json::to_string`].
    ///
    /// # Errors
    /// Returns a [`serde_json::Error`] for invalid timestamps or non-finite state properties.
    ///
    /// # Examples
    ///
    /// ```
    /// use durabletask::wire::HistoryEvent;
    /// let event = HistoryEvent { event_id: 7, ..Default::default() };
    /// assert_eq!(event.to_dict()?["event_id"], 7);
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn to_dict(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(self)
    }

    /// Export a history state with additional application-defined JSON fields.
    ///
    /// The fields extend the exported dictionary only. The wire event stays intact.
    /// Use [`serde_json::to_value`] on the returned record for an owned dictionary.
    ///
    /// # Errors
    /// Returns a [`serde_json::Error`] for a different event kind, invalid state,
    /// or a field that would overwrite an existing state entry.
    pub fn with_state_fields(
        &self,
        fields: &Map<String, Value>,
    ) -> serde_json::Result<impl Serialize + use<>> {
        let Some(Event::HistoryState(event)) = &self.event_type else {
            return Err(serde_json::Error::custom("expected a history state event"));
        };
        let mut state = state_fields(event.orchestration_state.as_ref())?;
        for (key, value) in fields {
            let Entry::Vacant(slot) = state.entry(key.clone()) else {
                return Err(serde_json::Error::custom("duplicate history state field"));
            };
            slot.insert(value.clone());
        }
        Ok(StateRecord {
            event_id: self.event_id,
            timestamp: IsoTime(self.timestamp.unwrap_or_default()),
            orchestration_state: state,
        })
    }
}

#[derive(Serialize)]
struct StateRecord {
    event_id: i32,
    timestamp: IsoTime,
    orchestration_state: Map<String, Value>,
}

fn is_valid_time(time: Timestamp) -> bool {
    (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
        && (0..1_000_000_000).contains(&time.nanos)
}

// Python uses MessageToDict(preserving_proto_field_name=True) inside this
// event. Preserve wrapper presence, raw payload strings and nanosecond times.
fn state_fields(state: Option<&OrchestrationState>) -> serde_json::Result<Map<String, Value>> {
    let mut fields = Map::new();
    let Some(s) = state else {
        return Ok(fields);
    };
    for (key, value) in [("instanceId", &s.instance_id), ("name", &s.name)] {
        if !value.is_empty() {
            fields.insert(key.into(), Value::String(value.clone()));
        }
    }
    for (key, value) in [
        ("version", &s.version),
        ("input", &s.input),
        ("output", &s.output),
        ("customStatus", &s.custom_status),
        ("executionId", &s.execution_id),
        ("parentInstanceId", &s.parent_instance_id),
    ] {
        if let Some(text) = value {
            fields.insert(key.into(), Value::String(text.clone()));
        }
    }
    if s.orchestration_status != 0 {
        let status = match OrchestrationStatus::try_from(s.orchestration_status) {
            Ok(status) => Value::from(status.as_str_name()),
            Err(_) => Value::from(s.orchestration_status),
        };
        fields.insert("orchestrationStatus".into(), status);
    }
    for (key, value) in [
        ("scheduledStartTimestamp", s.scheduled_start_timestamp),
        ("createdTimestamp", s.created_timestamp),
        ("lastUpdatedTimestamp", s.last_updated_timestamp),
        ("completedTimestamp", s.completed_timestamp),
    ] {
        if let Some(time) = value {
            if !is_valid_time(time) {
                return Err(serde_json::Error::custom("invalid state timestamp"));
            }
            fields.insert(key.into(), Value::String(time.to_string()));
        }
    }
    if let Some(details) = &s.failure_details {
        fields.insert("failureDetails".into(), state_failure(details)?);
    }
    if !s.tags.is_empty() {
        fields.insert("tags".into(), serde_json::to_value(&s.tags)?);
    }
    Ok(fields)
}

fn state_failure(details: &TaskFailureDetails) -> serde_json::Result<Value> {
    let mut fields = Map::new();
    for (key, value) in [
        ("errorType", &details.error_type),
        ("errorMessage", &details.error_message),
    ] {
        if !value.is_empty() {
            fields.insert(key.into(), Value::String(value.clone()));
        }
    }
    if let Some(stack) = &details.stack_trace {
        fields.insert("stackTrace".into(), Value::String(stack.clone()));
    }
    if let Some(inner) = &details.inner_failure {
        fields.insert("innerFailure".into(), state_failure(inner)?);
    }
    if details.is_non_retriable {
        fields.insert("isNonRetriable".into(), Value::Bool(true));
    }
    // The general property converter maps non-finite doubles to JSON null.
    // Protobuf JSON rejects them, including inside lists and structs.
    if !details.properties.values().all(is_finite_property) {
        return Err(serde_json::Error::custom("non-finite state property"));
    }
    if let Some(properties) = details.to_json_properties() {
        fields.insert("properties".into(), properties);
    }
    Ok(Value::Object(fields))
}

fn is_finite_property(value: &ProtoValue) -> bool {
    match &value.kind {
        Some(Kind::NumberValue(n)) => n.is_finite(),
        Some(Kind::ListValue(list)) => list.values.iter().all(is_finite_property),
        Some(Kind::StructValue(object)) => object.fields.values().all(is_finite_property),
        None | Some(Kind::NullValue(_) | Kind::StringValue(_) | Kind::BoolValue(_)) => true,
    }
}

// Protobuf uses Z and variable precision. Python uses +00:00 and either
// zero or six fractional digits after truncating to microseconds.
#[derive(Clone, Copy)]
pub(crate) struct IsoTime(pub(crate) Timestamp);

impl Serialize for IsoTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Timestamp { seconds, nanos } = self.0;
        if !is_valid_time(self.0) {
            return Err(S::Error::custom("invalid history timestamp"));
        }
        let mut text = Timestamp { seconds, nanos: 0 }.to_string();
        text.pop(); // Remove the UTC designator before appending the Python suffix.
        let micros = nanos / 1_000;
        if micros != 0 {
            write!(text, ".{micros:06}").map_err(S::Error::custom)?;
        }
        text.push_str("+00:00");
        serializer.serialize_str(&text)
    }
}

#[derive(Serialize)]
struct Instance<'a> {
    instance_id: &'a str,
    execution_id: Option<&'a str>,
}

fn instance(value: &OrchestrationInstance) -> Instance<'_> {
    Instance {
        instance_id: &value.instance_id,
        execution_id: value.execution_id.as_deref(),
    }
}

#[derive(Serialize)]
struct Parent<'a> {
    task_scheduled_id: i32,
    name: Option<&'a str>,
    version: Option<&'a str>,
    orchestration_instance: Option<Instance<'a>>,
}

fn parent(value: &ParentInstanceInfo) -> Parent<'_> {
    Parent {
        task_scheduled_id: value.task_scheduled_id,
        name: value.name.as_deref(),
        version: value.version.as_deref(),
        orchestration_instance: value.orchestration_instance.as_ref().map(instance),
    }
}

#[derive(Serialize)]
struct Trace<'a> {
    trace_parent: &'a str,
    span_id: &'a str,
    trace_state: Option<&'a str>,
}

#[expect(
    deprecated,
    reason = "Python history exports the original spanID field"
)]
fn trace(value: &TraceContext) -> Trace<'_> {
    Trace {
        trace_parent: &value.trace_parent,
        span_id: &value.span_id,
        trace_state: value.trace_state.as_deref(),
    }
}

// Scope the public Python field names to the history projection.
#[derive(Clone, Copy)]
pub(crate) struct HistoryFailure<'a>(pub(crate) &'a TaskFailureDetails);

impl Serialize for HistoryFailure<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("message", &self.0.error_message)?;
        map.serialize_entry("error_type", &self.0.error_type)?;
        map.serialize_entry("stack_trace", &self.0.stack_trace)?;
        map.serialize_entry(
            "inner_failure",
            &self.0.inner_failure.as_deref().map(HistoryFailure),
        )?;
        map.serialize_entry("properties", &self.0.to_json_properties())?;
        map.end()
    }
}

fn tags(values: &HashMap<String, String>) -> Option<&HashMap<String, String>> {
    (!values.is_empty()).then_some(values)
}

impl Serialize for HistoryEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.serialize_history_fields(serializer, None)
    }
}

impl HistoryEvent {
    pub(crate) fn serialize_history_fields<S: Serializer>(
        &self,
        serializer: S,
        naive_start: Option<&str>,
    ) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("event_id", &self.event_id)?;
        map.serialize_entry("timestamp", &IsoTime(self.timestamp.unwrap_or_default()))?;
        let Some(kind) = &self.event_type else {
            return map.end();
        };

        match kind {
            Event::ExecutionStarted(e) => {
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("version", &e.version)?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry(
                    "orchestration_instance",
                    &e.orchestration_instance.as_ref().map(instance),
                )?;
                map.serialize_entry("parent_instance", &e.parent_instance.as_ref().map(parent))?;
                if let Some(time) = naive_start {
                    map.serialize_entry("scheduled_start_timestamp", time)?;
                } else {
                    map.serialize_entry(
                        "scheduled_start_timestamp",
                        &e.scheduled_start_timestamp.map(IsoTime),
                    )?;
                }
                map.serialize_entry(
                    "parent_trace_context",
                    &e.parent_trace_context.as_ref().map(trace),
                )?;
                map.serialize_entry("orchestration_span_id", &e.orchestration_span_id)?;
                if naive_start.is_some() && !e.tags.is_empty() {
                    let ordered: std::collections::BTreeMap<_, _> = e.tags.iter().collect();
                    map.serialize_entry("tags", &ordered)?;
                } else {
                    map.serialize_entry("tags", &tags(&e.tags))?;
                }
            }
            Event::ExecutionCompleted(e) => {
                map.serialize_entry("orchestration_status", &e.orchestration_status)?;
                map.serialize_entry("result", &e.result)?;
                map.serialize_entry(
                    "failure_details",
                    &e.failure_details.as_ref().map(HistoryFailure),
                )?;
            }
            Event::ExecutionTerminated(e) => {
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry("recurse", &e.recurse)?;
            }
            Event::TaskScheduled(e) => {
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("version", &e.version)?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry(
                    "parent_trace_context",
                    &e.parent_trace_context.as_ref().map(trace),
                )?;
                map.serialize_entry("tags", &tags(&e.tags))?;
            }
            Event::TaskCompleted(e) => {
                map.serialize_entry("task_scheduled_id", &e.task_scheduled_id)?;
                map.serialize_entry("result", &e.result)?;
            }
            Event::TaskFailed(e) => {
                map.serialize_entry("task_scheduled_id", &e.task_scheduled_id)?;
                map.serialize_entry(
                    "failure_details",
                    &e.failure_details.as_ref().map(HistoryFailure),
                )?;
            }
            Event::SubOrchestrationInstanceCreated(e) => {
                map.serialize_entry("instance_id", &e.instance_id)?;
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("version", &e.version)?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry(
                    "parent_trace_context",
                    &e.parent_trace_context.as_ref().map(trace),
                )?;
                map.serialize_entry("tags", &tags(&e.tags))?;
            }
            Event::SubOrchestrationInstanceCompleted(e) => {
                map.serialize_entry("task_scheduled_id", &e.task_scheduled_id)?;
                map.serialize_entry("result", &e.result)?;
            }
            Event::SubOrchestrationInstanceFailed(e) => {
                map.serialize_entry("task_scheduled_id", &e.task_scheduled_id)?;
                map.serialize_entry(
                    "failure_details",
                    &e.failure_details.as_ref().map(HistoryFailure),
                )?;
            }
            Event::TimerCreated(e) => {
                map.serialize_entry("fire_at", &IsoTime(e.fire_at.unwrap_or_default()))?;
            }
            Event::TimerFired(e) => {
                map.serialize_entry("fire_at", &IsoTime(e.fire_at.unwrap_or_default()))?;
                map.serialize_entry("timer_id", &e.timer_id)?;
            }
            Event::OrchestratorStarted(_) | Event::OrchestratorCompleted(_) => {}
            Event::EventSent(e) => {
                map.serialize_entry("instance_id", &e.instance_id)?;
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("input", &e.input)?;
            }
            Event::EventRaised(e) => {
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("input", &e.input)?;
            }
            Event::GenericEvent(e) => map.serialize_entry("data", &e.data)?,
            Event::HistoryState(e) => {
                let fields =
                    state_fields(e.orchestration_state.as_ref()).map_err(S::Error::custom)?;
                map.serialize_entry("orchestration_state", &fields)?;
            }
            Event::ContinueAsNew(e) => map.serialize_entry("input", &e.input)?,
            Event::ExecutionSuspended(e) => map.serialize_entry("input", &e.input)?,
            Event::ExecutionResumed(e) => map.serialize_entry("input", &e.input)?,
            Event::EntityOperationSignaled(e) => {
                map.serialize_entry("request_id", &e.request_id)?;
                map.serialize_entry("operation", &e.operation)?;
                map.serialize_entry("scheduled_time", &e.scheduled_time.map(IsoTime))?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry("target_instance_id", &e.target_instance_id)?;
            }
            Event::EntityOperationCalled(e) => {
                map.serialize_entry("request_id", &e.request_id)?;
                map.serialize_entry("operation", &e.operation)?;
                map.serialize_entry("scheduled_time", &e.scheduled_time.map(IsoTime))?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry("parent_instance_id", &e.parent_instance_id)?;
                map.serialize_entry("parent_execution_id", &e.parent_execution_id)?;
                map.serialize_entry("target_instance_id", &e.target_instance_id)?;
            }
            Event::EntityOperationCompleted(e) => {
                map.serialize_entry("request_id", &e.request_id)?;
                map.serialize_entry("output", &e.output)?;
            }
            Event::EntityOperationFailed(e) => {
                map.serialize_entry("request_id", &e.request_id)?;
                map.serialize_entry(
                    "failure_details",
                    &e.failure_details.as_ref().map(HistoryFailure),
                )?;
            }
            Event::EntityLockRequested(e) => {
                map.serialize_entry("critical_section_id", &e.critical_section_id)?;
                map.serialize_entry("lock_set", &e.lock_set)?;
                map.serialize_entry("position", &e.position)?;
                map.serialize_entry("parent_instance_id", &e.parent_instance_id)?;
            }
            Event::EntityLockGranted(e) => {
                map.serialize_entry("critical_section_id", &e.critical_section_id)?;
            }
            Event::EntityUnlockSent(e) => {
                map.serialize_entry("critical_section_id", &e.critical_section_id)?;
                map.serialize_entry("parent_instance_id", &e.parent_instance_id)?;
                map.serialize_entry("target_instance_id", &e.target_instance_id)?;
            }
            Event::ExecutionRewound(e) => {
                map.serialize_entry("reason", &e.reason)?;
                map.serialize_entry("parent_execution_id", &e.parent_execution_id)?;
                map.serialize_entry("instance_id", &e.instance_id)?;
                map.serialize_entry(
                    "parent_trace_context",
                    &e.parent_trace_context.as_ref().map(trace),
                )?;
                map.serialize_entry("name", &e.name)?;
                map.serialize_entry("version", &e.version)?;
                map.serialize_entry("input", &e.input)?;
                map.serialize_entry("parent_instance", &e.parent_instance.as_ref().map(parent))?;
                map.serialize_entry("tags", &tags(&e.tags))?;
            }
        }
        map.end()
    }
}
