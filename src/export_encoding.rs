//! Python history-export archives and lifecycle validation.
//!
//! Use [serialize_history] on a single ordered history. The Python JSONL
//! representation includes a metadata header and uses HTTP gzip content coding.
//! The Go worker has its own storage protocol and lifecycle operation names.

use crate::{
    export_client::ExportError,
    export_models::{
        ExportFormat, ExportFormatKind as Kind, ExportJobStatus as Status, ExportTime,
    },
    wire::{
        HistoryEvent, OrchestrationState, OrchestrationStatus, TaskFailureDetails,
        history_event::EventType as Event,
    },
};
use Status::{Active, Completed, Failed};
use anyhow::{Context as _, Result, ensure};
use chrono::DateTime;
use prost_types::Timestamp;
use serde_json::{Map, Value, json};

/// Media type of the decoded export.
#[must_use]
pub fn content_type_for(format: &ExportFormat) -> &'static str {
    match format.kind {
        Kind::Json => "application/json",
        Kind::JsonlGzip => "application/x-ndjson",
    }
}

/// HTTP content coding, omitted for plain JSON.
#[must_use]
pub fn content_encoding_for(format: &ExportFormat) -> Option<&'static str> {
    match format.kind {
        Kind::Json => None,
        Kind::JsonlGzip => Some("gzip"),
    }
}

/// Filename suffix, including the initial dot.
#[must_use]
pub fn file_extension_for(format: &ExportFormat) -> &'static str {
    match format.kind {
        Kind::Json => ".json",
        Kind::JsonlGzip => ".jsonl.gz",
    }
}

fn discriminator(event: &Event) -> &'static str {
    match event {
        Event::ExecutionStarted(_) => "ExecutionStartedEvent",
        Event::ExecutionCompleted(_) => "ExecutionCompletedEvent",
        Event::ExecutionTerminated(_) => "ExecutionTerminatedEvent",
        Event::TaskScheduled(_) => "TaskScheduledEvent",
        Event::TaskCompleted(_) => "TaskCompletedEvent",
        Event::TaskFailed(_) => "TaskFailedEvent",
        Event::SubOrchestrationInstanceCreated(_) => "SubOrchestrationInstanceCreatedEvent",
        Event::SubOrchestrationInstanceCompleted(_) => "SubOrchestrationInstanceCompletedEvent",
        Event::SubOrchestrationInstanceFailed(_) => "SubOrchestrationInstanceFailedEvent",
        Event::TimerCreated(_) => "TimerCreatedEvent",
        Event::TimerFired(_) => "TimerFiredEvent",
        Event::OrchestratorStarted(_) => "OrchestratorStartedEvent",
        Event::OrchestratorCompleted(_) => "OrchestratorCompletedEvent",
        Event::EventSent(_) => "EventSentEvent",
        Event::EventRaised(_) => "EventRaisedEvent",
        Event::GenericEvent(_) => "GenericEvent",
        Event::HistoryState(_) => "HistoryStateEvent",
        Event::ContinueAsNew(_) => "ContinueAsNewEvent",
        Event::ExecutionSuspended(_) => "ExecutionSuspendedEvent",
        Event::ExecutionResumed(_) => "ExecutionResumedEvent",
        Event::EntityOperationSignaled(_) => "EntityOperationSignaledEvent",
        Event::EntityOperationCalled(_) => "EntityOperationCalledEvent",
        Event::EntityOperationCompleted(_) => "EntityOperationCompletedEvent",
        Event::EntityOperationFailed(_) => "EntityOperationFailedEvent",
        Event::EntityLockRequested(_) => "EntityLockRequestedEvent",
        Event::EntityLockGranted(_) => "EntityLockGrantedEvent",
        Event::EntityUnlockSent(_) => "EntityUnlockSentEvent",
        Event::ExecutionRewound(_) => "ExecutionRewoundEvent",
    }
}

/// Add the Python event class discriminator to the SDK's flat history projection.
///
/// # Errors
/// Propagates [HistoryEvent::to_dict] failures.
pub fn event_to_dict(event: &HistoryEvent) -> Result<Value> {
    let mut row = event.to_dict()?;
    row["event_type"] = event
        .event_type
        .as_ref()
        .map_or("HistoryEvent", discriminator)
        .into();
    Ok(row)
}

pub(crate) fn utc(time: Option<Timestamp>) -> Result<Option<ExportTime>> {
    time.map(|stamp| {
        ensure!(
            (-62_135_596_800..=253_402_300_799).contains(&stamp.seconds)
                && (0..1_000_000_000).contains(&stamp.nanos),
            "invalid export timestamp"
        );
        let instant = DateTime::from_timestamp(stamp.seconds, stamp.nanos.try_into()?)
            .context("invalid export time")?;
        Ok(ExportTime::from(instant))
    })
    .transpose()
}

fn failure_dict(details: &TaskFailureDetails) -> Value {
    json!({
        "message":details.error_message,
        "error_type":details.error_type,
        "stack_trace":details.stack_trace,
        "inner_failure":details.inner_failure.as_deref().map(failure_dict),
        "properties":details.to_json_properties()
    })
}

/// Project state onto the Python metadata fields without decoding payload strings.
///
/// # Errors
/// Rejects invalid status codes or invalid protobuf times.
pub fn orchestration_state_to_dict(state: &OrchestrationState) -> Result<Value> {
    let status = OrchestrationStatus::try_from(state.orchestration_status)?;
    let name = status
        .as_str_name()
        .strip_prefix("ORCHESTRATION_STATUS_")
        .context("unknown orchestration status prefix")?;
    Ok(json!({
        "instance_id":state.instance_id,
        "name":state.name,
        "runtime_status":name,
        "created_at":utc(state.created_timestamp)?,
        "last_updated_at":utc(state.last_updated_timestamp)?,
        "serialized_input":state.input,
        "serialized_output":state.output,
        "serialized_custom_status":state.custom_status,
        "failure_details":state.failure_details.as_ref().map(failure_dict)
    }))
}

/// Encode a compact UTF-8 JSON document or a gzip member containing JSON lines.
/// The first line of a JSONL export is always the metadata record.
/// Gzip uses stored blocks, so consumers can decompress it without a dictionary.
/// No reduction in size is guaranteed.
///
/// # Errors
/// Returns an error if a history record cannot be represented as JSON.
pub fn serialize_history(
    events: &[HistoryEvent],
    instance_id: &str,
    format: &ExportFormat,
    metadata: Option<&Map<String, Value>>,
) -> Result<Vec<u8>> {
    let mut header = json!({"instance_id":instance_id, "schema_version":format.schema_version});
    if let Some(metadata) = metadata {
        header["metadata"] = Value::Object(metadata.clone());
    }
    match format.kind {
        Kind::Json => {
            header["events"] =
                Value::Array(events.iter().map(event_to_dict).collect::<Result<_>>()?);
            header.sort_all_objects();
            Ok(serde_json::to_vec(&header)?)
        }
        Kind::JsonlGzip => {
            header["kind"] = "metadata".into();
            let mut body = Vec::new();
            for record in std::iter::once(Ok(header)).chain(events.iter().map(event_to_dict)) {
                let mut row = record?;
                row.sort_all_objects();
                serde_json::to_writer(&mut body, &row)?;
                body.push(b'\n');
            }
            Ok(gzip(&body))
        }
    }
}

// RFC 1952, fixed mtime and no OS-specific fields. The export storage worker's
// streaming encoder is private to its asynchronous upload implementation.
pub(crate) fn gzip(body: &[u8]) -> Vec<u8> {
    const BLOCK: usize = u16::MAX as usize;
    let mut output = Vec::with_capacity(18 + body.len() + 5 * body.len().div_ceil(BLOCK));
    output.extend_from_slice(&[31, 139, 8, 0, 0, 0, 0, 0, 0, 255]);
    if body.is_empty() {
        output.extend_from_slice(&[1, 0, 0, 255, 255]);
    }
    let mut blocks = body.chunks(BLOCK).peekable();
    while let Some(block) = blocks.next() {
        let len = block.len() as u16;
        output.push(u8::from(blocks.peek().is_none()));
        output.extend_from_slice(&len.to_le_bytes());
        output.extend_from_slice(&(!len).to_le_bytes());
        output.extend_from_slice(block);
    }
    output.extend_from_slice(&crc32(body).to_le_bytes());
    // ISIZE is defined modulo 2^32.
    output.extend_from_slice(&(body.len() as u32).to_le_bytes());
    output
}

pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut value = i as u32;
            let mut bit = 0;
            while bit < 8 {
                value = (value >> 1) ^ if value & 1 == 0 { 0 } else { 0xedb8_8320 };
                bit += 1;
            }
            table[i] = value;
            i += 1;
        }
        table
    };
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc = (crc >> 8) ^ TABLE[usize::from(crc as u8 ^ byte)];
    }
    !crc
}

/// Allowed Python operation, previous status and next status triples.
/// Missing state is distinct from the Go-only pending status.
pub const TRANSITIONS: &[(&str, Option<Status>, Status)] = &[
    ("create", None, Active),
    ("create", Some(Failed), Active),
    ("create", Some(Completed), Active),
    ("commit_checkpoint", Some(Active), Active),
    ("commit_checkpoint", Some(Active), Failed),
    ("mark_completed", Some(Active), Completed),
    ("mark_failed", Some(Active), Failed),
    ("mark_failed", Some(Failed), Failed),
];

/// Check a Python entity operation before applying a lifecycle change.
#[must_use]
pub fn is_valid_transition(operation: &str, from: Option<Status>, to: Status) -> bool {
    TRANSITIONS.contains(&(operation, from, to))
}

/// Require a legal lifecycle transition.
///
/// # Errors
/// Returns [ExportError::InvalidTransition] with the rejected edge and job ID.
pub fn assert_valid_transition(
    operation: &str,
    from: Option<Status>,
    to: Status,
    job_id: Option<&str>,
) -> Result<(), ExportError> {
    if is_valid_transition(operation, from, to) {
        Ok(())
    } else {
        Err(ExportError::InvalidTransition {
            job_id: job_id.unwrap_or_default().into(),
            operation: operation.into(),
            from,
            to: Some(to),
        })
    }
}

const BASE: &str = "durabletask.extensions.history_export.exceptions.ExportJobError";
const INVALID: &str =
    "durabletask.extensions.history_export.exceptions.ExportJobInvalidTransitionError";
const MISSING: &str = "durabletask.extensions.history_export.exceptions.ExportJobNotFoundError";

/// Python inheritance edges for [TaskFailureDetails::is_python_exception].
pub const EXPORT_EXCEPTION_BASES: &[(&str, &str)] = &[
    ("builtins.Exception", BASE),
    (BASE, INVALID),
    (BASE, MISSING),
    ("builtins.ValueError", INVALID),
    ("builtins.LookupError", MISSING),
];

/// Project a client job error to its Python failure type and diagnostic fields.
/// Empty job identifiers represent errors without a particular job.
#[must_use]
pub fn python_failure(error: &ExportError) -> TaskFailureDetails {
    let mut failure = TaskFailureDetails {
        error_message: error.to_string(),
        ..Default::default()
    };
    let (class, id) = match error {
        ExportError::NotFound(id) => (MISSING, id),
        ExportError::InvalidTransition {
            job_id,
            operation,
            from,
            to,
        } => {
            failure
                .properties
                .insert("operation".into(), operation.clone().into());
            for (field, status) in [("from_status", from), ("to_status", to)] {
                if let Some(status) = status {
                    failure
                        .properties
                        .insert(field.into(), format!("{status:?}").into());
                }
            }
            (INVALID, job_id)
        }
        ExportError::TimedOut(id)
        | ExportError::Validation { job_id: id, .. }
        | ExportError::Operation { job_id: id, .. } => (BASE, id),
    };
    failure.error_type = class.into();
    if !id.is_empty() {
        failure
            .properties
            .insert("job_id".into(), id.clone().into());
    }
    failure
}
