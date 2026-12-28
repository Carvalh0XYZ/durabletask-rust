//! Stream a Go history export activity into an injected, transactional sink.
//!
//! The sink controls destination authorization. An upload must discard its
//! staged bytes on drop and replace the previous object only on successful commit.
//!
//! # Examples
//!
//! ```no_run
//! use durabletask::{Client, HistoryQuery, export_client::storage::{ExportRequest, ExportSink}};
//! # async fn export(client: &mut Client, sink: &mut impl ExportSink, input: &str) -> anyhow::Result<()> {
//! let request: ExportRequest = serde_json::from_str(input)?;
//! let limits = HistoryQuery::new("", 0, 0)?;
//! let result = request.execute(client, sink, &limits).await?;
//! let output = serde_json::to_string(&result)?;
//! # let _ = output;
//! # Ok(()) }
//! ```
// Adapted from Microsoft durabletask-go/exporthistory/{activities,storage,models}.go
// and internal/historyconv/history.go. See licenses/go.txt.

use super::{
    ExportError, GO_ZERO, invalid,
    snapshot::{GoExportDestination, GoExportFormat},
    validate_destination,
};
use crate::{
    Client, HistoryError, HistoryQuery,
    export_models::{ExportDestination, ExportFormat, ExportFormatKind as Kind},
    streamed_history::HistoryStream,
    wire::{
        HistoryChunk, HistoryEvent, OrchestrationState, OrchestrationStatus as Status,
        ParentInstanceInfo, StreamInstanceHistoryRequest, TaskFailureDetails, TraceContext,
        history_event::EventType as Event,
    },
};
use anyhow::{Context as _, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt::Write as _};

/// The activity name used by the Go export driver.
pub const EXPORT_INSTANCE_HISTORY_ACTIVITY: &str = "ExportInstanceHistoryActivity";

/// Metadata for a single immutable upload attempt. There is no HTTP content coding.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExportObject {
    /// Requested container. The sink must authorize this destination.
    pub container: String,
    /// Relative path, including the prefix.
    pub name: String,
    /// Either application/json or application/gzip.
    pub content_type: &'static str,
    /// Original instance identifier.
    pub instance_id: String,
    /// Execution pinned on the source read.
    pub execution_id: String,
    /// Schema version supplied by the activity.
    pub schema_version: String,
}

impl ExportObject {
    /// Encode both identifiers for Azure metadata headers without padding.
    ///
    /// A sink must also validate the schema version against its header rules.
    #[must_use]
    pub fn azure_metadata(&self) -> BTreeMap<&'static str, String> {
        BTreeMap::from([
            (
                "instanceIdBase64",
                URL_SAFE_NO_PAD.encode(self.instance_id.as_bytes()),
            ),
            (
                "executionIdBase64",
                URL_SAFE_NO_PAD.encode(self.execution_id.as_bytes()),
            ),
            ("schemaVersion", self.schema_version.clone()),
        ])
    }
}

/// Backend for a single execution's history. Each retry opens a new stream.
pub trait ExportSource: Send {
    /// A sequential stream whose final RPC status determines success.
    type Stream: HistoryStream;

    /// Return None only for a missing instance.
    ///
    /// # Errors
    /// Propagate authorization and metadata failures.
    fn metadata(
        &mut self,
        id: &str,
    ) -> impl Future<Output = Result<Option<OrchestrationState>>> + Send;

    /// Open a history read pinned to the metadata execution.
    ///
    /// # Errors
    /// Propagate request and stream opening failures.
    fn open(
        &mut self,
        request: StreamInstanceHistoryRequest,
    ) -> impl Future<Output = Result<Self::Stream>> + Send;
}

impl ExportSource for Client {
    type Stream = tonic::Streaming<HistoryChunk>;

    async fn metadata(&mut self, id: &str) -> Result<Option<OrchestrationState>> {
        self.get(id, false).await
    }

    async fn open(&mut self, body: StreamInstanceHistoryRequest) -> Result<Self::Stream> {
        let request = self.request(body).await?;
        Ok(self
            .rpc
            .stream_instance_history(request)
            .await?
            .into_inner())
    }
}

/// Create a private staging area per attempt. Concurrent writers must not share it.
pub trait ExportSink: Send {
    /// The staging handle can borrow the sink until commit or cancellation.
    type Upload<'a>: ExportUpload
    where
        Self: 'a;

    /// Authorize the requested destination and start an unpublished upload.
    ///
    /// # Errors
    /// Reject disallowed destinations and propagate initialization failures.
    fn begin(
        &mut self,
        object: ExportObject,
    ) -> impl Future<Output = Result<Self::Upload<'_>>> + Send;
}

/// Dropping an unfinished upload must leave previously committed data intact.
pub trait ExportUpload: Send {
    /// Stage all bytes in order, applying backpressure to the producer.
    ///
    /// # Errors
    /// Return an error if any byte cannot be staged.
    fn write(&mut self, bytes: &[u8]) -> impl Future<Output = Result<()>> + Send;

    /// Publish the completed object in one operation.
    ///
    /// # Errors
    /// Propagate publication errors. Do not publish partial data.
    fn commit(self) -> impl Future<Output = Result<()>> + Send;
}

/// Go activity input, validated at deserialization.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "ActivityInput")]
pub struct ExportRequest {
    instance_id: String,
    destination: ExportDestination,
    format: ExportFormat,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ActivityInput {
    instance_id: String,
    destination: GoExportDestination,
    format: GoExportFormat,
}

impl TryFrom<ActivityInput> for ExportRequest {
    type Error = anyhow::Error;

    fn try_from(input: ActivityInput) -> Result<Self> {
        let destination = ExportDestination::new(
            input.destination.container.unwrap_or_default(),
            input.destination.prefix,
        )?;
        Self::new(
            input.instance_id,
            destination,
            ExportFormat {
                kind: input.format.kind.unwrap_or_default(),
                schema_version: input.format.schema_version.unwrap_or_default(),
            },
        )
    }
}

/// Go activity result. Transport and storage failures are returned as activity errors.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
pub struct ExportResult {
    /// Requested instance ID.
    pub instance_id: String,
    /// Archived execution, absent on a skip.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub execution_id: String,
    /// True for successful writes and successful skips.
    pub success: bool,
    /// Reason a missing or restarted instance was skipped.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub skip_reason: String,
    /// Diagnostic reported by an upstream worker.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// Object path relative to the destination container.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub blob_path: String,
    /// Number of events committed.
    #[serde(default, skip_serializing_if = "zero")]
    pub event_count: usize,
}

fn zero(count: &usize) -> bool {
    *count == 0
}

/// Join the prefix and filename with one slash, without interpreting the filename.
#[must_use]
pub fn blob_path(prefix: &str, name: &str) -> String {
    match prefix.trim_end_matches('/') {
        "" => name.to_owned(),
        path => format!("{path}/{name}"),
    }
}

/// Check the storage object name separately from the job's destination prefix.
///
/// # Errors
/// Returns [`ExportError::Validation`] for an invalid path or more than 1,024 bytes.
pub fn validate_blob_name(name: &str) -> Result<(), ExportError> {
    if name.is_empty()
        || name.len() > 1024
        || name.starts_with('/')
        || name.ends_with('/')
        || name.contains(['\0', '\r', '\n', '\t', '\\'])
    {
        return Err(invalid("", "invalid export object name"));
    }
    Ok(())
}

fn rfc3339_nano(time: DateTime<Utc>) -> String {
    let mut text = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    if time.timestamp_subsec_nanos() != 0 {
        let fraction = format!("{:09}", time.timestamp_subsec_nanos());
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    text.push('Z');
    text
}

fn time(value: Option<Timestamp>) -> Result<DateTime<Utc>> {
    let Some(value) = value else {
        return Ok(GO_ZERO);
    };
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&value.seconds)
            && (0..1_000_000_000).contains(&value.nanos),
        "invalid history timestamp"
    );
    DateTime::from_timestamp(value.seconds, u32::try_from(value.nanos)?)
        .context("invalid history timestamp")
}

/// Derive the stable Go export filename from UTC completion time and instance ID.
#[must_use]
pub fn blob_object_name(completed_at: DateTime<Utc>, instance_id: &str, kind: Kind) -> String {
    let key = format!("{}|{instance_id}", rfc3339_nano(completed_at));
    let mut name = String::with_capacity(73);
    for byte in digest(&SHA256, key.as_bytes()).as_ref() {
        write!(name, "{byte:02x}").expect("formatting into String cannot fail");
    }
    name.push_str(match kind {
        Kind::Json => ".json",
        Kind::JsonlGzip => ".jsonl.gz",
    });
    name
}

/// The action selected by a single metadata read.
#[derive(Debug)]
pub enum PreparedExport {
    /// Nothing remains to export.
    Skip(ExportResult),
    /// The object and its matching pinned history read.
    Read {
        /// Destination metadata.
        object: ExportObject,
        /// Read request scoped to this attempt.
        request: StreamInstanceHistoryRequest,
    },
}

impl ExportRequest {
    /// Build a request for a single instance.
    ///
    /// # Errors
    /// Rejects an empty ID, invalid container or unsafe prefix.
    pub fn new(
        instance_id: String,
        destination: ExportDestination,
        format: ExportFormat,
    ) -> Result<Self> {
        if instance_id.is_empty() {
            return Err(invalid("", "export request instance ID is required").into());
        }
        validate_destination(
            "",
            destination.container(),
            destination.prefix.as_deref().unwrap_or_default(),
        )?;
        Ok(Self {
            instance_id,
            destination,
            format,
        })
    }

    fn skipped(&self, reason: &str) -> ExportResult {
        ExportResult {
            instance_id: self.instance_id.clone(),
            success: true,
            skip_reason: format!("instance {} {reason}", self.instance_id),
            ..Default::default()
        }
    }

    /// Bind one metadata response to the read and upload for this attempt.
    ///
    /// # Errors
    /// Propagates metadata failures other than missing instances and rejects
    /// inconsistent identities, invalid timestamps and invalid object names.
    pub fn prepare(
        &self,
        metadata: Result<Option<OrchestrationState>>,
        limits: &HistoryQuery,
    ) -> Result<PreparedExport> {
        let id = &self.instance_id;
        let state = match metadata {
            Ok(Some(state)) => state,
            Ok(None) => return Ok(PreparedExport::Skip(self.skipped("not found"))),
            Err(error)
                if error
                    .downcast_ref::<tonic::Status>()
                    .is_some_and(|status| status.code() == tonic::Code::NotFound) =>
            {
                return Ok(PreparedExport::Skip(self.skipped("not found")));
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("failed to read instance {id} metadata"));
            }
        };
        ensure!(
            state.instance_id == id.as_str(),
            "unexpected instance in export metadata"
        );
        if !matches!(
            Status::try_from(state.orchestration_status),
            Ok(Status::Completed | Status::Failed | Status::Terminated)
        ) {
            return Ok(PreparedExport::Skip(
                self.skipped("is not in a completed state"),
            ));
        }
        let execution = state
            .execution_id
            .filter(|s| !s.is_empty())
            .context("instance metadata is missing an execution ID")?;
        let mut completed = time(state.completed_timestamp)?;
        if completed == GO_ZERO {
            completed = time(state.last_updated_timestamp)?;
        }
        let name = blob_object_name(completed, id, self.format.kind);
        let path = blob_path(
            self.destination.prefix.as_deref().unwrap_or_default(),
            &name,
        );
        validate_blob_name(&path)?;
        let object = ExportObject {
            container: self.destination.container().to_owned(),
            name: path,
            content_type: match self.format.kind {
                Kind::Json => "application/json",
                Kind::JsonlGzip => "application/gzip",
            },
            instance_id: id.clone(),
            execution_id: execution.clone(),
            schema_version: self.format.schema_version.clone(),
        };
        let mut request = limits.request(id)?;
        request.execution_id = Some(execution);

        Ok(PreparedExport::Read { object, request })
    }

    /// Export the current terminal execution using the supplied history budgets.
    ///
    /// The activity overrides the query's execution selector for this attempt.
    /// A bounded queue connects the source and sink. Cancellation drops both.
    ///
    /// # Errors
    /// Returns source, identity, limit, serialization, staging and commit errors.
    /// A missing or no-longer-terminal instance is a successful skip.
    pub async fn execute(
        &self,
        source: &mut impl ExportSource,
        sink: &mut impl ExportSink,
        limits: &HistoryQuery,
    ) -> Result<ExportResult> {
        let id = &self.instance_id;
        let (object, request) = match self.prepare(source.metadata(id).await, limits)? {
            PreparedExport::Skip(result) => return Ok(result),
            PreparedExport::Read { object, request } => (object, request),
        };
        let execution = object.execution_id.clone();
        let path = object.name.clone();
        let event_count = async {
            let upload = sink.begin(object).await?;
            let stream = source.open(request).await?;
            crate::export_stream::write_stream(
                stream,
                upload,
                self.format.kind,
                limits,
                (id, &execution),
            )
            .await
        }
        .await
        .with_context(|| format!("failed to export instance {id} history"))?;
        Ok(ExportResult {
            instance_id: id.clone(),
            execution_id: execution,
            success: true,
            blob_path: path,
            event_count,
            ..Default::default()
        })
    }
}

// RFC 1952 with RFC 1951 stored blocks. This keeps the SDK dependency-free
// for gzip framing, without buffering the archive or promising a size reduction.
pub(crate) const GZIP_HEADER: [u8; 10] = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255];

const CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ if crc & 1 == 0 { 0 } else { 0xedb8_8320 };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

#[derive(Default)]
pub(crate) struct Gzip {
    checksum: u32,
    size: u32,
}

impl Gzip {
    pub(crate) async fn stage(
        &mut self,
        upload: &crate::export_stream::Pipe,
        bytes: &[u8],
    ) -> Result<()> {
        for block in bytes.chunks(usize::from(u16::MAX)) {
            let len = u16::try_from(block.len())?;
            let [lo, hi] = len.to_le_bytes();
            upload.write(&[0, lo, hi, !lo, !hi]).await?;
            upload.write(block).await?;
            self.size = self.size.wrapping_add(u32::from(len));
            let mut crc = !self.checksum;
            for &byte in block {
                crc = (crc >> 8) ^ CRC_TABLE[usize::from(crc as u8 ^ byte)];
            }
            self.checksum = !crc;
        }
        Ok(())
    }

    pub(crate) fn trailer(&self) -> [u8; 13] {
        // End with a final empty stored block, then little-endian CRC32 and ISIZE.
        let mut tail = [1, 0, 0, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0];
        tail[5..9].copy_from_slice(&self.checksum.to_le_bytes());
        tail[9..].copy_from_slice(&self.size.to_le_bytes());
        tail
    }
}

fn instant(timestamp: Option<Timestamp>) -> Result<String> {
    Ok(rfc3339_nano(time(timestamp)?))
}

// Go omits optional empty scalar values. Apply this only to the current
// record, never recursively to user-provided maps or serialized payloads.
fn optional_fields(mut fields: Value) -> Value {
    if let Value::Object(map) = &mut fields {
        map.retain(|_, v| !v.is_null() && v.as_str() != Some(""));
    }
    fields
}

fn parent(info: Option<&ParentInstanceInfo>) -> Option<Value> {
    info.map(|p| {
        let instance = p.orchestration_instance.as_ref();
        optional_fields(json!({
            "name":p.name, "version":p.version, "taskScheduledId":p.task_scheduled_id,
            "instanceId":instance.map(|i| &i.instance_id),
            "executionId":instance.and_then(|i| i.execution_id.as_deref()),
        }))
    })
}

#[expect(
    deprecated,
    reason = "the Go history schema preserves the original span ID"
)]
fn trace(context: Option<&TraceContext>) -> Option<Value> {
    context.map(|t| {
        optional_fields(json!({
            "traceParent":t.trace_parent, "traceState":t.trace_state, "spanId":t.span_id,
        }))
    })
}

fn valid_property(value: &prost_types::Value) -> bool {
    use prost_types::value::Kind as Property;
    match &value.kind {
        Some(Property::NumberValue(n)) => n.is_finite(),
        Some(Property::ListValue(values)) => values.values.iter().all(valid_property),
        Some(Property::StructValue(values)) => values.fields.values().all(valid_property),
        Some(Property::BoolValue(_) | Property::StringValue(_) | Property::NullValue(_)) | None => {
            true
        }
    }
}

fn failure(details: Option<&TaskFailureDetails>) -> Result<Value> {
    let Some(details) = details else {
        return Ok(Value::Null);
    };
    ensure!(
        details.properties.values().all(valid_property),
        "non-finite history failure property"
    );
    let mut result = optional_fields(json!({
        "stackTrace":details.stack_trace, "innerFailure":failure(details.inner_failure.as_deref())?,
        "properties":details.to_json_properties(),
    }));
    result["type"] = json!(details.error_type);
    result["message"] = json!(details.error_message);
    if details.is_non_retriable {
        result["isNonRetriable"] = Value::Bool(true);
    }
    Ok(result)
}

fn state_record(state: &OrchestrationState) -> Result<Value> {
    let status = Status::try_from(state.orchestration_status)
        .map(|s| {
            s.as_str_name()
                .trim_start_matches("ORCHESTRATION_STATUS_")
                .to_owned()
        })
        .unwrap_or_else(|_| state.orchestration_status.to_string());
    let mut result = optional_fields(json!({
        "version":state.version, "executionId":state.execution_id,
        "parentInstanceId":state.parent_instance_id,
        "serializedInput":state.input, "serializedOutput":state.output,
        "serializedCustomStatus":state.custom_status,
        "failureDetails":failure(state.failure_details.as_ref())?,
        "scheduledStartAt":state.scheduled_start_timestamp.map(|t| instant(Some(t))).transpose()?,
        "completedAt":state.completed_timestamp.map(|t| instant(Some(t))).transpose()?,
    }));
    result["id"] = json!(state.instance_id);
    result["name"] = json!(state.name);
    result["status"] = json!(status);
    result["createdAt"] = json!(instant(state.created_timestamp)?);
    result["lastUpdatedAt"] = json!(instant(state.last_updated_timestamp)?);
    let tags = crate::user_tags(&state.tags);
    if !tags.is_empty() {
        result["tags"] = json!(tags);
    }
    Ok(result)
}

fn tagged(event: &HistoryEvent, fields: Value) -> Value {
    let mut fields = optional_fields(fields);
    let tags = event.user_tags();
    let context = event.context_fields();
    if !tags.is_empty() {
        fields["tags"] = json!(tags);
    }
    if !context.is_empty() {
        fields["contextFields"] = json!(context);
    }
    fields
}

fn entity(mut fields: Value, scheduled: Option<Timestamp>) -> Result<Value> {
    fields["scheduledAt"] = json!(instant(scheduled)?);
    Ok(optional_fields(fields))
}

fn payload(value: &Option<String>) -> Value {
    optional_fields(json!({"serializedInput":value}))
}

// The existing HistoryEvent serializer targets Python. The Go archive instead
// stores one typed envelope and at most one nested detail object.
pub(crate) fn encode_event(event: &HistoryEvent, current: &str, out: &mut Vec<u8>) -> Result<()> {
    let (kind, detail) = match event.event_type.as_ref() {
        None => ("Unknown", Value::Null),
        Some(Event::ExecutionStarted(e)) => {
            let identity = e
                .orchestration_instance
                .as_ref()
                .ok_or(HistoryError::ExecutionMismatch)?;
            let mut body = tagged(
                event,
                json!({
                    "version":e.version, "executionId":identity.execution_id,
                    "serializedInput":e.input, "scheduledStartAt":instant(e.scheduled_start_timestamp)?,
                    "parent":parent(e.parent_instance.as_ref()),
                    "parentTraceContext":trace(e.parent_trace_context.as_ref()),
                    "orchestrationSpanId":e.orchestration_span_id,
                }),
            );
            body["name"] = json!(e.name);
            body["instanceId"] = json!(identity.instance_id);
            ("ExecutionStarted", body)
        }
        Some(Event::ExecutionCompleted(e)) => (
            "ExecutionCompleted",
            optional_fields(json!({
                "runtimeStatus":e.orchestration_status, "serializedResult":e.result,
                "failureDetails":failure(e.failure_details.as_ref())?,
            })),
        ),
        Some(Event::ExecutionTerminated(e)) => (
            "ExecutionTerminated",
            optional_fields(json!({"serializedInput":e.input, "recursive":e.recurse})),
        ),
        Some(Event::TaskScheduled(e)) => {
            let mut body = tagged(
                event,
                json!({
                    "version":e.version, "serializedInput":e.input,
                    "parentTraceContext":trace(e.parent_trace_context.as_ref()),
                }),
            );
            body["name"] = json!(e.name);
            ("TaskScheduled", body)
        }
        Some(Event::TaskCompleted(e)) => (
            "TaskCompleted",
            optional_fields(
                json!({"taskScheduledId":e.task_scheduled_id,"serializedResult":e.result}),
            ),
        ),
        Some(Event::TaskFailed(e)) => (
            "TaskFailed",
            optional_fields(
                json!({"taskScheduledId":e.task_scheduled_id,"failureDetails":failure(e.failure_details.as_ref())?}),
            ),
        ),
        Some(Event::SubOrchestrationInstanceCreated(e)) => {
            let mut body = tagged(
                event,
                json!({
                    "version":e.version, "serializedInput":e.input,
                    "parentTraceContext":trace(e.parent_trace_context.as_ref()),
                }),
            );
            body["name"] = json!(e.name);
            body["instanceId"] = json!(e.instance_id);
            ("SubOrchestrationInstanceCreated", body)
        }
        Some(Event::SubOrchestrationInstanceCompleted(e)) => (
            "SubOrchestrationInstanceCompleted",
            optional_fields(
                json!({"taskScheduledId":e.task_scheduled_id,"serializedResult":e.result}),
            ),
        ),
        Some(Event::SubOrchestrationInstanceFailed(e)) => (
            "SubOrchestrationInstanceFailed",
            optional_fields(
                json!({"taskScheduledId":e.task_scheduled_id,"failureDetails":failure(e.failure_details.as_ref())?}),
            ),
        ),
        Some(Event::TimerCreated(e)) => ("TimerCreated", json!({"fireAt":instant(e.fire_at)?})),
        Some(Event::TimerFired(e)) => (
            "TimerFired",
            json!({"fireAt":instant(e.fire_at)?,"timerId":e.timer_id}),
        ),
        Some(Event::OrchestratorStarted(_)) => ("OrchestratorStarted", Value::Null),
        Some(Event::OrchestratorCompleted(_)) => ("OrchestratorCompleted", Value::Null),
        Some(Event::EventSent(e)) => {
            let mut body =
                optional_fields(json!({"instanceId":e.instance_id,"serializedInput":e.input}));
            body["name"] = json!(e.name);
            ("EventSent", body)
        }
        Some(Event::EventRaised(e)) => {
            let mut body = payload(&e.input);
            body["name"] = json!(e.name);
            ("EventRaised", body)
        }
        Some(Event::GenericEvent(e)) => ("Generic", payload(&e.data)),
        Some(Event::HistoryState(e)) => {
            let state = e
                .orchestration_state
                .as_ref()
                .map(state_record)
                .transpose()?;
            ("HistoryState", optional_fields(json!({"state":state})))
        }
        Some(Event::ContinueAsNew(e)) => ("ContinueAsNew", payload(&e.input)),
        Some(Event::ExecutionSuspended(e)) => ("ExecutionSuspended", payload(&e.input)),
        Some(Event::ExecutionResumed(e)) => ("ExecutionResumed", payload(&e.input)),
        Some(Event::EntityOperationSignaled(e)) => (
            "EntityOperationSignaled",
            entity(
                json!({
                    "requestId":e.request_id,"operation":e.operation,"targetInstanceId":e.target_instance_id,
                    "serializedInput":e.input,
                }),
                e.scheduled_time,
            )?,
        ),
        Some(Event::EntityOperationCalled(e)) => (
            "EntityOperationCalled",
            entity(
                json!({
                    "requestId":e.request_id,"operation":e.operation,"targetInstanceId":e.target_instance_id,
                    "parentInstanceId":e.parent_instance_id,"parentExecutionId":e.parent_execution_id,
                    "serializedInput":e.input,
                }),
                e.scheduled_time,
            )?,
        ),
        Some(Event::EntityOperationCompleted(e)) => (
            "EntityOperationCompleted",
            entity(
                json!({"requestId":e.request_id,"serializedOutput":e.output}),
                None,
            )?,
        ),
        Some(Event::EntityOperationFailed(e)) => (
            "EntityOperationFailed",
            entity(
                json!({"requestId":e.request_id,"failureDetails":failure(e.failure_details.as_ref())?}),
                None,
            )?,
        ),
        Some(Event::EntityLockRequested(e)) => {
            let target = usize::try_from(e.position)
                .ok()
                .and_then(|i| e.lock_set.get(i));
            (
                "EntityLockRequested",
                entity(
                    json!({
                        "requestId":e.critical_section_id, "criticalSectionId":e.critical_section_id,
                        "parentInstanceId":nonempty_parent(e.parent_instance_id.as_deref(),current),
                        "targetInstanceId":target,"position":(e.position != 0).then_some(e.position),
                        "lockSet":(!e.lock_set.is_empty()).then_some(&e.lock_set),
                    }),
                    None,
                )?,
            )
        }
        Some(Event::EntityLockGranted(e)) => (
            "EntityLockGranted",
            entity(
                json!({
                    "requestId":e.critical_section_id, "criticalSectionId":e.critical_section_id,
                }),
                None,
            )?,
        ),
        Some(Event::EntityUnlockSent(e)) => (
            "EntityUnlockSent",
            entity(
                json!({
                    "requestId":e.critical_section_id,"criticalSectionId":e.critical_section_id,
                    "parentInstanceId":nonempty_parent(e.parent_instance_id.as_deref(),current),
                    "targetInstanceId":e.target_instance_id,
                }),
                None,
            )?,
        ),
        Some(Event::ExecutionRewound(e)) => (
            "ExecutionRewound",
            tagged(
                event,
                json!({
                    "reason":e.reason, "name":e.name, "version":e.version, "instanceId":e.instance_id,
                    "parentExecutionId":e.parent_execution_id, "serializedInput":e.input,
                    "parent":parent(e.parent_instance.as_ref()),
                    "parentTraceContext":trace(e.parent_trace_context.as_ref()),
                }),
            ),
        ),
    };
    use serde::ser::{SerializeMap, Serializer as _};
    let mut serializer = serde_json::Serializer::new(out);
    let mut envelope = serializer.serialize_map(None)?;
    envelope.serialize_entry("type", kind)?;
    envelope.serialize_entry("eventId", &event.event_id)?;
    envelope.serialize_entry("timestamp", &instant(event.timestamp)?)?;
    if !detail.is_null() {
        let mut field = kind.to_owned();
        if kind.starts_with("Entity") {
            field.truncate(6);
        }
        field[..1].make_ascii_lowercase();
        if kind == "ExecutionStarted" {
            envelope.serialize_entry(&field, &crate::export_stream::StartDetail(&detail))?;
        } else {
            envelope.serialize_entry(&field, &detail)?;
        }
    }
    envelope.end()?;
    Ok(())
}

fn nonempty_parent<'a>(parent: Option<&'a str>, current: &'a str) -> &'a str {
    parent.filter(|id| !id.is_empty()).unwrap_or(current)
}
