// Adapted from Microsoft durabletask-go/exporthistory/{activities,streaming,storage,models}_test.go.
use anyhow::{Result, bail};
use chrono::DateTime;
use durabletask::{
    HistoryError, HistoryQuery,
    export_client::{
        ExportError,
        storage::{
            ExportObject, ExportRequest, ExportResult, ExportSink, ExportSource, ExportUpload,
            blob_object_name, blob_path, validate_blob_name,
        },
    },
    export_models::ExportFormatKind as Kind,
    streamed_history::HistoryStream,
    wire::{
        ExecutionStartedEvent, GenericEvent, HistoryChunk, HistoryEvent, OrchestrationInstance,
        OrchestrationState, OrchestrationStatus as Status, OrchestratorStartedEvent,
        StreamInstanceHistoryRequest, history_event::EventType as Event,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn stamp() -> Timestamp {
    Timestamp {
        seconds: 1_711_972_800,
        nanos: 0,
    }
}

fn start(id: &str, execution: &str) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(stamp()),
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: id.into(),
                execution_id: Some(execution.into()),
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn event(id: i32) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(stamp()),
        event_type: Some(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
    }
}

fn request(id: &str, kind: &str) -> ExportRequest {
    serde_json::from_value(json!({
        "InstanceId": id,
        "Destination": {"Container":"container","Prefix":"batch-job/"},
        "Format": {"Kind":kind,"SchemaVersion":"1.0"}
    }))
    .unwrap()
}

fn limits() -> HistoryQuery {
    HistoryQuery::new("shared-default", 0, 0).unwrap()
}

struct Source {
    state: Option<OrchestrationState>,
    events: Vec<HistoryEvent>,
    requests: Vec<StreamInstanceHistoryRequest>,
    fail_read: bool,
    fail_metadata: bool,
    blocked: bool,
}

impl Source {
    fn new(id: &str, count: i32) -> Self {
        let execution = format!("{id}-execution");
        let mut events = vec![start(id, &execution)];
        events.extend((1..count).map(event));
        Self {
            state: Some(OrchestrationState {
                instance_id: id.into(),
                execution_id: Some(execution),
                orchestration_status: Status::Completed.into(),
                completed_timestamp: Some(stamp()),
                ..Default::default()
            }),
            events,
            requests: vec![],
            fail_read: false,
            fail_metadata: false,
            blocked: false,
        }
    }
}

struct Stream {
    events: std::vec::IntoIter<HistoryEvent>,
    fail: bool,
    blocked: bool,
}
impl HistoryStream for Stream {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, tonic::Status> {
        if let Some(record) = self.events.next() {
            return Ok(Some(HistoryChunk {
                events: vec![record],
            }));
        }
        if self.fail {
            return Err(tonic::Status::unavailable("source unavailable"));
        }
        if self.blocked {
            return std::future::pending().await;
        }
        Ok(None)
    }
}

impl ExportSource for Source {
    type Stream = Stream;
    async fn metadata(&mut self, id: &str) -> Result<Option<OrchestrationState>> {
        if self.fail_metadata {
            bail!("metadata unavailable");
        }
        if let Some(state) = &self.state {
            assert_eq!(id, state.instance_id);
        }
        Ok(self.state.clone())
    }
    async fn open(&mut self, request: StreamInstanceHistoryRequest) -> Result<Stream> {
        assert!(!request.for_work_item_processing);
        self.requests.push(request);
        Ok(Stream {
            events: self.events.clone().into_iter(),
            fail: self.fail_read,
            blocked: self.blocked,
        })
    }
}

#[derive(Default)]
struct Store {
    visible: BTreeMap<String, (ExportObject, Vec<u8>)>,
    commits: usize,
    writes: usize,
    fail_write: bool,
    fail_commit: bool,
}

struct Stage<'a> {
    store: &'a mut Store,
    object: ExportObject,
    bytes: Vec<u8>,
}

impl ExportSink for Store {
    type Upload<'a> = Stage<'a>;
    async fn begin(&mut self, object: ExportObject) -> Result<Stage<'_>> {
        Ok(Stage {
            store: self,
            object,
            bytes: Vec::new(),
        })
    }
}

impl ExportUpload for Stage<'_> {
    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.store.writes += 1;
        if self.store.fail_write {
            bail!("upload rejected");
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
    async fn commit(self) -> Result<()> {
        if self.store.fail_commit {
            bail!("commit rejected");
        }
        self.store.commits += 1;
        let key = format!("{}/{}", self.object.container, self.object.name);
        self.store.visible.insert(key, (self.object, self.bytes));
        Ok(())
    }
}

// Use an independent gzip decoder to validate the framing, CRC and length.
// Drain stdout while writing so fixtures larger than a pipe cannot deadlock.
fn read_gzip(bytes: &[u8]) -> Vec<u8> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let mut child = Command::new("gzip")
        .arg("-dc")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("gzip is required for archive interoperability tests");
    let mut input = child.stdin.take().unwrap();
    let output = std::thread::scope(|scope| {
        scope.spawn(move || input.write_all(bytes).unwrap());
        child.wait_with_output().unwrap()
    });
    assert!(output.status.success());
    output.stdout
}

#[tokio::test]
async fn gzip_jsonl_has_one_event_per_line_and_no_content_coding() -> Result<()> {
    let mut store = Store::default();
    let mut source = Source::new("instance-1", 3);
    let result = request("instance-1", "Jsonl")
        .execute(&mut source, &mut store, &limits())
        .await?;
    assert!(result.success);
    assert_eq!(result.instance_id, "instance-1");
    assert_eq!(result.event_count, 3);
    assert!(result.blob_path.starts_with("batch-job/"));
    assert!(result.blob_path.ends_with(".jsonl.gz"));
    assert_eq!(store.visible.len(), 1);
    let (object, bytes) = &store.visible[&format!("container/{}", result.blob_path)];
    assert_eq!(object.content_type, "application/gzip");
    assert_eq!(object.instance_id, "instance-1");
    assert_eq!(object.execution_id, "instance-1-execution");
    assert_eq!(object.schema_version, "1.0");
    assert_eq!(
        object.azure_metadata()["instanceIdBase64"],
        "aW5zdGFuY2UtMQ"
    );
    let text = String::from_utf8(read_gzip(bytes))?;
    assert!(text.ends_with('\n'));
    let events = text
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(events.len(), 3);
    assert_eq!(
        events[0]["executionStarted"]["executionId"],
        "instance-1-execution"
    );
    assert_eq!(events[0]["type"], "ExecutionStarted");
    assert_eq!(events[1]["type"], "OrchestratorStarted");
    assert_eq!(events[2]["type"], "OrchestratorStarted");
    assert_eq!(events[2]["eventId"], 2);
    Ok(())
}

#[tokio::test]
async fn failed_instance_writes_uncompressed_json_array() -> Result<()> {
    let mut store = Store::default();
    let mut source = Source::new("instance-1", 2);
    source.state.as_mut().unwrap().orchestration_status = Status::Failed.into();
    let result = request("instance-1", "Json")
        .execute(&mut source, &mut store, &limits())
        .await?;
    assert!(result.success);
    assert!(result.blob_path.ends_with(".json"));
    let (object, bytes) = &store.visible[&format!("container/{}", result.blob_path)];
    assert_eq!(object.content_type, "application/json");
    let events: Vec<Value> = serde_json::from_slice(bytes)?;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["timestamp"], "2024-04-01T12:00:00Z");
    assert_eq!(
        events[1],
        json!({"type":"OrchestratorStarted","eventId":1,"timestamp":"2024-04-01T12:00:00Z"})
    );
    Ok(())
}

#[tokio::test]
async fn a_large_unicode_event_crosses_gzip_blocks_without_splitting_lines() -> Result<()> {
    let payload = "東京\n<&>".repeat(9_000);
    let mut source = Source::new("subject", 1);
    source.events.push(HistoryEvent {
        event_type: Some(Event::GenericEvent(GenericEvent {
            data: Some(payload.clone()),
        })),
        ..Default::default()
    });
    let mut store = Store::default();
    request("subject", "Jsonl")
        .execute(&mut source, &mut store, &limits())
        .await?;
    let text = String::from_utf8(read_gzip(&store.visible.values().next().unwrap().1))?;
    let mut lines = text.lines();
    assert!(lines.next().is_some());
    let event: Value = serde_json::from_str(lines.next().unwrap())?;
    assert_eq!(event["generic"]["serializedInput"], payload);
    assert_eq!(lines.next(), None);
    Ok(())
}

#[test]
fn object_name_uses_utc_nanoseconds_and_format_independent_digest() -> Result<()> {
    let at = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")?;
    let same = DateTime::parse_from_rfc3339("2024-01-01T01:00:00+01:00")?;
    let later = DateTime::parse_from_rfc3339("2024-01-01T00:00:00.000000001Z")?;
    let name = blob_object_name(at.into(), "instance", Kind::JsonlGzip);
    let hash = name.strip_suffix(".jsonl.gz").unwrap();
    assert_eq!(hash.len(), 64);
    assert!(
        hash.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
    assert_eq!(
        name,
        blob_object_name(same.into(), "instance", Kind::JsonlGzip)
    );
    assert_ne!(
        name,
        blob_object_name(later.into(), "instance", Kind::JsonlGzip)
    );
    assert_ne!(name, blob_object_name(at.into(), "other", Kind::JsonlGzip));
    assert_eq!(
        format!("{hash}.json"),
        blob_object_name(at.into(), "instance", Kind::Json)
    );
    Ok(())
}

#[test]
fn path_join_and_object_validation_are_separate() {
    for (prefix, expected) in [
        ("", "object"),
        ("p", "p/object"),
        ("p/", "p/object"),
        ("a/b//", "a/b/object"),
    ] {
        assert_eq!(blob_path(prefix, "object"), expected);
    }
    validate_blob_name("a/b/c.jsonl.gz").unwrap();
    for name in [
        "",
        "/leading",
        "trailing/",
        &"a".repeat(1025),
        "a\0b",
        "a\nb",
        "a\\b",
    ] {
        assert!(matches!(
            validate_blob_name(name),
            Err(ExportError::Validation { .. })
        ));
    }
}

#[test]
fn rejects_invalid_destination_and_kind_before_dispatch() {
    let build = |container: &str, prefix: &str| {
        serde_json::from_value::<ExportRequest>(json!({
            "InstanceId":"i", "Destination":{"Container":container,"Prefix":prefix}, "Format":{"Kind":0}
        }))
    };
    for container in ["abc", "a-b-c", "container1", &"a".repeat(63)] {
        assert!(build(container, "").is_ok());
    }
    for container in [
        "",
        "ab",
        &"a".repeat(64),
        "-abc",
        "abc-",
        "a--b",
        "ABC",
        "a_b",
        "a.b",
        "a b",
        "contaìner",
    ] {
        assert!(build(container, "").is_err());
    }
    assert!(build("abc", "a/b/").is_ok());
    for prefix in [
        "/a",
        "a//b",
        "../a",
        "a/../b",
        "a/./b",
        &"a".repeat(901),
        "a\tb",
        "a\\b",
    ] {
        assert!(build("abc", prefix).is_err());
    }
    for (id, kind) in [("", 1), ("i", 9)] {
        assert!(
            serde_json::from_value::<ExportRequest>(json!({
                "InstanceId":id, "Destination":{"Container":"abc"}, "Format":{"Kind":kind}
            }))
            .is_err()
        );
    }
}

#[test]
fn result_round_trips_and_omits_absent_paths() -> Result<()> {
    let value = json!({"InstanceId":"i","Success":true,"BlobPath":"p/o","EventCount":4});
    let result: ExportResult = serde_json::from_value(value.clone())?;
    assert_eq!(serde_json::to_value(&result)?, value);
    assert_eq!(
        result,
        serde_json::from_slice::<ExportResult>(&serde_json::to_vec(&result)?)?
    );
    let failed: ExportResult =
        serde_json::from_value(json!({"InstanceId":"i","Success":false,"Error":"boom"}))?;
    assert_eq!(
        serde_json::to_value(failed)?,
        json!({"InstanceId":"i","Success":false,"Error":"boom"})
    );
    Ok(())
}

#[tokio::test]
async fn retry_overwrites_only_the_same_instance_and_completion() -> Result<()> {
    let mut store = Store::default();
    let mut source = Source::new("instance-1", 1);
    let req = request("instance-1", "Jsonl");
    let first = req.execute(&mut source, &mut store, &limits()).await?;
    let again = req.execute(&mut source, &mut store, &limits()).await?;
    assert_eq!(first.blob_path, again.blob_path);
    assert_eq!(store.commits, 2);
    assert_eq!(store.visible.len(), 1);
    let mut other = Source::new("instance-2", 1);
    let result = request("instance-2", "Jsonl")
        .execute(&mut other, &mut store, &limits())
        .await?;
    assert_ne!(first.blob_path, result.blob_path);
    assert_eq!(store.visible.len(), 2);
    let state = source.state.as_mut().unwrap();
    state.last_updated_timestamp = state.completed_timestamp.take();
    let fallback = req.execute(&mut source, &mut store, &limits()).await?;
    assert_eq!(first.blob_path, fallback.blob_path);
    source.state.as_mut().unwrap().completed_timestamp = Some(Timestamp {
        seconds: stamp().seconds + 3600,
        nanos: 0,
    });
    let later = req.execute(&mut source, &mut store, &limits()).await?;
    assert_ne!(later.blob_path, fallback.blob_path);
    Ok(())
}

#[tokio::test]
async fn missing_or_restarted_instances_skip_without_opening_history() -> Result<()> {
    for status in [None, Some(Status::Running), Some(Status::Canceled)] {
        let mut source = Source::new("subject", 1);
        if let Some(status) = status {
            source.state.as_mut().unwrap().orchestration_status = status.into();
        } else {
            source.state = None;
        }
        let mut store = Store::default();
        let result = request("subject", "Json")
            .execute(&mut source, &mut store, &limits())
            .await?;
        assert!(result.success);
        assert_eq!(
            result.skip_reason,
            if status.is_none() {
                "instance subject not found"
            } else {
                "instance subject is not in a completed state"
            }
        );
        assert!(result.blob_path.is_empty());
        assert!(source.requests.is_empty() && store.visible.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn execution_must_match_before_publication() {
    for (metadata, events) in [
        ("A", vec![start("subject", "B")]),
        ("A", vec![start("subject", "")]),
        ("", vec![start("subject", "A")]),
        ("A", vec![start("subject", "A"), start("subject", "B")]),
        ("A", vec![event(1)]),
        ("A", vec![]),
    ] {
        let mut source = Source::new("subject", 1);
        source.state.as_mut().unwrap().execution_id = Some(metadata.into());
        source.events = events;
        let mut store = Store::default();
        let error = request("subject", "Jsonl")
            .execute(&mut source, &mut store, &limits())
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("execution"));
        assert_eq!(store.commits, 0);
        assert!(store.visible.is_empty());
        if metadata.is_empty() {
            assert!(source.requests.is_empty());
        } else {
            assert_eq!(source.requests.len(), 1);
            assert_eq!(source.requests[0].execution_id.as_deref(), Some("A"));
            assert_eq!(source.requests[0].instance_id, "subject");
        }
    }
}

#[tokio::test]
async fn event_and_byte_limits_abort_an_incomplete_archive() -> Result<()> {
    for (events, bytes) in [(1, 0), (0, 1024)] {
        let mut source = Source::new("subject", 1);
        source.events.push(HistoryEvent {
            event_type: Some(Event::GenericEvent(GenericEvent {
                data: Some("x".repeat(4096)),
            })),
            ..Default::default()
        });
        let mut store = Store::default();
        let error = request("subject", "Jsonl")
            .execute(
                &mut source,
                &mut store,
                &HistoryQuery::new("", events, bytes)?,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<HistoryError>(),
            Some(&HistoryError::LimitExceeded)
        );
        assert_eq!(store.commits, 0);
        assert!(store.visible.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn final_status_failure_never_replaces_existing_history() -> Result<()> {
    for kind in ["Json", "Jsonl"] {
        let mut source = Source::new("subject", 1);
        let mut store = Store::default();
        let req = request("subject", kind);
        req.execute(&mut source, &mut store, &limits()).await?;
        let previous = store.visible.clone();
        source.events.push(event(2));
        source.fail_read = true;
        let error = req
            .execute(&mut source, &mut store, &limits())
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<tonic::Status>().unwrap().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(store.visible, previous);
        assert_eq!(store.commits, 1);
    }
    Ok(())
}

#[tokio::test]
async fn transient_failures_remain_activity_errors_and_retry_reopens_history() -> Result<()> {
    let mut store = Store::default();
    let mut source = Source::new("subject", 1);
    let req = request("subject", "Jsonl");
    source.fail_metadata = true;
    let failure = req
        .execute(&mut source, &mut store, &limits())
        .await
        .unwrap_err();
    assert!(format!("{failure:#}").contains("failed to read instance subject metadata"));
    assert!(source.requests.is_empty());
    source.fail_metadata = false;
    source.fail_read = true;
    let failure = req
        .execute(&mut source, &mut store, &limits())
        .await
        .unwrap_err();
    assert!(format!("{failure:#}").contains("failed to export instance subject history"));
    source.fail_read = false;
    for reject_commit in [false, true] {
        store.fail_write = !reject_commit;
        store.fail_commit = reject_commit;
        let error = req
            .execute(&mut source, &mut store, &limits())
            .await
            .unwrap_err();
        assert_eq!(
            error.root_cause().to_string(),
            if reject_commit {
                "commit rejected"
            } else {
                "upload rejected"
            }
        );
        assert!(store.visible.is_empty());
    }
    store.fail_commit = false;
    let result = req.execute(&mut source, &mut store, &limits()).await?;
    assert!(result.success);
    assert_eq!(source.requests.len(), 4);
    assert_eq!(result.event_count, 1);
    assert_eq!(store.visible.len(), 1);
    Ok(())
}

#[tokio::test]
async fn cancellation_discards_staged_bytes_before_commit() {
    fn send<T: Send>(value: T) -> T {
        value
    }
    let mut source = Source::new("subject", 1);
    source.blocked = true;
    let mut store = Store::default();
    let req = request("subject", "Jsonl");
    let query = limits();
    tokio::select! {
        biased;
        _ = send(req.execute(&mut source,&mut store,&query)) => panic!("missing final stream status"),
        () = std::future::ready(()) => {}
    }
    assert!(store.writes > 0);
    assert!(store.visible.is_empty());
    assert_eq!(store.commits, 0);
}
