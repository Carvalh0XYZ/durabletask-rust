// Adapted from Microsoft durabletask-go/exporthistory/{activities,streaming}_test.go.
use anyhow::{Result, anyhow};
use durabletask::{
    HistoryError, HistoryQuery,
    export_client::storage::{ExportRequest, PreparedExport},
    export_models::ExportFormatKind as Kind,
    export_stream::{ChannelUpload, UploadPart, serialize_history, write_archive},
    wire::{
        ExecutionStartedEvent, GenericEvent, HistoryChunk, HistoryEvent, OrchestrationInstance,
        OrchestrationState, OrchestrationStatus, history_event::EventType as Event,
    },
};
use std::{
    future::Future,
    io,
    task::{Context, Waker},
};
use tokio::sync::mpsc;

fn start(id: &str, execution: &str) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(prost_types::Timestamp {
            seconds: 1711972800,
            nanos: 0,
        }),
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
fn limits() -> HistoryQuery {
    HistoryQuery::new("shared", 0, 0).unwrap()
}
fn chunk(events: Vec<HistoryEvent>) -> HistoryChunk {
    HistoryChunk { events }
}
fn subject() -> HistoryEvent {
    start("subject", "subject-execution")
}

#[test]
fn malformed_activity_inputs_fail_before_io() {
    for (id, container, kind) in [
        ("", "container", 1),
        ("i", "", 1),
        ("i", "BAD", 1),
        ("i", "container", 9),
    ] {
        assert!(
            serde_json::from_value::<ExportRequest>(serde_json::json!({
            "InstanceId":id,"Destination":{"Container":container},"Format":{"Kind":kind}
            }))
            .is_err()
        );
    }
}

#[tokio::test]
async fn empty_and_nullable_archives() -> Result<()> {
    assert_eq!(serialize_history([], Kind::Json, &limits()).await?, b"[]");
    assert_eq!(
        serialize_history([], Kind::JsonlGzip, &limits()).await?,
        [
            31, 139, 8, 0, 0, 0, 0, 0, 0, 255, 1, 0, 0, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0
        ]
    );
    let error = serialize_history(
        [Some(subject()), None, Some(subject())],
        Kind::Json,
        &limits(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("must not be nil"));
    Ok(())
}

#[tokio::test]
async fn go_archive_bytes() -> Result<()> {
    const FIRST: &str = r#"{"type":"ExecutionStarted","eventId":0,"timestamp":"2024-04-01T12:00:00Z","executionStarted":{"name":"","instanceId":"subject","executionId":"subject-execution","scheduledStartAt":"0001-01-01T00:00:00Z"}}"#;
    const SECOND: &str = r#"{"type":"Generic","eventId":0,"timestamp":"0001-01-01T00:00:00Z","generic":{"serializedInput":"\"Unicode: 日本語 \u003c\u0026\u003e\""}}"#;
    let events = [
        Some(subject()),
        Some(HistoryEvent {
            event_type: Some(Event::GenericEvent(GenericEvent {
                data: Some(r#""Unicode: 日本語 <&>""#.into()),
            })),
            ..Default::default()
        }),
    ];
    assert_eq!(
        serialize_history(events.clone(), Kind::Json, &limits()).await?,
        format!("[{FIRST},{SECOND}]").as_bytes()
    );
    // Fixed RFC 1952 fixture with two stored blocks, CRC32 236929a9, ISIZE 345.
    let expected = [
        &[31, 139, 8, 0, 0, 0, 0, 0, 0, 255, 0, 205, 0, 50, 255][..],
        FIRST.as_bytes(),
        &[10, 0, 140, 0, 115, 255],
        SECOND.as_bytes(),
        &[10, 1, 0, 0, 255, 255, 169, 41, 105, 35, 89, 1, 0, 0],
    ]
    .concat();
    assert_eq!(
        serialize_history(events, Kind::JsonlGzip, &limits()).await?,
        expected
    );
    Ok(())
}

fn pending(mut task: std::pin::Pin<&mut impl Future>) {
    assert!(
        task.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}
fn stage(
    rx: &mut mpsc::Receiver<UploadPart>,
) -> (Vec<u8>, tokio::sync::oneshot::Sender<Result<()>>) {
    let UploadPart::Write(bytes, ack) = rx.try_recv().unwrap() else {
        panic!("premature commit")
    };
    (bytes, ack)
}

#[tokio::test]
async fn source_errors_after_data_never_publish() {
    for kind in [Kind::Json, Kind::JsonlGzip] {
        for failure in [io::ErrorKind::UnexpectedEof, io::ErrorKind::Other] {
            let (tx, mut input) = mpsc::channel(1);
            let (upload, mut parts) = ChannelUpload::channel();
            let query = limits();
            let mut task = Box::pin(write_archive(
                async || input.recv().await.unwrap(),
                upload,
                kind,
                &query,
                None,
            ));
            tx.try_send(Ok(Some(chunk(vec![subject()])))).unwrap();
            for _ in 0..if kind == Kind::Json { 2 } else { 3 } {
                pending(task.as_mut());
                stage(&mut parts).1.send(Ok(())).unwrap();
            }
            let msg = if failure == io::ErrorKind::Other {
                "EOF"
            } else {
                "unexpected EOF"
            };
            tx.try_send(Err(io::Error::new(failure, msg).into()))
                .unwrap();
            let err = task.await.unwrap_err();
            assert_eq!(err.downcast_ref::<io::Error>().unwrap().kind(), failure);
            assert_eq!(err.to_string(), msg);
            assert!(parts.recv().await.is_none());
        }
    }
}

#[tokio::test]
async fn either_failure_or_outer_drop_releases_both_sides() {
    for direction in ["source", "upload", "outer"] {
        let (tx, mut input) = mpsc::channel::<Result<Option<HistoryChunk>>>(1);
        let (upload, mut parts) = ChannelUpload::channel();
        let query = limits();
        let mut task = Box::pin(write_archive(
            async move || input.recv().await.unwrap(),
            upload,
            Kind::Json,
            &query,
            None,
        ));
        pending(task.as_mut());
        let (_, ack) = stage(&mut parts);
        match direction {
            "source" => {
                tx.try_send(Err(anyhow!("source"))).unwrap();
                assert_eq!(task.await.unwrap_err().to_string(), direction);
                assert!(ack.is_closed());
            }
            "upload" => {
                ack.send(Err(anyhow!("upload"))).unwrap();
                assert_eq!(task.await.unwrap_err().to_string(), direction);
            }
            _ => {
                drop(task);
                assert!(ack.is_closed());
            }
        }
        assert!(tx.is_closed());
        assert!(parts.recv().await.is_none());
    }
}

#[tokio::test]
async fn trailer_failure_aborts_publication() {
    let (upload, mut parts) = ChannelUpload::channel();
    let query = limits();
    let mut task = Box::pin(write_archive(
        async || Ok(None),
        upload,
        Kind::JsonlGzip,
        &query,
        None,
    ));
    pending(task.as_mut());
    stage(&mut parts).1.send(Ok(())).unwrap();
    pending(task.as_mut());
    let (tail, ack) = stage(&mut parts);
    assert_eq!(tail.len(), 13);
    ack.send(Err(io::Error::from(io::ErrorKind::BrokenPipe).into()))
        .unwrap();
    let err = task.await.unwrap_err();
    assert!(err.to_string().contains("finish export compression"));
    assert_eq!(
        err.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert!(parts.recv().await.is_none());
}

fn activity(id: &str) -> ExportRequest {
    serde_json::from_value(serde_json::json!({"InstanceId":id,"Destination":{"Container":"container"},"Format":{"Kind":"Json"}})).unwrap()
}
#[test]
fn missing_and_nonterminal_instances_skip() -> Result<()> {
    for (id, metadata, reason) in [
        ("missing", Ok(None), "not found"),
        ("nil-metadata", Ok(None), "not found"),
        (
            "wrapped-missing",
            Err(anyhow::Error::new(tonic::Status::not_found("missing")).context("lookup")),
            "not found",
        ),
        (
            "running",
            Ok(Some(OrchestrationState {
                instance_id: "running".into(),
                orchestration_status: OrchestrationStatus::Running.into(),
                ..Default::default()
            })),
            "is not in a completed state",
        ),
    ] {
        let PreparedExport::Skip(result) = activity(id).prepare(metadata, &limits())? else {
            panic!("unexpected read")
        };
        assert!(result.success && result.error.is_empty());
        assert_eq!(result.instance_id, id);
        assert_eq!(result.skip_reason, format!("instance {id} {reason}"));
    }
    assert!(
        activity("other")
            .prepare(Err(tonic::Status::unavailable("retry").into()), &limits())
            .is_err()
    );
    Ok(())
}

async fn pinned(
    query: &HistoryQuery,
    id: &str,
    execution: &str,
    observed: &[&str],
) -> Result<usize> {
    let (upload, mut parts) = ChannelUpload::channel();

    let state = OrchestrationState {
        instance_id: id.into(),
        execution_id: Some(execution.into()),
        orchestration_status: OrchestrationStatus::Completed.into(),
        ..Default::default()
    };
    let PreparedExport::Read { object, request } = activity(id).prepare(Ok(Some(state)), query)?
    else {
        panic!("unexpected skip")
    };
    assert_eq!(request.execution_id.as_deref(), Some(execution));
    assert_eq!(request.instance_id, id);
    assert!(!request.for_work_item_processing);
    assert_eq!(object.execution_id, execution);
    assert_eq!(object.instance_id, id);
    let mut events = observed.iter().map(|e| chunk(vec![start(id, e)]));
    let run = write_archive(
        async || Ok(events.next()),
        upload,
        Kind::Json,
        query,
        Some((&object.instance_id, &object.execution_id)),
    );
    let drain = async {
        let mut committed = false;
        while let Some(part) = parts.recv().await {
            match part {
                UploadPart::Write(_, ack) => {
                    let _ = ack.send(Ok(()));
                }
                UploadPart::Commit(ack) => {
                    assert!(!committed);
                    committed = true;
                    ack.send(Ok(())).unwrap();
                }
            }
        }
        committed
    };
    let (result, committed) = tokio::join!(run, drain);
    assert_eq!(committed, result.is_ok());
    result
}

#[tokio::test]
async fn execution_fence_across_chunks() -> Result<()> {
    let query = limits();
    assert_eq!(pinned(&query, "subject", "A", &["A"]).await?, 1);
    for ids in [vec!["B"], vec!["A", "B"], vec![""], vec![]] {
        let err = pinned(&query, "subject", "A", &ids).await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<HistoryError>(),
            Some(HistoryError::ExecutionMismatch)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn independent_concurrent_pins() -> Result<()> {
    let query = limits();
    let (a, b) = tokio::try_join!(
        pinned(&query, "one", "A", &["A"]),
        pinned(&query, "two", "B", &["B"])
    )?;
    assert_eq!((a, b), (1, 1));
    assert_eq!(query, limits());
    Ok(())
}
