// Behavior from Microsoft durabletask-go/exporthistory/{storage,streaming}_test.go.
use anyhow::Result;
use durabletask::{
    HistoryError, HistoryQuery,
    archive_delivery::blocks::{
        BLOCK_SIZE, BlockAction, BlockCommand, BlockPort, BlockReader, ReadEnd, ReaderFault,
        StorageFault,
    },
    export_client::storage::{ExportSink, ExportUpload},
    export_delivery::{ArchiveOptions, ArchiveSink, ContainerError, archive_object},
    export_models::ExportFormatKind as Kind,
    export_stream::write_archive,
    failure_properties::{DurableError, from_error},
    wire::{
        ExecutionStartedEvent, GenericEvent, HistoryChunk, HistoryEvent, OrchestrationInstance,
        TaskFailureDetails, history_event::EventType as Event,
    },
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io,
};
use tokio::sync::mpsc;
use tonic::{Code, codegen::http::Response};

fn created() -> Response<Vec<u8>> {
    Response::builder().status(201).body(Vec::new()).unwrap()
}
fn sink() -> (ArchiveSink<BlockPort>, mpsc::Receiver<BlockCommand>) {
    let (port, rx) = BlockPort::channel();
    (
        ArchiveSink::new(
            ArchiveOptions {
                container: "primary",
                account_url: "https://account.blob.core.windows.net",
                token_credential: true,
                ..Default::default()
            },
            port,
        )
        .unwrap(),
        rx,
    )
}
fn object(kind: Kind) -> durabletask::export_client::storage::ExportObject {
    archive_object("primary", "history", "subject", "A", "1.0", kind)
}
fn start() -> HistoryChunk {
    HistoryChunk {
        events: vec![HistoryEvent {
            event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: "subject".into(),
                    execution_id: Some("A".into()),
                }),
                ..Default::default()
            })),
            ..Default::default()
        }],
    }
}
fn data(size: usize) -> HistoryChunk {
    HistoryChunk {
        events: vec![HistoryEvent {
            event_type: Some(Event::GenericEvent(GenericEvent {
                data: Some("x".repeat(size)),
            })),
            ..Default::default()
        }],
    }
}

#[tokio::test]
async fn reader_keeps_terminal_status_at_every_boundary() -> Result<()> {
    for size in [3, 8] {
        for kind in [io::ErrorKind::UnexpectedEof, io::ErrorKind::Other] {
            let (tx, mut reader) = BlockReader::channel();
            let fault = ReaderFault::classify([io::Error::new(kind, "source failed").into()]);
            tx.send((vec![1; size], ReadEnd::Failed(fault)))
                .await
                .unwrap();
            let mut bytes = [0; 8];
            let (n, ReadEnd::Failed(fault)) = reader.read(&mut bytes).await else {
                panic!("lost terminal failure")
            };
            assert_eq!(n, size);
            assert_eq!(&bytes[..n], vec![1; size]);
            assert!(fault.io_kinds.contains(&kind));
        }
    }
    let (tx, mut reader) = BlockReader::channel();
    tx.send((b"end".to_vec(), ReadEnd::Eof)).await.unwrap();
    let (n, end) = reader.read(&mut [0; 8]).await;
    assert_eq!(n, 3);
    assert!(matches!(end, ReadEnd::Eof));
    let (tx, mut reader) = BlockReader::channel();
    let empty = async move {
        for _ in 0..100 {
            tx.send((Vec::new(), ReadEnd::More)).await.unwrap();
        }
    };
    let mut buf = [0; 8];
    let ((), (n, ReadEnd::Failed(fault))) = tokio::join!(empty, reader.read(&mut buf)) else {
        panic!("no-progress guard")
    };
    assert_eq!(n, 0);
    assert!(fault.no_progress);
    Ok(())
}

async fn reject_source(fault: ReaderFault) -> anyhow::Error {
    let (tx, reader) = BlockReader::channel();
    tx.send((vec![1; BLOCK_SIZE], ReadEnd::Failed(fault)))
        .await
        .unwrap();
    let (mut sink, mut commands) = sink();
    let run = async move {
        let upload = sink.begin(object(Kind::Json)).await?;
        reader.publish(upload).await
    };
    let observe = async move {
        let command = commands.recv().await.unwrap();
        assert!(matches!(command.action, BlockAction::Create));
        command.reply.send(Ok(created())).unwrap();
        assert!(commands.recv().await.is_none(), "published failed input");
    };
    let (result, ()) = tokio::join!(run, observe);
    result.unwrap_err()
}
fn clean(error: &anyhow::Error) -> TaskFailureDetails {
    let details = from_error(error, |_| Default::default());
    let all = format!("{error:?} {error:#} {details:?}");
    for secret in ["synthetic", "redirect-marker", "sig="] {
        assert!(!all.contains(secret), "{all}");
    }
    details
}
#[tokio::test]
async fn invalid_reader_retains_retry_and_io_classification() {
    let cause = anyhow::Error::new(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "https://example.invalid/history?sig=synthetic",
    ))
    .context(HistoryError::InvalidArgument)
    .context(DurableError::TaskFailed {
        name: "read".into(),
        id: 1,
        details: Box::new(TaskFailureDetails {
            is_non_retriable: true,
            error_message: "synthetic".into(),
            ..Default::default()
        }),
    });
    let error = reject_source(ReaderFault::classify([cause])).await;
    let fault = error.downcast_ref::<ReaderFault>().unwrap();
    assert!(fault.invalid_argument && fault.io_kinds.contains(&io::ErrorKind::UnexpectedEof));
    assert!(clean(&error).is_non_retriable);
}
#[tokio::test]
async fn joined_reader_errors_keep_both_branches() {
    for reverse in [false, true] {
        let mut errors = [
            anyhow::Error::new(tonic::Status::cancelled("ordinary")),
            anyhow::Error::new(tonic::Status::deadline_exceeded(
                "https://example.invalid/history?sig=synthetic",
            ))
            .context("source failed"),
        ];
        if reverse {
            errors.reverse();
        }
        let error = reject_source(ReaderFault::classify(errors)).await;
        let codes = &error.downcast_ref::<ReaderFault>().unwrap().codes;
        assert!(codes.contains(&Code::Cancelled) && codes.contains(&Code::DeadlineExceeded));
        clean(&error);
    }
}

#[tokio::test]
async fn rejected_block_drops_the_waiting_source() -> Result<()> {
    let (mut sink, mut commands) = sink();
    let (tx, mut chunks) = mpsc::channel(2);
    tx.try_send(start()).unwrap();
    tx.try_send(data(2 * BLOCK_SIZE)).unwrap();
    let producer = async move {
        let upload = sink.begin(object(Kind::Json)).await?;
        write_archive(
            async move || Ok(chunks.recv().await),
            upload,
            Kind::Json,
            &HistoryQuery::new("", 0, 1 << 30)?,
            Some(("subject", "A")),
        )
        .await
    };
    let transport = async move {
        let init = commands.recv().await.unwrap();
        assert!(matches!(init.action, BlockAction::Create));
        init.reply.send(Ok(created())).unwrap();
        let stage = commands.recv().await.unwrap();
        let BlockAction::Stage { bytes, .. } = stage.action else {
            panic!("expected first block")
        };
        assert_eq!(bytes.len(), BLOCK_SIZE);
        assert_eq!(tx.capacity(), 2);
        assert!(!tx.is_closed());
        stage
            .reply
            .send(Ok(Response::builder()
                .status(403)
                .header("x-ms-error-code", "AuthorizationPermissionMismatch")
                .body(Vec::new())
                .unwrap()))
            .unwrap();
        assert!(
            commands.recv().await.is_none(),
            "unexpected retry or commit"
        );
        assert!(tx.is_closed());
    };
    let (result, ()) = tokio::join!(producer, transport);
    let error = result.unwrap_err();
    assert_eq!(
        error.downcast_ref::<StorageFault>().unwrap().status,
        Some(403)
    );
    Ok(())
}

async fn failed_put(
    create: bool,
    signature_key: &str,
    reply: Result<Response<Vec<u8>>>,
) -> anyhow::Error {
    let (port, mut commands) = BlockPort::channel();
    let connection = format!(
        "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=test&{signature_key}=synthetic"
    );
    let mut sink = ArchiveSink::new(
        ArchiveOptions {
            container: "primary",
            connection_string: &connection,
            ..Default::default()
        },
        port,
    )
    .unwrap();
    let run = async move {
        let mut upload = sink.begin(object(Kind::Json)).await?;
        upload.write(b"partial").await?;
        upload.commit().await
    };
    let transport = async move {
        let mut command = commands.recv().await.unwrap();
        assert_eq!(
            command.target.auth(),
            durabletask::blob_options::BlobAuth::Sas
        );
        assert!(!command.target.url().contains('?'));
        assert!(matches!(command.action, BlockAction::Create));
        if !create {
            command.reply.send(Ok(created())).unwrap();
            command = commands.recv().await.unwrap();
            assert!(matches!(command.action, BlockAction::Stage { .. }));
        }
        command.reply.send(reply).unwrap();
        assert!(commands.recv().await.is_none());
    };
    let (result, ()) = tokio::join!(run, transport);
    result.unwrap_err()
}

fn service(error: &anyhow::Error) -> &StorageFault {
    if let Some(ContainerError::Service(fault)) = error.downcast_ref::<ContainerError>() {
        fault
    } else {
        error.downcast_ref::<StorageFault>().unwrap()
    }
}

#[tokio::test]
async fn wrapped_transport_errors_preserve_deadlines() {
    for create in [true, false] {
        let source = anyhow::Error::new(io::Error::new(
            io::ErrorKind::TimedOut,
            "https://account.blob.core.windows.net/primary?sig=synthetic",
        ))
        .context("retries exhausted: synthetic");
        let error = failed_put(create, "sig", Err(source)).await;
        let fault = service(&error);
        assert!(fault.timed_out);
        assert_eq!(fault.io_kind(), Some(io::ErrorKind::TimedOut));
        assert!(
            fault
                .endpoint
                .starts_with("https://account.blob.core.windows.net/primary")
        );
        assert!(!fault.endpoint.contains('?'));
        assert!(error.to_string().contains(if create {
            "create export"
        } else {
            "upload export"
        }));
        clean(&error);
    }
}

#[tokio::test]
async fn response_diagnostics_exclude_body_and_location() {
    for key in ["sig", "Sig", "SIG"] {
        let url = format!("https://account.blob.core.windows.net/primary?{key}=synthetic");
        let response = Response::builder()
            .status(403)
            .header("x-ms-error-code", "AuthorizationPermissionMismatch")
            .header("x-ms-request-id", "test-request")
            .header("Retry-After", "15")
            .header("Location", url.as_str())
            .body(url.into_bytes())
            .unwrap();
        let error = failed_put(true, key, Ok(response)).await;
        let fault = service(&error);
        assert_eq!(fault.status, Some(403));
        assert_eq!(
            fault.code.as_deref(),
            Some("AuthorizationPermissionMismatch")
        );
        assert_eq!(fault.request_id.as_deref(), Some("test-request"));
        assert_eq!(fault.retry_after_seconds, Some(15));
        assert!(
            error
                .to_string()
                .contains("AuthorizationPermissionMismatch")
        );
        clean(&error);
    }
    let error = failed_put(
        true,
        "sig",
        Ok(Response::builder()
            .status(200)
            .body(b"?sig=synthetic".to_vec())
            .unwrap()),
    )
    .await;
    assert_eq!(service(&error).status, Some(200));
    assert!(clean(&error).error_message.contains("200"));
    let error = failed_put(
        true,
        "sig",
        Ok(Response::builder()
            .status(503)
            .header("Retry-After", "15")
            .header("Content-Length", "100")
            .body(b"partial".to_vec())
            .unwrap()),
    )
    .await;
    let fault = service(&error);
    assert_eq!(fault.retry_after_seconds, Some(15));
    assert!(fault.truncated);
    assert_eq!(fault.io_kind(), Some(io::ErrorKind::UnexpectedEof));
    assert_eq!(fault.retry_delay(std::time::Duration::from_secs(10)), None);
    assert!(clean(&error).error_message.contains("unexpected EOF"));
}

// The integration binary measures only live allocations on the current Tokio thread.
thread_local! {static HEAP:Cell<Option<(usize,usize)>>=const{Cell::new(None)};}
struct Meter;
#[global_allocator]
static ALLOCATOR: Meter = Meter;
// SAFETY: System owns all blocks. Constant TLS and saturating counters never allocate or unwind.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The original layout is passed directly to System.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            let _ = HEAP.try_with(|cell| {
                if let Some((live, peak)) = cell.get() {
                    let now = live.saturating_add(layout.size());
                    cell.set(Some((now, peak.max(now))));
                }
            });
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        let _ = HEAP.try_with(|cell| {
            if let Some((live, peak)) = cell.get() {
                cell.set(Some((live.saturating_sub(layout.size()), peak)));
            }
        });
        // SAFETY: The original pointer and layout were allocated by System.
        unsafe { System.dealloc(p, layout) }
    }
}

async fn peak(kind: Kind, count: usize) -> Result<usize> {
    let (mut sink, mut commands) = sink();
    let produce = async move {
        let upload = sink.begin(object(kind)).await?;
        let mut index = 0;
        write_archive(
            async || {
                index += 1;
                Ok(if index == 1 {
                    Some(start())
                } else if index <= count + 1 {
                    Some(data(16 * 1024))
                } else {
                    None
                })
            },
            upload,
            kind,
            &HistoryQuery::new("", 0, 1 << 30)?,
            Some(("subject", "A")),
        )
        .await
    };
    let drain = async move {
        let mut size = 0;
        let mut ids = Vec::new();
        let mut committed = false;
        while let Some(command) = commands.recv().await {
            assert!(!committed);
            match command.action {
                BlockAction::Create => assert_eq!(size, 0),
                BlockAction::Stage { id, bytes } => {
                    assert!(!bytes.is_empty() && bytes.len() <= BLOCK_SIZE);
                    assert!(!ids.contains(&id));
                    ids.push(id);
                    size += bytes.len();
                }
                BlockAction::Commit { blocks, headers } => {
                    assert_eq!(blocks, ids);
                    assert!(headers.contains_key("Content-Type"));
                    assert!(size >= count * 16 * 1024);
                    committed = true;
                }
            }
            command.reply.send(Ok(created())).unwrap();
        }
        assert!(committed);
    };
    HEAP.set(Some((0, 0)));
    let (result, ()) = tokio::join!(produce, drain);
    let (_, peak) = HEAP.replace(None).unwrap();
    assert_eq!(result?, count + 1);
    Ok(peak)
}
#[tokio::test(flavor = "current_thread")]
async fn retained_memory_is_bounded_for_both_formats() -> Result<()> {
    for kind in [Kind::Json, Kind::JsonlGzip] {
        let small = peak(kind, 128).await?;
        let large = peak(kind, 4096).await?;
        assert!(
            large < small + 8 * 1024 * 1024,
            "{kind:?} small={small} large={large}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn split_input_needs_explicit_eof_before_publication() -> Result<()> {
    let (tx, reader) = BlockReader::channel();
    let (mut sink, mut commands) = sink();
    let send = async move {
        tx.send((vec![7; BLOCK_SIZE - 1], ReadEnd::More))
            .await
            .unwrap();
        tx.send((vec![8, 9], ReadEnd::Eof)).await.unwrap();
    };
    let publish = async move {
        let upload = sink.begin(object(Kind::Json)).await?;
        reader.publish(upload).await
    };
    let observe = async move {
        let mut ids = Vec::new();
        let mut committed = false;
        while let Some(command) = commands.recv().await {
            match command.action {
                BlockAction::Create => {}
                BlockAction::Stage { id, bytes } => {
                    if ids.is_empty() {
                        assert_eq!(bytes.len(), BLOCK_SIZE);
                        assert_eq!(bytes.last(), Some(&8));
                    } else {
                        assert_eq!(bytes, [9]);
                    }
                    ids.push(id);
                }
                BlockAction::Commit { blocks, .. } => {
                    assert_eq!(blocks, ids);
                    assert_eq!(ids.len(), 2);
                    committed = true;
                }
            }
            command.reply.send(Ok(created())).unwrap();
        }
        assert!(committed);
    };
    let ((), result, ()) = tokio::join!(send, publish, observe);
    result?;
    let (tx, mut reader) = BlockReader::channel();
    tx.send((vec![1, 2], ReadEnd::More)).await.unwrap();
    drop(tx);
    let (count, ReadEnd::Failed(fault)) = reader.read(&mut [0; 8]).await else {
        panic!("implicit EOF")
    };
    assert_eq!(count, 2);
    assert!(fault.io_kinds.contains(&io::ErrorKind::UnexpectedEof));
    Ok(())
}

#[tokio::test]
async fn read_back_bounded_history_in_both_go_formats() -> Result<()> {
    use durabletask::{
        archive_delivery::decode_history_object,
        export_stream::serialize_history,
        wire::{ExecutionCompletedEvent, OrchestrationStatus},
    };
    let mut events = start().events;
    events.push(HistoryEvent {
        event_id: 1,
        event_type: Some(Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Completed.into(),
            ..Default::default()
        })),
        ..Default::default()
    });
    for kind in [Kind::Json, Kind::JsonlGzip] {
        let bytes = serialize_history(
            events.iter().cloned().map(Some),
            kind,
            &HistoryQuery::new("", 0, 1 << 20)?,
        )
        .await?;
        let records = decode_history_object(&bytes, kind, 1 << 20)?;
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["type"], "ExecutionStarted");
        assert_eq!(records[1]["type"], "ExecutionCompleted");
        assert!(decode_history_object(&bytes, kind, 12).is_err());
        assert!(decode_history_object(&bytes[..bytes.len() - 1], kind, 1 << 20).is_err());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn server_delay_controls_block_replay() -> Result<()> {
    use std::time::Duration;
    for delay in [1, 15] {
        let (port, mut requests) = BlockPort::channel();
        let connection = "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=test&sig=synthetic";
        let mut sink = ArchiveSink::new(
            ArchiveOptions {
                container: "primary",
                connection_string: connection,
                ..Default::default()
            },
            port.with_retries(1, Duration::from_secs(10)),
        )?;
        let write = async move {
            let mut upload = sink.begin(object(Kind::Json)).await?;
            upload.write(b"[]").await?;
            upload.commit().await
        };
        let service_requests = async move {
            let first = requests.recv().await.unwrap();
            assert!(matches!(first.action, BlockAction::Create));
            first
                .reply
                .send(Ok(Response::builder()
                    .status(503)
                    .header("retry-after", delay.to_string())
                    .header("content-length", "100")
                    .body(b"partial".to_vec())
                    .unwrap()))
                .unwrap();
            let mut attempts = 1;
            while let Some(command) = requests.recv().await {
                if matches!(command.action, BlockAction::Create) {
                    attempts += 1;
                }
                command.reply.send(Ok(created())).unwrap();
            }
            attempts
        };
        let (outcome, attempts) = tokio::join!(write, service_requests);
        if delay == 15 {
            assert_eq!(attempts, 1);
            let error = outcome.unwrap_err();
            let fault = service(&error);
            assert_eq!(fault.io_kind(), Some(io::ErrorKind::UnexpectedEof));
            assert_eq!(fault.retry_after_seconds, Some(15));
            assert!(!fault.endpoint.contains('?'));
            assert!(clean(&error).error_message.contains("unexpected EOF"));
        } else {
            outcome?;
            assert_eq!(attempts, 2);
        }
    }
    Ok(())
}

// Go exporthistory/storage_test.go, TestAzureBlobHistoryStoreRedactsRedirectFailures.
// Exercise the public queue and sink. Only the transport sees signed URIs.
use durabletask::blob_options::BlobAuth;
use std::sync::{Arc, Mutex};
use tonic::codegen::http::{Request, StatusCode};

const REDIRECT_ORIGIN: &str = "https://account.blob.core.windows.net";
const SIGNED_LOCATION: &str = "/redirected?sig=redirect-marker";

fn redirect(location: &str) -> Response<Vec<u8>> {
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header("location", location)
        .header("x-ms-request-id", "redirect-marker")
        .body(b"synthetic".to_vec())
        .unwrap()
}

fn signed_sink(port: BlockPort) -> ArchiveSink<BlockPort> {
    let connection = "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=test&sig=synthetic";
    ArchiveSink::new(
        ArchiveOptions {
            container: "primary",
            connection_string: connection,
            ..Default::default()
        },
        port,
    )
    .unwrap()
}

async fn write_redirected_archive(mut sink: ArchiveSink<BlockPort>) -> Result<()> {
    let mut upload = sink.begin(object(Kind::Json)).await?;
    upload.write(b"[]").await?;
    upload.commit().await
}

async fn abort_redirect(response: Response<Vec<u8>>) -> (anyhow::Error, Vec<String>, usize) {
    let (port, mut commands) = BlockPort::channel();
    let messages = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&messages);
    let (outbound, mut requests) = mpsc::channel(1);
    let port = port
        .with_error_logger(move |line| log.lock().unwrap().push(line.to_owned()))
        .with_container_redirect("/redirected", move |request: Request<()>| {
            let outbound = outbound.clone();
            async move {
                let (reply, result) = tokio::sync::oneshot::channel::<Response<Vec<u8>>>();
                let url = request.uri().to_string();
                outbound.send((request, reply)).await.unwrap();
                result
                    .await
                    .map_err(|_| anyhow::anyhow!("PUT {url} failed: synthetic"))
            }
        })
        .unwrap();
    let initial = async move {
        let first = commands.recv().await.unwrap();
        assert!(matches!(first.action, BlockAction::Create));
        assert_eq!(first.target.auth(), BlobAuth::Sas);
        first.reply.send(Ok(response)).unwrap();
        assert!(
            commands.recv().await.is_none(),
            "unexpected retry or upload"
        );
    };
    let redirected = async move {
        let Some((request, reply)) = requests.recv().await else {
            return 0;
        };
        assert_eq!(request.method(), "PUT");
        assert_eq!(
            request.uri().to_string(),
            format!("{REDIRECT_ORIGIN}{SIGNED_LOCATION}")
        );
        assert!(request.headers().is_empty(), "original headers forwarded");
        drop(reply);
        assert!(
            requests.recv().await.is_none(),
            "unexpected redirect replay"
        );
        1
    };
    let (result, (), count) = tokio::join!(
        write_redirected_archive(signed_sink(port)),
        initial,
        redirected
    );
    let error = result.unwrap_err();
    let messages = messages.lock().unwrap().clone();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("ERROR"));
    for marker in ["synthetic", "redirect-marker", "sig="] {
        assert!(!messages[0].contains(marker));
    }
    clean(&error);
    (error, messages, count)
}

#[tokio::test]
async fn malformed_location_never_reaches_transport() {
    let (error, logs, count) = abort_redirect(redirect("/bad%zz?sig=redirect-marker")).await;
    assert_eq!(count, 0);
    let fault = service(&error);
    assert_eq!(fault.endpoint, format!("{REDIRECT_ORIGIN}/primary"));
    assert_eq!(fault.status, Some(307));
    assert!(error.to_string().contains("invalid redirect location"));
    assert!(logs[0].contains("invalid redirect location"));
    assert!(
        clean(&error)
            .error_message
            .contains("invalid redirect location")
    );
}

#[tokio::test]
async fn aborted_redirect_preserves_only_approved_endpoint() {
    let (error, logs, count) = abort_redirect(redirect(SIGNED_LOCATION)).await;
    assert_eq!(count, 1);
    let fault = service(&error);
    assert_eq!(fault.endpoint, format!("{REDIRECT_ORIGIN}/redirected"));
    assert_eq!(fault.code.as_deref(), Some("RedirectTransport"));
    assert!(logs[0].contains("/redirected"));
    assert!(clean(&error).error_message.contains("/redirected"));
}

#[tokio::test]
async fn refuse_unapproved_or_ambiguous_destinations() {
    for location in [
        "//other.invalid/redirected?sig=redirect-marker",
        "https://other.invalid/redirected?sig=redirect-marker",
        "/other?sig=redirect-marker",
        "/redirected?sig=redirect-marker#fragment",
        "/redirected?sig=redirect-marker&SIG=synthetic",
        "/redirected?sig=bad%zz",
        "/redirected?comp=block&sig=redirect-marker",
        "/redirected",
    ] {
        let (_, _, count) = abort_redirect(redirect(location)).await;
        assert_eq!(count, 0);
    }
    let mut two = redirect(SIGNED_LOCATION);
    two.headers_mut()
        .append("location", SIGNED_LOCATION.parse().unwrap());
    assert_eq!(abort_redirect(two).await.2, 0);
}

#[tokio::test]
async fn signed_container_handoff_never_forwards_block_data() {
    let (port, mut commands) = BlockPort::channel();
    let (sent, mut observed) = mpsc::channel(2);
    let port = port
        .with_container_redirect("/redirected", move |request| {
            let sent = sent.clone();
            async move {
                sent.send(request).await.unwrap();
                Ok(created())
            }
        })
        .unwrap();
    let transport = async move {
        let create = commands.recv().await.unwrap();
        assert!(matches!(create.action, BlockAction::Create));
        create.reply.send(Ok(redirect(SIGNED_LOCATION))).unwrap();
        let stage = commands.recv().await.unwrap();
        assert!(matches!(stage.action, BlockAction::Stage { .. }));
        stage.reply.send(Ok(redirect(SIGNED_LOCATION))).unwrap();
        assert!(commands.recv().await.is_none(), "unexpected commit");
    };
    let (outcome, ()) = tokio::join!(write_redirected_archive(signed_sink(port)), transport);
    let error = outcome.unwrap_err();
    assert_eq!(service(&error).operation, "upload");
    clean(&error);
    assert_eq!(observed.recv().await.unwrap().uri().path(), "/redirected");
    assert!(observed.recv().await.is_none());
}
