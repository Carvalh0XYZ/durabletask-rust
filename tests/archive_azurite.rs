//! Isolated CI only. Adapted from durabletask-go/exporthistory/storage_azurite_test.go
//! and durabletask-python's history_export/test_azure_blob_writer_e2e.py.
#![cfg(feature = "emulator-tests")]
#[path = "archive_azurite/export_scheduler.rs"]
mod export_scheduler;
use anyhow::{Context as _, Result, ensure};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use durabletask::{
    HistoryQuery,
    archive_delivery::{
        ArchiveBlob,
        blocks::{BLOCK_SIZE, BlockPort, BlockReader, ReadEnd, ReaderFault},
    },
    blob_options::{BlobAuth, BlobFailure, BlobOptions, BlobPolicy},
    export_client::storage::{
        ExportObject, ExportRequest, ExportSink, ExportUpload, PreparedExport, blob_object_name,
    },
    export_delivery::{ArchiveOptions, ArchiveSink, archive_object},
    export_encoding::{content_encoding_for, content_type_for, serialize_history},
    export_models::{ExportDestination, ExportFormat, ExportFormatKind as Kind},
    export_stream::{serialize_history as go_history, write_archive},
    payload_transport::{BlobExchange, Compression, Gzip},
    wire::{
        ExecutionCompletedEvent, ExecutionStartedEvent, GenericEvent, HistoryChunk, HistoryEvent,
        OrchestrationInstance, OrchestrationState, OrchestrationStatus as S,
        history_event::EventType as Event,
    },
};
use ring::hmac;
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    net::TcpStream,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tonic::codegen::http::{Request, Response};
use uuid::Uuid;

const ROOT: &str = "http://127.0.0.1:10000/archivefixture";
struct Loopback;
impl BlobExchange for Loopback {
    type Body = io::Cursor<Vec<u8>>;
    async fn send(
        &self,
        req: Request<Arc<[u8]>>,
        auth: BlobAuth,
    ) -> Result<Response<Self::Body>, BlobFailure> {
        if auth != BlobAuth::SharedKey {
            return Err(BlobFailure::Transport);
        }
        tokio::task::spawn_blocking(move || exchange(req))
            .await
            .map_err(|_| BlobFailure::Transport)?
            .map(|r| r.map(io::Cursor::new))
            .map_err(|_| BlobFailure::Transport)
    }
}

// A single HTTP/1.1 exchange with the dedicated local Azurite account.
// No proxy, redirects, external account configuration or credential discovery.
fn exchange(req: Request<Arc<[u8]>>) -> Result<Response<Vec<u8>>> {
    ensure!(req.uri().to_string().starts_with(&format!("{ROOT}/")));
    let mut fields = BTreeMap::new();
    for (name, value) in req.headers() {
        if name.as_str().starts_with("x-ms-") {
            fields.insert(name.to_string(), value.to_str()?.to_owned());
        }
    }
    fields.insert(
        "x-ms-date".into(),
        chrono::DateTime::<chrono::Utc>::from(SystemTime::now())
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string(),
    );
    fields.insert("x-ms-version".into(), "2024-08-04".into());
    let headers = fields
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    let mut resource = format!("/archivefixture{}", req.uri().path());
    let mut params = BTreeMap::new();
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').context("missing parameter")?;
            params.insert(
                key,
                value
                    .replace("%2B", "+")
                    .replace("%2F", "/")
                    .replace("%3D", "="),
            );
        }
    }
    for (key, value) in params {
        resource.push_str(&format!("\n{key}:{value}"));
    }
    let len = req.body().len();
    let length = if len == 0 {
        String::new()
    } else {
        len.to_string()
    };
    let canonical = [
        req.method().as_str(),
        "",
        "",
        &length,
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]
    .join("\n");
    let message = format!("{canonical}\n{headers}{resource}");
    let bytes = STANDARD.decode(std::env::var("DTS_AZURITE_KEY")?)?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, &bytes);
    let signature = STANDARD.encode(hmac::sign(&key, message.as_bytes()).as_ref());
    let timeout = Some(Duration::from_secs(10));
    let mut stream =
        TcpStream::connect_timeout(&"127.0.0.1:10000".parse()?, Duration::from_secs(5))?;
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    write!(
        stream,
        "{} {} HTTP/1.1\r\nHost: 127.0.0.1:10000\r\nConnection: close\r\nContent-Length: {len}\r\n{}Authorization: SharedKey archivefixture:{signature}\r\n\r\n",
        req.method(),
        req.uri().path_and_query().unwrap(),
        headers.replace('\n', "\r\n")
    )?;
    stream.write_all(req.body())?;
    let mut bytes = Vec::new();
    stream.take(8 << 20).read_to_end(&mut bytes)?;
    let end = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .context("response framing")?;
    let mut lines = std::str::from_utf8(&bytes[..end])?.split("\r\n");
    let status = lines
        .next()
        .and_then(|s| s.split_whitespace().nth(1))
        .context("status")?
        .parse::<u16>()?;
    let mut response = Response::builder().status(status);
    for line in lines {
        let (name, value) = line.split_once(':').context("response header")?;
        response = response.header(name, value.trim());
    }
    let mut body = &bytes[end + 4..];
    let mut decoded = Vec::new();
    if response
        .headers_ref()
        .unwrap()
        .get("transfer-encoding")
        .is_some_and(|v| v == "chunked")
    {
        loop {
            let pos = body
                .windows(2)
                .position(|w| w == b"\r\n")
                .context("chunk size")?;
            let size = usize::from_str_radix(std::str::from_utf8(&body[..pos])?, 16)?;
            body = &body[pos + 2..];
            if size == 0 {
                break;
            }
            let (chunk, tail) = body.split_at_checked(size).context("short chunk")?;
            decoded.extend_from_slice(chunk);
            body = tail.strip_prefix(b"\r\n").context("chunk ending")?;
        }
    } else {
        decoded.extend_from_slice(body);
    }
    Ok(response.body(decoded)?)
}
fn connection() -> Result<String> {
    Ok(format!(
        "BlobEndpoint={ROOT};AccountName=archivefixture;AccountKey={}",
        std::env::var("DTS_AZURITE_KEY")?
    ))
}
fn fetch(method: &str, path: &str) -> Result<Response<Vec<u8>>> {
    exchange(
        Request::builder()
            .method(method)
            .uri(format!("{ROOT}/{path}"))
            .body(Arc::from([]))?,
    )
}
struct Fixture {
    primary: String,
    secondary: String,
    port: BlockPort,
}
impl Fixture {
    fn new() -> Result<Self> {
        ensure!(
            std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
            "Azurite tests require CI"
        );
        let (port, mut rx) = BlockPort::channel();
        tokio::spawn(async move {
            while let Some(command) = rx.recv().await {
                command.execute(&Loopback).await;
            }
        });
        Ok(Self {
            primary: format!("archive{}", Uuid::new_v4().simple()),
            secondary: format!("archive{}", Uuid::new_v4().simple()),
            port,
        })
    }
    fn sink(&self, allowed: &[&str]) -> Result<ArchiveSink<BlockPort>> {
        Ok(ArchiveSink::new(
            ArchiveOptions {
                container: &self.primary,
                allowed_containers: allowed,
                connection_string: &connection()?,
                allow_insecure_http: true,
                ..Default::default()
            },
            self.port.clone(),
        )?)
    }
    fn get(&self, container: &str, name: &str) -> Result<Response<Vec<u8>>> {
        let response = fetch("GET", &format!("{container}/{name}"))?;
        ensure!(
            response.status() == 200,
            "GET failed with {}",
            response.status()
        );
        Ok(response)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        for name in [&self.primary, &self.secondary] {
            let result = fetch("DELETE", &format!("{name}?restype=container"));
            if !std::thread::panicking() {
                assert!(
                    matches!(result,Ok(r) if matches!(r.status().as_u16(),202|404)),
                    "Azurite cleanup failed"
                );
            }
        }
    }
}
async fn put(sink: &mut ArchiveSink<BlockPort>, object: ExportObject, bytes: &[u8]) -> Result<()> {
    let mut upload = sink.begin(object).await?;
    upload.write(bytes).await?;
    upload.commit().await
}
fn events(id: &str, execution: &str) -> Vec<HistoryEvent> {
    vec![
        HistoryEvent {
            event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: id.into(),
                    execution_id: Some(execution.into()),
                }),
                ..Default::default()
            })),
            ..Default::default()
        },
        HistoryEvent {
            event_id: 1,
            event_type: Some(Event::ExecutionCompleted(ExecutionCompletedEvent {
                orchestration_status: S::Completed.into(),
                ..Default::default()
            })),
            ..Default::default()
        },
    ]
}

#[tokio::test]
async fn opaque_gzip_round_trip_and_overwrite() -> Result<()> {
    let f = Fixture::new()?;
    let mut sink = f.sink(&[])?;
    let name = format!("batch-job/{}.jsonl.gz", "a".repeat(64));
    let mut object = archive_object(
        &f.primary,
        &name,
        "instance-1",
        "execution-1",
        "1.0",
        Kind::JsonlGzip,
    );
    let bytes = go_history(
        events("instance-1", "execution-1").into_iter().map(Some),
        Kind::JsonlGzip,
        &HistoryQuery::new("", 0, 1 << 20)?,
    )
    .await?;
    put(&mut sink, object.clone(), &bytes).await?;
    let response = f.get(&f.primary, &name)?;
    let h = response.headers();
    assert_eq!(h["content-type"], "application/gzip");
    assert!(!h.contains_key("content-encoding"));
    assert_eq!(
        h["x-ms-meta-instanceidbase64"],
        URL_SAFE_NO_PAD.encode("instance-1").as_str()
    );
    assert_eq!(h["x-ms-meta-schemaversion"], "1.0");
    assert_eq!(response.body(), &bytes);
    let text = String::from_utf8(Gzip.decode(response.body(), 1 << 20)?)?;
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("ExecutionStarted") && lines[1].contains("ExecutionCompleted"));
    object.content_type = "text/plain";
    put(&mut sink, object, b"second write").await?;
    assert_eq!(f.get(&f.primary, &name)?.body().as_slice(), b"second write");
    Ok(())
}

#[tokio::test]
async fn allowed_and_denied_containers() -> Result<()> {
    let f = Fixture::new()?;
    let name = "prefix/object.json";
    let object = |container: &str| {
        archive_object(
            container,
            name,
            "instance-1",
            "execution-1",
            "1.0",
            Kind::Json,
        )
    };
    let mut restricted = f.sink(&[])?;
    let error = put(&mut restricted, object(&f.secondary), b"payload")
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<durabletask::export_client::ExportError>(),
        Some(durabletask::export_client::ExportError::Validation { .. })
    ));
    assert!(error.to_string().contains("is not allowed by this worker"));
    assert_eq!(
        fetch("GET", &format!("{}/{name}", f.secondary))?.status(),
        404
    );
    let mut sink = f.sink(&[&f.secondary])?;
    for container in [&f.primary, &f.secondary] {
        put(&mut sink, object(container), b"[]").await?;
        assert_eq!(f.get(container, name)?.body().as_slice(), b"[]");
    }
    Ok(())
}

#[tokio::test]
async fn pinned_unicode_identifiers_round_trip() -> Result<()> {
    let f = Fixture::new()?;
    let mut sink = f.sink(&[])?;
    let (id, execution) = ("日本語-café-😀", "実行-é-🚀");
    let kind = Kind::JsonlGzip;
    let limits = HistoryQuery::new("", 0, 1 << 20)?;
    let request = ExportRequest::new(
        id.into(),
        ExportDestination::new(f.primary.clone(), None)?,
        ExportFormat {
            kind,
            ..Default::default()
        },
    )?;
    let at = chrono::DateTime::from_timestamp(1735689601, 0).unwrap();
    let state = OrchestrationState {
        instance_id: id.into(),
        execution_id: Some(execution.into()),
        orchestration_status: S::Completed.into(),
        completed_timestamp: Some(prost_types::Timestamp {
            seconds: at.timestamp(),
            nanos: 0,
        }),
        ..Default::default()
    };
    let PreparedExport::Read { object, .. } = request.prepare(Ok(Some(state)), &limits)? else {
        anyhow::bail!("missing archive")
    };
    let name = blob_object_name(at, id, kind);
    assert_eq!(object.name, name);
    let mut chunk = Some(HistoryChunk {
        events: events(id, execution),
    });
    write_archive(
        async || Ok(chunk.take()),
        sink.begin(object).await?,
        kind,
        &limits,
        Some((id, execution)),
    )
    .await?;
    let response = f.get(&f.primary, &name)?;
    for (key, value) in [("instanceid", id), ("executionid", execution)] {
        assert!(!response.headers().contains_key(format!("x-ms-meta-{key}")));
        let field = format!("x-ms-meta-{key}base64");
        assert_eq!(
            URL_SAFE_NO_PAD.decode(response.headers()[field.as_str()].as_bytes())?,
            value.as_bytes()
        );
    }
    let text = String::from_utf8(Gzip.decode(response.body(), 1 << 20)?)?;
    assert!(text.contains(id) && text.contains(execution));
    Ok(())
}

#[tokio::test]
async fn failed_sources_preserve_committed_blob() -> Result<()> {
    let f = Fixture::new()?;
    let mut sink = f.sink(&[])?;
    let name = "subject.json";
    let object = || archive_object(&f.primary, name, "subject", "A", "1.0", Kind::Json);
    let limits = HistoryQuery::new("", 0, 8 << 20)?;
    let mut chunks = Some(HistoryChunk {
        events: events("subject", "A"),
    });
    write_archive(
        async || Ok(chunks.take()),
        sink.begin(object()).await?,
        Kind::Json,
        &limits,
        Some(("subject", "A")),
    )
    .await?;
    let original = f.get(&f.primary, name)?.into_body();
    let (tx, reader) = BlockReader::channel();
    let fault = ReaderFault::classify([io::Error::from(io::ErrorKind::UnexpectedEof).into()]);
    tx.try_send((vec![b'x'; BLOCK_SIZE], ReadEnd::Failed(fault)))
        .unwrap();
    let error = reader
        .publish(sink.begin(object()).await?)
        .await
        .unwrap_err();
    assert!(
        error
            .downcast_ref::<ReaderFault>()
            .unwrap()
            .io_kinds
            .contains(&io::ErrorKind::UnexpectedEof)
    );
    assert_eq!(f.get(&f.primary, name)?.body(), &original);
    for (kind, message) in [
        (io::ErrorKind::Other, "source failed after staged block"),
        (io::ErrorKind::Other, "EOF"),
        (io::ErrorKind::UnexpectedEof, "unexpected EOF"),
    ] {
        let mut batch = events("subject", "A");
        batch.truncate(1);
        batch.push(HistoryEvent {
            event_id: 1,
            event_type: Some(Event::GenericEvent(GenericEvent {
                data: Some("x".repeat(2 * BLOCK_SIZE)),
            })),
            ..Default::default()
        });
        // Force the bounded pipeline to drain the large event before the source fails.
        batch.extend([HistoryEvent::default(), HistoryEvent::default()]);
        let mut chunk = Some(HistoryChunk { events: batch });
        let err = write_archive(
            async || match chunk.take() {
                Some(part) => Ok(Some(part)),
                None => Err(io::Error::new(kind, message).into()),
            },
            sink.begin(object()).await?,
            Kind::Json,
            &limits,
            Some(("subject", "A")),
        )
        .await
        .unwrap_err();
        assert_eq!(err.downcast_ref::<io::Error>().unwrap().kind(), kind);
        assert_eq!(err.to_string(), message);
        assert_eq!(f.get(&f.primary, name)?.body(), &original);
    }
    Ok(())
}

#[tokio::test]
async fn python_json_and_encoded_jsonl_headers() -> Result<()> {
    let mut f = Fixture::new()?;
    let conn = connection()?;
    let mut options = BlobOptions::connection_string(&conn);
    options.container = &f.primary;
    options.allow_insecure_http = true;
    let policy = BlobPolicy::new(options)?;
    for (id, kind, name) in [
        ("inst-json", Kind::Json, "json/test.json"),
        ("inst-gz", Kind::JsonlGzip, "gz/test.jsonl.gz"),
    ] {
        let format = ExportFormat {
            kind,
            ..Default::default()
        };
        let blob = ArchiveBlob {
            payload: serialize_history(&[], id, &format, None)?,
            content_type: content_type_for(&format),
            content_encoding: content_encoding_for(&format),
            metadata: serde_json::json!({"instance_id":id}),
        };
        blob.publish(&mut f.port, &policy, &f.primary, name).await?;
        let response = f.get(&f.primary, name)?;
        assert_eq!(response.body(), &blob.payload);
        if kind == Kind::Json {
            assert_eq!(response.headers()["content-type"], "application/json");
            let doc: serde_json::Value = serde_json::from_slice(response.body())?;
            assert_eq!(doc["instance_id"], "inst-json");
            assert_eq!(doc["events"], serde_json::json!([]));
        } else {
            assert_eq!(response.headers()["content-type"], "application/x-ndjson");
            assert_eq!(response.headers()["content-encoding"], "gzip");
            let text = String::from_utf8(Gzip.decode(response.body(), 1 << 20)?)?;
            let first: serde_json::Value = serde_json::from_str(text.lines().next().unwrap())?;
            assert_eq!(first["instance_id"], "inst-gz");
            assert_eq!(first["kind"], "metadata");
        }
    }
    Ok(())
}
