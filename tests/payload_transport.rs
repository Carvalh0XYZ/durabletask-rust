// durabletask-go/payload/{file,azure_blob_read,azure_blob_access}_test.go,
// samples/largepayloads and durabletask-python test_large_payload.py.
use durabletask::{
    blob_options::{BlobAuth, BlobFailure, BlobOptions, BlobPolicy, BlobStore, BlobTarget},
    payload::{AsyncPayloadStore, FileStore, PayloadError, PayloadPolicy, PayloadStore},
    payload_transport::{
        BlobClient, BlobDownload, BlobTransport, Compression, FilePublication, Gzip,
        PublicationFailure, PythonOptions, StorageSettings, read_blob_body,
    },
};
use std::{
    cell::Cell,
    error::Error,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use uuid::Uuid;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("dts-publish-{}", Uuid::new_v4())))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct SyncFailure {
    fail_file: bool,
    file: Cell<usize>,
    directory: Cell<usize>,
}
impl FilePublication for SyncFailure {
    fn sync_file(&self, file: &File) -> io::Result<()> {
        self.file.set(self.file.get() + 1);
        if self.fail_file {
            return Err(io::Error::other("injected sync failure"));
        }
        file.sync_all()
    }
    fn sync_directory(&self, _: &Path) -> io::Result<()> {
        self.directory.set(self.directory.get() + 1);
        Err(io::Error::other("injected sync failure"))
    }
}

#[test]
fn failed_sync_never_returns_a_reference_or_publishes_unsynced_bytes() -> anyhow::Result<()> {
    for reused in [false, true] {
        for fail_file in [false, true] {
            let dir = Directory::new();
            let store = FileStore::new(&dir.0, 64)?;
            if reused {
                store.upload(b"payload", None)?;
            }
            let fail = SyncFailure {
                fail_file,
                file: Cell::new(0),
                directory: Cell::new(0),
            };
            let error = store.publish_while(b"payload", &fail, || true).unwrap_err();
            assert_eq!(error.source().unwrap().to_string(), "injected sync failure");
            assert_eq!(fail.file.get(), 1);
            assert_eq!(fail.directory.get(), usize::from(!fail_file));
            if !reused && fail_file {
                assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
            }
            let location = store.upload(b"payload", None)?;
            assert_eq!(store.download(&location, 64)?, b"payload");
        }
    }
    Ok(())
}

struct Collision<'a> {
    winner: &'a [u8],
    cancel: bool,
    stopped: Cell<bool>,
}

impl FilePublication for Collision<'_> {
    fn rename(&self, _: &Path, to: &Path) -> io::Result<()> {
        fs::write(to, self.winner)?;
        self.stopped.set(self.cancel);
        Err(io::Error::other("injected rename failure"))
    }
}

#[test]
fn matching_rename_winner_is_flushed_and_readable_without_write_access() -> anyhow::Result<()> {
    let dir = Directory::new();
    let store = FileStore::new(&dir.0, 64)?;
    let race = Collision {
        winner: b"payload",
        cancel: false,
        stopped: Cell::new(false),
    };
    let location = store.publish_while(b"payload", &race, || true)?;
    assert_eq!(fs::read_dir(&dir.0)?.count(), 1);
    #[cfg(windows)]
    let _reader = {
        use std::os::windows::fs::OpenOptionsExt;
        // Allow other readers, but reject any handle that requests write access.
        let path = fs::read_dir(&dir.0)?.next().unwrap()?.path();
        File::options().read(true).share_mode(1).open(path)?
    };
    assert_eq!(store.download(&location, 64)?, b"payload");
    Ok(())
}

#[test]
fn rename_collision_keeps_cancellation_and_original_io_error() -> anyhow::Result<()> {
    for winner in [b"payload".as_slice(), b"short"] {
        let dir = Directory::new();
        let store = FileStore::new(&dir.0, 64)?;
        let race = Collision {
            winner,
            cancel: true,
            stopped: Cell::new(false),
        };
        let error = store
            .publish_while(b"payload", &race, || !race.stopped.get())
            .unwrap_err();
        assert!(matches!(&error, PayloadError::Cancelled(_)));
        assert!(!error.is_permanent());
        let source = error
            .source()
            .unwrap()
            .downcast_ref::<PublicationFailure>()
            .unwrap();
        assert_eq!(
            source.source().unwrap().to_string(),
            "injected rename failure"
        );
        assert!(!source.to_string().contains("SHA-256 mismatch"));
        assert_eq!(fs::read_dir(&dir.0)?.count(), 1);
    }
    Ok(())
}

#[test]
fn colliding_corruption_is_diagnostic_and_retryable() -> anyhow::Result<()> {
    let dir = Directory::new();
    let store = FileStore::new(&dir.0, 64)?;
    let race = Collision {
        winner: b"short",
        cancel: false,
        stopped: Cell::new(false),
    };
    let error = store.publish_while(b"payload", &race, || true).unwrap_err();
    assert!(!error.is_permanent());
    assert!(error.to_string().contains("SHA-256 mismatch"));
    assert_eq!(
        error.source().unwrap().source().unwrap().to_string(),
        "injected rename failure"
    );
    let repaired = store.upload(b"payload", None)?;
    assert_eq!(store.download(&repaired, 64)?, b"payload");
    Ok(())
}

#[test]
fn repair_with_an_open_reader_preserves_content_address() -> anyhow::Result<()> {
    let dir = Directory::new();
    let store = FileStore::new(&dir.0, 64)?;
    let original = store.upload(b"payload", None)?;
    let path = fs::read_dir(&dir.0)?.next().unwrap()?.path();
    fs::write(&path, b"short")?;
    let mut options = File::options();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(1 | 2);
    }
    let reader = options.open(&path)?;
    let result = store.upload(b"payload", None);
    drop(reader);
    #[cfg(windows)]
    let result = {
        let error = result.unwrap_err();
        assert!(!error.is_permanent());
        assert!(error.to_string().contains("failed to publish payload file"));
        store.upload(b"payload", None)
    };
    let repaired = result?;
    assert_eq!(repaired, original);
    assert_eq!(store.download(&repaired, 64)?, b"payload");
    Ok(())
}

#[test]
fn sample_settings_restrict_http_and_isolate_each_container() -> anyhow::Result<()> {
    let local = "BlobEndpoint=http://127.0.0.1:10000/account;AccountName=a;AccountKey=b";
    assert!(StorageSettings::new(local, false).is_err());
    assert!(
        StorageSettings::new(
            "BlobEndpoint=http://example.com:10000/account;AccountName=a;AccountKey=b",
            true
        )
        .is_err()
    );
    assert!(
        StorageSettings::new(&format!("{local};QueueEndpoint=http://example.com"), true).is_err()
    );
    let settings = StorageSettings::new(local, true)?;
    assert!(settings.options().allow_insecure_http);
    BlobPolicy::new(settings.options())?;
    let secure = "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;EndpointSuffix=core.windows.net";
    let first = StorageSettings::new(secure, false)?;
    let second = StorageSettings::new(secure, false)?;
    assert!(first.options().container.starts_with("dtgolarge"));
    assert_ne!(first.options().container, second.options().container);
    BlobPolicy::new(first.options())?;
    Ok(())
}

#[test]
fn python_store_exposes_effective_default_and_custom_options() -> anyhow::Result<()> {
    let connection = "UseDevelopmentStorage=true";
    let default = PythonOptions::new(connection).open(Recorder::default(), Gzip)?;
    let options = default.options();
    assert_eq!(options.connection_string, connection);
    assert_eq!(options.threshold_bytes, 262_144);
    assert_eq!(options.max_stored_payload_bytes, 10 * 1024 * 1024);
    assert!(options.enable_compression);
    assert_eq!(options.container_name, "durabletask-payloads");
    assert_eq!(default.defaults(), (262_144, 10 * 1024 * 1024));
    let mut custom = PythonOptions::new(connection);
    custom.threshold_bytes = 500_000;
    custom.container_name = "my-container";
    let custom = custom.open(Recorder::default(), Gzip)?;
    assert_eq!(custom.options().threshold_bytes, 500_000);
    assert_eq!(custom.options().container_name, "my-container");
    assert!(
        custom
            .validate_token("blob:v1:my-container:example")
            .is_ok()
    );
    assert!(
        custom
            .validate_token("blob:v1:durabletask-payloads:example")
            .is_err()
    );
    Ok(())
}

struct Reset;
impl Read for Reset {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::ErrorKind::ConnectionReset.into())
    }
}

#[test]
fn gzip_integrity_and_interrupted_transport_have_distinct_dispositions() -> anyhow::Result<()> {
    let data = b"payload payload payload";
    let valid = Gzip.encode(data)?;
    let mut bad = valid.clone();
    let crc = bad.len() - 8;
    bad[crc] ^= 0xff;
    let stop = AtomicBool::new(false);
    for body in [
        b"not gzip at all".as_slice(),
        bad.as_slice(),
        &[],
        &valid[..valid.len() / 2],
    ] {
        let error = read_blob_body(body, true, 1024, &stop).unwrap_err();
        assert!(matches!(error, PayloadError::Integrity));
        assert!(error.is_permanent());
    }
    for at in [4, valid.len() / 2] {
        let error = read_blob_body((&valid[..at]).chain(Reset), true, 1024, &stop).unwrap_err();
        assert_eq!(
            error
                .source()
                .and_then(|source| source.downcast_ref::<io::Error>())
                .map(io::Error::kind),
            Some(io::ErrorKind::ConnectionReset)
        );
        assert!(!error.is_permanent());
    }
    assert_eq!(read_blob_body(valid.as_slice(), true, 1024, &stop)?, data);
    Ok(())
}

#[test]
fn gzip_decodes_concatenated_members_and_enforces_both_limits() -> anyhow::Result<()> {
    // RFC 1952 member for "hello world" with fixed Huffman codes.
    let fixture = [
        31, 139, 8, 0, 0, 0, 0, 0, 0, 3, 203, 72, 205, 201, 201, 87, 40, 207, 47, 202, 73, 1, 0,
        133, 17, 74, 13, 11, 0, 0, 0,
    ];
    let stop = AtomicBool::new(false);
    assert_eq!(
        read_blob_body(&fixture[..], true, 64, &stop)?,
        b"hello world"
    );
    let mut joined = fixture.to_vec();
    joined.extend(fixture);
    assert_eq!(
        read_blob_body(joined.as_slice(), true, 64, &stop)?,
        b"hello worldhello world"
    );
    let too_large = Gzip.encode(&[b'x'; 65])?;
    assert!(matches!(
        read_blob_body(too_large.as_slice(), true, 64, &stop),
        Err(PayloadError::TooLarge { maximum: 64, .. })
    ));
    let excess = Gzip.encode(&[])?.repeat(8);
    assert!(matches!(
        read_blob_body(excess.as_slice(), true, 64, &stop),
        Err(PayloadError::TooLarge { maximum: 128, .. })
    ));
    Ok(())
}

#[derive(Default, Clone)]
struct Recorder {
    body: Arc<Mutex<Vec<u8>>>,
    wrong_origin: bool,
    status: u16,
    signed: bool,
    requests: Arc<Mutex<Vec<String>>>,
    thread: Option<thread::ThreadId>,
}
impl Recorder {
    fn check_thread(&self) {
        if let Some(id) = self.thread {
            assert_eq!(id, thread::current().id());
        }
    }
}
impl BlobTransport for Recorder {
    fn destination(&self, target: &BlobTarget) -> String {
        if self.wrong_origin {
            return "https://unlisted.blob.core.windows.net/mycontainer/blob".into();
        }
        target.url()
    }
    async fn create(&self, _: &str, _: &str, _: BlobAuth) -> Result<(), BlobFailure> {
        self.check_thread();
        Ok(())
    }
    async fn put(
        &self,
        _: &BlobTarget,
        body: Vec<u8>,
        _: bool,
        _: usize,
        _: String,
    ) -> Result<(), BlobFailure> {
        self.check_thread();
        *self.body.lock().unwrap() = body;
        Ok(())
    }
    async fn get(&self, target: &BlobTarget, limit: usize) -> Result<BlobDownload, BlobFailure> {
        self.check_thread();
        let mut url = target.url();
        if self.signed {
            assert_eq!(target.auth(), BlobAuth::Sas);
            url.push_str("?sig=configured");
        }
        self.requests.lock().unwrap().push(url);
        let bytes = self.body.lock().unwrap().clone();
        assert!(bytes.len() <= limit);
        Ok(BlobDownload {
            status: if self.status == 0 { 200 } else { self.status },
            bytes,
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn constructed_destination_must_match_the_authorized_account() -> anyhow::Result<()> {
    let mut options = BlobOptions::identity("https://account.blob.core.windows.net");
    options.container = "mycontainer";
    options.additional_accounts = &["https://other.blob.core.windows.net"];
    let recorder = Recorder {
        wrong_origin: true,
        ..Default::default()
    };
    let store = BlobStore::new(
        BlobPolicy::new(options)?,
        BlobClient::new(recorder.clone(), Gzip),
    );
    for host in ["account", "other"] {
        let url = format!("https://{host}.blob.core.windows.net/mycontainer/blob");
        let token = format!("blob:v2:{url}");
        assert!(matches!(
            store.validate_token(&token),
            Err(PayloadError::InvalidReference)
        ));
        assert!(matches!(
            store.download_async(&token, 1024).await,
            Err(PayloadError::InvalidReference)
        ));
        assert!(matches!(
            store.resolve_location(&url, 1024).await,
            Err(PayloadError::InvalidReference)
        ));
    }
    assert!(recorder.requests.lock().unwrap().is_empty());
    Ok(())
}

fn signed_store(recorder: Recorder) -> anyhow::Result<BlobStore<BlobClient<Recorder, Gzip>>> {
    let mut options = BlobOptions::connection_string(
        "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=2024-01-01&sig=configured",
    );
    options.container = "mycontainer";
    Ok(BlobStore::new(
        BlobPolicy::new(options)?,
        BlobClient::new(recorder, Gzip),
    ))
}

#[tokio::test]
async fn signed_partial_content_and_body_only_errors_stay_distinct() -> anyhow::Result<()> {
    let url = "https://account.blob.core.windows.net/mycontainer/blob";
    let recorder = Recorder {
        status: 206,
        signed: true,
        ..Default::default()
    };
    *recorder.body.lock().unwrap() = b"payload".to_vec();
    let store = signed_store(recorder.clone())?;
    assert_eq!(store.resolve_location(url, 1024).await?, b"payload");
    assert_eq!(
        *recorder.requests.lock().unwrap(),
        [format!("{url}?sig=configured")]
    );
    for body in [
        r#"<Error><Code>BlobNotFound</Code><Message>sig=configured</Message></Error>"#,
        r#"{"error":{"code":"BlobNotFound","message":"sig=configured"}}"#,
        r#"{"odata.error":{"code":"BlobNotFound"}}"#,
        r#"{"code":"BlobNotFound"}"#,
    ] {
        let recorder = Recorder {
            status: 404,
            signed: true,
            ..Default::default()
        };
        *recorder.body.lock().unwrap() = body.as_bytes().to_vec();
        let error = signed_store(recorder)?
            .resolve_location(url, 1024)
            .await
            .unwrap_err();
        assert!(matches!(error, PayloadError::InvalidReference));
        assert!(!error.to_string().contains("configured"));
    }
    Ok(())
}

struct Gate {
    owner: thread::ThreadId,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    called: Arc<AtomicBool>,
}
impl Gate {
    fn pause(&self) -> Result<(), BlobFailure> {
        self.called.store(true, Ordering::Release);
        assert_ne!(thread::current().id(), self.owner);
        self.entered
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(())
            .unwrap();
        self.release
            .lock()
            .unwrap()
            .recv()
            .map_err(|_| BlobFailure::Cancelled)
    }
}
impl Compression for Gate {
    fn encode(&self, data: &[u8]) -> Result<Vec<u8>, BlobFailure> {
        self.pause()?;
        Gzip.encode(data)
    }
    fn decode(&self, data: &[u8], limit: usize) -> Result<Vec<u8>, BlobFailure> {
        self.pause()?;
        Gzip.decode(data, limit)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn python_gzip_yields_without_moving_transport_off_the_executor() -> anyhow::Result<()> {
    let data = b"payload".repeat(1000);
    for enabled in [false, true] {
        for upload in [false, true] {
            let owner = thread::current().id();
            let recorder = Recorder {
                thread: Some(owner),
                ..Default::default()
            };
            if !upload {
                *recorder.body.lock().unwrap() = if enabled {
                    Gzip.encode(&data)?
                } else {
                    data.clone()
                };
            }
            let (tx, entered) = tokio::sync::oneshot::channel();
            let (release, rx) = std::sync::mpsc::channel();
            let called = Arc::new(AtomicBool::new(false));
            let gate = Gate {
                owner,
                entered: Mutex::new(Some(tx)),
                release: Mutex::new(rx),
                called: Arc::clone(&called),
            };
            let mut options = PythonOptions::new("UseDevelopmentStorage=true");
            options.enable_compression = enabled;
            let store = options.open(recorder.clone(), gate)?;
            let operation = async {
                if upload {
                    let token = store.upload_async(&data, None).await?;
                    assert!(store.recognizes(&token));
                    let stored = recorder.body.lock().unwrap().clone();
                    assert_eq!(
                        if enabled {
                            Gzip.decode(&stored, 10000)?
                        } else {
                            stored
                        },
                        data
                    );
                } else {
                    let downloaded = store
                        .download_async("blob:v1:durabletask-payloads:example", 10000)
                        .await?;
                    assert_eq!(downloaded, data);
                }
                Ok::<(), anyhow::Error>(())
            };
            tokio::pin!(operation);
            if enabled {
                tokio::select! {
                    result=&mut operation=>panic!("transfer finished before release {result:?}"),
                    result=entered=>result?,
                }
                release.send(())?;
            }
            operation.await?;
            assert_eq!(called.load(Ordering::Acquire), enabled);
        }
    }
    Ok(())
}

use durabletask::{
    payload::{MemoryStore, PayloadCodec},
    payload_transport::{BlobExchange, HttpBlobs, RequestFailure, externalize_rewind},
    wire::{
        ExecutionStartedEvent, HistoryEvent, OrchestratorResponse,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    },
    worker_drain::worker_run,
};
use tonic::codegen::http::{Method, Request, Response};

#[derive(Default)]
struct CountWrites(MemoryStore, std::sync::atomic::AtomicUsize);
impl PayloadPolicy for CountWrites {}
impl PayloadStore for CountWrites {
    fn upload(&self, bytes: &[u8], instance: Option<&str>) -> Result<String, PayloadError> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.upload(bytes, instance)
    }
    fn download(&self, url: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.0.download(url, limit)
    }
}

#[test]
fn rewind_shares_one_upload_per_event_identity() -> anyhow::Result<()> {
    let event = HistoryEvent {
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            input: Some("payload".into()),
            ..Default::default()
        })),
        ..Default::default()
    };
    let other = event.clone();
    for (entries, expected) in [([&event, &event], 1), ([&event, &other], 2)] {
        let store = CountWrites::default();
        let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
        let mut response = OrchestratorResponse::default();
        externalize_rewind(&codec, &mut response, 7, &entries, None)?;
        assert_eq!(store.1.load(Ordering::Relaxed), expected);
        let Some(Action::RewindOrchestration(rewind)) =
            &response.actions[0].orchestrator_action_type
        else {
            panic!("missing rewind")
        };
        assert_ne!(rewind.new_history[0], event);
        codec.hydrate(&mut response)?;
        let Some(Action::RewindOrchestration(rewind)) =
            &response.actions[0].orchestrator_action_type
        else {
            panic!("missing rewind")
        };
        assert_eq!(rewind.new_history, [event.clone(), event.clone()]);
    }
    Ok(())
}

type HttpRequest = Request<Arc<[u8]>>;
type Body = std::io::Cursor<Vec<u8>>;
#[derive(Clone, Default)]
struct Exchange {
    calls: Arc<Mutex<Vec<HttpRequest>>>,
    failures: Arc<Mutex<Vec<String>>>,
    status: u16,
    stored: bool,
    transparent: bool,
    bytes: Vec<u8>,
    fail: Option<Method>,
    allow_create: bool,
    omit_length: bool,
}
impl BlobExchange for Exchange {
    type Body = Body;
    async fn send(&self, request: HttpRequest, _: BlobAuth) -> Result<Response<Body>, BlobFailure> {
        let method = request.method().clone();
        assert!(!request.headers().contains_key("accept-encoding"));
        let create = request
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|field| field == "restype=container"));
        self.calls.lock().unwrap().push(request);
        if self.fail.as_ref() == Some(&method) && !(self.allow_create && create) {
            return Err(BlobFailure::Transport);
        }
        let mut response =
            Response::builder().status(if self.status == 0 { 200 } else { self.status });
        if self.status == 307 {
            response = response.header(
                "location",
                "https://unlisted.blob.core.windows.net/othercontainer/blob",
            );
        }
        let head = method == Method::HEAD;
        if self.stored && (head || !self.transparent) {
            response = response.header("content-encoding", "gzip");
        }
        let body = if head {
            Vec::new()
        } else if self.stored && self.transparent {
            Gzip.decode(&self.bytes, 1024)?
        } else {
            self.bytes.clone()
        };
        if !self.omit_length {
            response = response.header(
                "content-length",
                if head { self.bytes.len() } else { body.len() },
            );
        }
        Ok(response.body(Body::new(body)).unwrap())
    }
    fn failed(&self, error: &RequestFailure) {
        self.failures.lock().unwrap().push(error.to_string());
    }
}

const ACCOUNT: &str = "https://account.blob.core.windows.net";
const OTHER: &str = "https://other.blob.core.windows.net";

fn http_store(
    exchange: Exchange,
) -> anyhow::Result<BlobStore<BlobClient<HttpBlobs<Exchange>, Gzip>>> {
    let mut options = BlobOptions::identity(ACCOUNT);
    options.additional_accounts = &[OTHER];
    options.container = "mycontainer";
    options.max_payload_bytes = 64;
    Ok(BlobStore::new(
        BlobPolicy::new(options)?,
        BlobClient::new(HttpBlobs::new(exchange), Gzip),
    ))
}

#[tokio::test]
async fn redirects_never_dispatch_outside_either_authorized_origin() -> anyhow::Result<()> {
    let exchange = Exchange {
        status: 307,
        ..Default::default()
    };
    let store = http_store(exchange.clone())?;
    for origin in [ACCOUNT, OTHER] {
        let token = format!("blob:v2:{origin}/mycontainer/blob");
        assert!(store.download_async(&token, 64).await.is_err());
    }
    let calls = exchange.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (call, origin) in calls.iter().zip([ACCOUNT, OTHER]) {
        assert_eq!(call.uri().to_string(), format!("{origin}/mycontainer/blob"));
    }
    Ok(())
}

#[tokio::test]
async fn retries_sign_each_attempt_and_report_only_unsigned_destinations() -> anyhow::Result<()> {
    for operation in ["create", "upload", "download"] {
        let exchange = Exchange {
            allow_create: operation == "upload",
            status: 201,
            fail: Some(if operation == "download" {
                Method::GET
            } else {
                Method::PUT
            }),
            ..Default::default()
        };
        let mut options = BlobOptions::connection_string(
            "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=2024-01-01&sig=configured",
        );
        options.container = "mycontainer";
        let http = HttpBlobs::new(exchange.clone())
            .with_sas(ACCOUNT, "sv=2024-01-01&sig=configured")?
            .with_retries(1);
        let store = BlobStore::new(BlobPolicy::new(options)?, BlobClient::new(http, Gzip));
        let error = if operation == "download" {
            store
                .resolve_location(&format!("{ACCOUNT}/mycontainer/blob"), 1024)
                .await
                .unwrap_err()
        } else {
            store.upload_async(b"payload", None).await.unwrap_err()
        };
        assert!(
            error
                .to_string()
                .contains(&format!("{operation} Azure Blob payload"))
        );
        assert!(!format!("{error:?}").contains("configured"));
        let failure = error
            .source()
            .unwrap()
            .downcast_ref::<RequestFailure>()
            .unwrap();
        assert!(failure.url().starts_with(&format!("{ACCOUNT}/mycontainer")));
        assert!(!failure.url().contains('?'));
        assert_eq!(
            failure.source().unwrap().downcast_ref::<BlobFailure>(),
            Some(&BlobFailure::Transport)
        );
        let calls = exchange.calls.lock().unwrap();
        let failed: Vec<_> = calls
            .iter()
            .filter(|call| {
                (call.uri().query().unwrap().contains("restype=container"))
                    == (operation == "create")
            })
            .collect();
        assert_eq!(failed.len(), 2);
        for request in &failed {
            assert!(
                request
                    .uri()
                    .query()
                    .unwrap()
                    .split('&')
                    .any(|item| item == "sig=configured")
            );
        }
        assert_eq!(failed[0].uri(), failed[1].uri());
        assert_eq!(failed[0].body(), failed[1].body());
        let logs = exchange.failures.lock().unwrap();
        assert_eq!(logs.len(), 2);
        assert!(
            logs.iter()
                .all(|line| line.contains("transport failed") && !line.contains("configured"))
        );
    }
    Ok(())
}

#[tokio::test]
async fn bounded_http_reads_keep_wire_and_decoded_limits_separate() -> anyhow::Result<()> {
    let mut excess = Gzip.encode(&[])?.repeat(8);
    excess.extend(Gzip.encode(b"payload")?);
    for (stored, bytes, expected) in [
        (true, Gzip.encode(b"payload")?, None),
        (false, b"payload".to_vec(), None),
        (true, excess, Some(128)),
        (true, Gzip.encode(&[b'x'; 65])?, Some(64)),
        (true, b"not gzip".to_vec(), Some(0)),
    ] {
        let store = http_store(Exchange {
            omit_length: true,
            stored,
            bytes,
            ..Default::default()
        })?;
        for origin in [ACCOUNT, OTHER] {
            let result = store
                .download_async(&format!("blob:v2:{origin}/mycontainer/blob"), 1024)
                .await;
            match expected {
                None => assert_eq!(result?, b"payload"),
                Some(0) => assert!(matches!(result, Err(PayloadError::Integrity))),
                Some(bound) => assert!(
                    matches!(result,Err(PayloadError::TooLarge{maximum,..}) if maximum==bound)
                ),
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn stored_encoding_comes_from_properties_before_download() -> anyhow::Result<()> {
    let hash = "expected-payload-hash";
    let content = hash.repeat(10).into_bytes();
    let mut options = BlobOptions::identity(ACCOUNT);
    options.container = "container";
    let policy = BlobPolicy::new(options)?;
    let token = format!("blob:v2:{ACCOUNT}/container/blob");
    for (stored, want, transparent) in [
        (true, true, true),
        (true, true, false),
        (false, false, false),
        (false, true, false),
        (true, false, false),
    ] {
        let bytes = if stored {
            Gzip.encode(&content)?
        } else {
            content.clone()
        };
        let exchange = Exchange {
            stored,
            transparent,
            bytes,
            ..Default::default()
        };
        let http = HttpBlobs::new(exchange.clone());
        let result = http
            .verify_stored(&policy, &[&token], hash, want, 64, 1024)
            .await;
        if want == stored {
            result?;
        } else {
            assert!(result.unwrap_err().to_string().contains("stored gzip="));
        }
        let methods: Vec<_> = exchange
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|req| req.method().clone())
            .collect();
        assert_eq!(
            methods,
            if want == stored {
                vec![Method::HEAD, Method::GET]
            } else {
                vec![Method::HEAD]
            }
        );
    }
    Ok(())
}

struct HeldUpload {
    accepted: Arc<tokio::sync::Notify>,
    receipt: Arc<tokio::sync::Notify>,
    writes: std::sync::atomic::AtomicUsize,
}
impl BlobExchange for HeldUpload {
    type Body = Body;
    async fn send(&self, request: HttpRequest, _: BlobAuth) -> Result<Response<Body>, BlobFailure> {
        assert_eq!(request.method(), Method::PUT);
        if request.uri().query().is_none() && self.writes.fetch_add(1, Ordering::Relaxed) == 1 {
            self.accepted.notify_one();
            self.receipt.notified().await;
        }
        Ok(Response::builder()
            .status(201)
            .body(Body::new(vec![]))
            .unwrap())
    }
}
struct Intake(Arc<AtomicBool>);
impl Drop for Intake {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test(start_paused = true)]
async fn cleanup_waits_for_output_acknowledgement_or_retains_the_container() -> anyhow::Result<()> {
    use durabletask::{
        wire::ActivityResponse,
        worker_completion::{Delivery, Settlement},
        worker_filters::Settlement as Rpc,
        worker_options::{Registry, WorkerOptions},
    };
    use std::time::Duration;
    let subscription = WorkerOptions::default().prepare(Registry::default())?;
    for expire in [false, true] {
        let settings = StorageSettings::new(
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key",
            false,
        )?;
        let accepted = Arc::new(tokio::sync::Notify::new());
        let release = tokio::sync::Notify::new();
        let receipt = Arc::new(tokio::sync::Notify::new());
        let exchange = HeldUpload {
            accepted: accepted.clone(),
            receipt: receipt.clone(),
            writes: Default::default(),
        };
        let mut store = BlobStore::new(
            BlobPolicy::new(settings.options())?,
            BlobClient::new(HttpBlobs::new(exchange), Gzip),
        );
        let content = b"accepted-payload".repeat(32);
        store.upload_async(&content, None).await?;
        let closed = Arc::new(AtomicBool::new(false));
        let purged = AtomicBool::new(false);
        let acknowledged = AtomicBool::new(false);
        let deleted = AtomicBool::new(false);
        let (run, handle) = worker_run();
        let worker = run.run(
            &mut store,
            async |_| Ok(Intake(closed.clone())),
            async |_| Ok(()),
            async |store, ()| {
                let mut response = ActivityResponse {
                    completion_token: "upload".into(),
                    result: Some("accepted-payload".repeat(32)),
                    ..Default::default()
                };
                PayloadCodec::new(Some(&*store), 64, 1024)?
                    .externalize_async(&mut response, None)
                    .await?;
                let outcome = Delivery::Activity(response)
                    .send_with(
                        &subscription,
                        async |rpc| {
                            let Rpc::Activity(activity) = rpc else {
                                panic!("unexpected settlement")
                            };
                            assert_eq!(activity.completion_token, "upload");
                            assert!(activity.result.as_deref().unwrap().starts_with("blob:v2:"));
                            assert!(!closed.load(Ordering::Acquire));
                            acknowledged.store(true, Ordering::Release);
                            Ok(())
                        },
                        async |_| panic!("unexpected retry"),
                    )
                    .await?;
                assert!(matches!(outcome, Settlement::Completed));
                Ok(false)
            },
            async |_, _| anyhow::bail!("already accepted"),
        );
        let scenario = async {
            accepted.notified().await;
            anyhow::bail!("injected scenario failure")
        };
        let purge = async {
            purged.store(true, Ordering::Release);
            assert!(!closed.load(Ordering::Acquire));
            assert!(!deleted.load(Ordering::Acquire));
            if !expire {
                release.notify_one();
            }
            Ok(())
        };
        let delete = async |container: &str| {
            assert_eq!(container, settings.options().container);
            assert!(purged.load(Ordering::Acquire));
            assert!(acknowledged.load(Ordering::Acquire));
            assert!(closed.load(Ordering::Acquire));
            deleted.store(true, Ordering::Release);
            Ok(())
        };
        let storage = async {
            release.notified().await;
            receipt.notify_one();
            assert!(!deleted.load(Ordering::Acquire));
        };
        let workflow = async {
            let error = settings
                .run_with_cleanup(
                    worker,
                    &handle,
                    scenario,
                    purge,
                    Duration::from_secs(5),
                    delete,
                )
                .await
                .unwrap_err();
            if expire {
                release.notify_one();
            }
            error
        };
        let (error, ()) = tokio::join!(workflow, storage);
        assert!(format!("{error:#}").contains("injected scenario failure"));
        assert!(closed.load(Ordering::Acquire));
        assert!(purged.load(Ordering::Acquire));
        assert_eq!(deleted.load(Ordering::Acquire), !expire);
        assert_eq!(acknowledged.load(Ordering::Acquire), !expire);
        assert_eq!(
            error
                .downcast_ref::<tokio::time::error::Elapsed>()
                .is_some(),
            expire
        );
        if expire {
            assert!(error.to_string().contains("storage container dtgolarge"));
            assert!(
                error
                    .to_string()
                    .contains("retained because worker shutdown did not confirm drain")
            );
        }
    }
    Ok(())
}

#[test]
fn gzip_reduces_repeated_payloads_and_checks_later_members() -> anyhow::Result<()> {
    let data = b"Azure Blob payload ".repeat(512);
    let encoded = Gzip.encode(&data)?;
    assert!(encoded.len() < data.len());
    let mut decoded = Vec::new();
    flate2::read::GzDecoder::new(encoded.as_slice()).read_to_end(&mut decoded)?;
    assert_eq!(decoded, data);
    let mut joined = encoded.clone();
    joined.extend(&encoded);
    assert_eq!(Gzip.decode(&joined, 2 * data.len())?, data.repeat(2));
    let checksum = joined.len() - 8;
    joined[checksum] ^= 1;
    assert_eq!(
        Gzip.decode(&joined, 2 * data.len()),
        Err(BlobFailure::Integrity)
    );
    Ok(())
}

// Use a fresh, process-local test identity for the single loopback listener.
// No fixture key, system certificate store or external TLS tool is required.
fn loopback_identity() -> anyhow::Result<(tonic::transport::Identity, tonic::transport::Certificate)>
{
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use ring::{
        rand::SystemRandom,
        signature::{Ed25519KeyPair, KeyPair},
    };
    use tonic::transport::{Certificate, Identity};
    fn der(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut data = vec![tag];
        match content.len() {
            n @ 0..=127 => data.push(n as u8),
            n @ 128..=255 => data.extend([0x81, n as u8]),
            n => {
                data.push(0x82);
                data.extend(u16::try_from(n).unwrap().to_be_bytes());
            }
        }
        data.extend(content);
        data
    }
    fn bits(bytes: &[u8]) -> Vec<u8> {
        der(3, &[&[0u8][..], bytes].concat())
    }
    fn pem(label: &str, bytes: &[u8]) -> String {
        let mut value = format!("-----BEGIN {label}-----\n");
        for line in STANDARD.encode(bytes).as_bytes().chunks(64) {
            value.push_str(std::str::from_utf8(line).unwrap());
            value.push('\n');
        }
        value.push_str(&format!("-----END {label}-----\n"));
        value
    }
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("loopback key generation"))?;
    let signer = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .map_err(|_| anyhow::anyhow!("loopback test identity"))?;
    let algorithm = der(0x30, &[6, 3, 0x2b, 0x65, 0x70]); // Ed25519
    let name = der(
        0x30,
        &der(
            0x31,
            &der(
                0x30,
                &[der(6, &[0x55, 4, 3]), der(12, b"localhost")].concat(),
            ),
        ),
    );
    let validity = der(
        0x30,
        &[der(23, b"200101000000Z"), der(23, b"490101000000Z")].concat(),
    );
    let public = der(
        0x30,
        &[algorithm.clone(), bits(signer.public_key().as_ref())].concat(),
    );
    let ip = der(0x87, &[127, 0, 0, 1]);
    let alt_name = der(
        0x30,
        &[der(6, &[0x55, 0x1d, 17]), der(4, &der(0x30, &ip))].concat(),
    );
    let certificate = der(
        0x30,
        &[
            der(0xa0, &[2, 1, 2]),
            der(2, &[1]),
            algorithm.clone(),
            name.clone(),
            validity,
            name,
            public,
            der(0xa3, &der(0x30, &alt_name)),
        ]
        .concat(),
    );
    let signature = signer.sign(&certificate);
    let signed = der(
        0x30,
        &[certificate, algorithm, bits(signature.as_ref())].concat(),
    );
    let cert = pem("CERTIFICATE", &signed);
    Ok((
        Identity::from_pem(cert.as_bytes(), pem("PRIVATE KEY", key.as_ref())),
        Certificate::from_pem(cert),
    ))
}

#[derive(Clone)]
struct DownloadServer {
    payload: Arc<[u8]>,
    gzip: bool,
    seen: Arc<Mutex<Vec<(Method, String, bool)>>>,
}
impl tonic::codegen::Service<Request<tonic::body::Body>> for DownloadServer {
    type Response = Response<tonic::service::AxumBody>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: Request<tonic::body::Body>) -> Self::Future {
        self.seen.lock().unwrap().push((
            req.method().clone(),
            req.uri().path().to_owned(),
            req.headers().contains_key("accept-encoding"),
        ));
        let mut response = Response::builder().header("content-length", self.payload.len());
        if self.gzip {
            response = response.header("content-encoding", "gzip");
        }
        std::future::ready(Ok(response
            .body(tonic::service::AxumBody::from(self.payload.to_vec()))
            .unwrap()))
    }
}

#[tokio::test]
async fn https_downloads_bound_raw_and_decoded_payloads_on_both_accounts() -> anyhow::Result<()> {
    use durabletask::payload_transport::IdentityHttp2;
    use std::time::Duration;
    use tonic::codegen::http::HeaderValue;
    use tonic::transport::{ClientTlsConfig, Server, ServerTlsConfig, server::TcpIncoming};
    fn compressed(data: &[u8]) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        flate2::read::GzEncoder::new(data, flate2::Compression::fast()).read_to_end(&mut bytes)?;
        Ok(bytes)
    }
    let payload = compressed(b"payload")?;
    let mut oversized = compressed(&[])?.repeat(8);
    assert!(oversized.len() > 128);
    oversized.extend_from_slice(&payload);
    let expanding = compressed(&[b'x'; 65])?;
    assert!(expanding.len() <= 128);
    for (gzip, bytes, failure) in [
        (true, payload, None),
        (false, b"payload".to_vec(), None),
        (true, oversized, Some(128)),
        (true, expanding, Some(64)),
        (true, b"not gzip".to_vec(), Some(0)),
    ] {
        let listener = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
        let origin = format!("https://{}", listener.local_addr()?);
        let primary = format!("{origin}/primary");
        let additional = format!("{origin}/additional");
        let (identity, root) = loopback_identity()?;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let service = DownloadServer {
            payload: bytes.into(),
            gzip,
            seen: Arc::clone(&seen),
        };
        let server = Server::builder()
            .tls_config(ServerTlsConfig::new().identity(identity))?
            .serve_with_incoming(service, listener);
        let run = async {
            let exchange = IdentityHttp2::new(
                &origin,
                ClientTlsConfig::new().ca_certificate(root),
                Duration::from_secs(10),
                |_| Ok(HeaderValue::from_static("Bearer local-test")),
            )?;
            let mut options = BlobOptions::identity(&primary);
            options.container = "mycontainer";
            let others = [additional.as_str()];
            options.additional_accounts = &others;
            options.max_payload_bytes = 64;
            let store = BlobStore::new(
                BlobPolicy::new(options)?,
                BlobClient::new(HttpBlobs::new(exchange), Gzip),
            );
            for path in [
                "/primary/mycontainer/blob",
                "/additional/othercontainer/blob",
            ] {
                let token = format!("blob:v2:{origin}{path}");
                let result = store.download_async(&token, 1024).await;
                match failure {
                    None => assert_eq!(result?, b"payload"),
                    Some(0) => {
                        assert!(matches!(result, Err(PayloadError::Integrity)), "{result:?}")
                    }
                    Some(cap) => assert!(
                        matches!(result,Err(PayloadError::TooLarge{maximum,..}) if maximum==cap),
                        "{result:?}"
                    ),
                }
            }
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            result=server=>anyhow::bail!("loopback listener stopped early: {result:?}"),
            result=run=>result?,
        }
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (Method::GET, "/primary/mycontainer/blob".into(), false),
                (Method::GET, "/additional/othercontainer/blob".into(), false),
            ]
        );
    }
    Ok(())
}
