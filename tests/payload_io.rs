//! Behavioral ports from durabletask-go payload and internal/largepayload,
//! and durabletask-python tests/durabletask/test_large_payload.py.
use durabletask::{
    blob_options::{
        BlobAuth, BlobBackend, BlobFailure, BlobOptions, BlobPolicy, BlobStore, BlobTarget,
    },
    payload::{
        AsyncPayloadStore, MemoryStore, PayloadCodec, PayloadError, PayloadPolicy, PayloadStore,
        StorageFormat,
        io::{PythonBlobStore, parse_python_blob_token, verify_blob_metadata},
    },
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Waker},
};
use tokio::sync::Semaphore;

fn batch(count: usize) -> EntityBatchRequest {
    EntityBatchRequest {
        entity_state: (count > 0).then(|| "state".into()),
        operations: (1..count)
            .map(|i| OperationRequest {
                input: Some(format!("input-{i}")),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

#[derive(Default)]
struct Reads {
    memory: MemoryStore,
    started: AtomicUsize,
    finished: AtomicUsize,
    gate: Option<Semaphore>,
    fail: Option<usize>,
    fail_first: bool,
    cancel: Option<usize>,
    stopped: AtomicBool,
}
impl PayloadPolicy for Reads {}
impl AsyncPayloadStore for Reads {
    async fn upload_async(&self, data: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        self.memory.upload(data, id)
    }
    async fn download_async(&self, key: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        let ordinal = self.started.fetch_add(1, SeqCst);
        if self.cancel == Some(ordinal) {
            self.stopped.store(true, SeqCst);
        }
        if self.fail != Some(ordinal)
            && let Some(gate) = &self.gate
        {
            gate.acquire().await.unwrap().forget();
        }
        self.finished.fetch_add(1, SeqCst);
        if self.fail == Some(ordinal) {
            return Err(PayloadError::Integrity);
        }
        if ordinal == 0 && self.fail_first {
            return Err(PayloadError::InvalidUtf8);
        }
        self.memory.download(key, limit)
    }
}
fn stored(reads: &Reads, n: usize) -> EntityBatchRequest {
    let mut msg = batch(n);
    PayloadCodec::new(Some(&reads.memory), 1, 1024)
        .unwrap()
        .externalize(&mut msg, None)
        .unwrap();
    msg
}

#[tokio::test]
async fn cancellation_only_counts_when_it_prevents_dispatch() {
    for (n, pre, cancel, fail, started) in [
        (0, true, None, None, 0),
        (1, false, None, None, 1),
        (1, true, None, None, 0),
        (4, true, None, None, 0),
        (4, false, None, None, 4),
        (2, false, None, Some(1), 2),
        (2, false, Some(1), None, 2),
        (32, false, Some(7), None, 8),
        (32, false, Some(7), Some(7), 8),
        (32, false, None, None, 32),
    ] {
        let reads = Reads {
            cancel,
            fail,
            stopped: AtomicBool::new(pre),
            ..Default::default()
        };
        let mut msg = stored(&reads, n);
        let codec = PayloadCodec::new(Some(&reads), 1, 1024).unwrap();
        let result = codec.hydrate_bounded(&mut msg, &reads.stopped).await;
        assert_eq!(reads.started.load(SeqCst), started);
        assert_eq!(reads.finished.load(SeqCst), started);
        if fail.is_some() {
            assert!(matches!(result, Err(PayloadError::Integrity)))
        } else if started < n {
            assert!(matches!(result, Err(PayloadError::Cancelled(_))))
        } else {
            result.unwrap();
            assert_eq!(msg, batch(n))
        }
    }
}

#[tokio::test]
async fn concurrent_entity_reads_stop_at_failure_and_drain_in_message_order() {
    for (n, fail, fail_first) in [(4, None, false), (32, Some(7), false), (32, Some(7), true)] {
        let reads = Reads {
            gate: Some(Semaphore::new(0)),
            fail,
            fail_first,
            ..Default::default()
        };
        let codec = PayloadCodec::new(Some(&reads), 1, 1024).unwrap();
        let mut msg = stored(&reads, n);
        let mut expected = msg.clone();
        let plain = batch(n);
        let claimed = n.min(8);
        if !fail_first {
            expected.entity_state = plain.entity_state;
        }
        for i in 1..claimed {
            if Some(i) != fail {
                expected.operations[i - 1] = plain.operations[i - 1].clone();
            }
        }
        let mut pending = Box::pin(codec.hydrate_bounded(&mut msg, &reads.stopped));
        assert!(
            pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(reads.started.load(SeqCst), claimed);
        assert_eq!(reads.finished.load(SeqCst), usize::from(fail.is_some()));
        reads.gate.as_ref().unwrap().add_permits(n);
        let result = pending.await;
        if fail_first {
            assert!(matches!(result, Err(PayloadError::InvalidUtf8)))
        } else if fail.is_some() {
            assert!(matches!(result, Err(PayloadError::Integrity)))
        } else {
            result.unwrap()
        }
        assert_eq!(reads.finished.load(SeqCst), claimed);
        assert_eq!(msg, expected);
    }
}

#[tokio::test]
async fn absent_and_disabled_fields_need_no_dispatch() {
    let stop = AtomicBool::new(true);
    let memory = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&memory), 1, 1024).unwrap();
    codec
        .hydrate_bounded(&mut OrchestrationState::default(), &stop)
        .await
        .unwrap();
    codec
        .hydrate_bounded(&mut EntityBatchRequest::default(), &stop)
        .await
        .unwrap();
    codec
        .externalize_bounded(&mut OrchestratorResponse::default(), None, &stop)
        .await
        .unwrap();
    let mut response = OrchestratorResponse {
        custom_status: Some("ordinary".into()),
        ..Default::default()
    };
    PayloadCodec::disabled()
        .externalize_bounded(&mut response, None, &stop)
        .await
        .unwrap();
    assert_eq!(response.custom_status.as_deref(), Some("ordinary"));
    assert!(matches!(
        codec.externalize_bounded(&mut response, None, &stop).await,
        Err(PayloadError::Cancelled(_))
    ));
}

#[tokio::test]
async fn continue_as_new_preserves_mixed_carryover() {
    let memory = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&memory), 0, 0).unwrap();
    let stop = AtomicBool::new(false);
    let events = [
        (42, "large", "x".repeat(5 * 1024 * 1024)),
        (43, "small", "small".into()),
    ]
    .into_iter()
    .map(|(event_id, name, value)| HistoryEvent {
        event_id,
        event_type: Some(Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: Some(value),
        })),
        ..Default::default()
    })
    .collect::<Vec<_>>();
    let mut response = OrchestratorResponse {
        actions: vec![OrchestratorAction {
            id: 1,
            orchestrator_action_type: Some(Action::CompleteOrchestration(
                CompleteOrchestrationAction {
                    result: Some("next".into()),
                    orchestration_status: OrchestrationStatus::ContinuedAsNew as i32,
                    carryover_events: events.clone(),
                    ..Default::default()
                },
            )),
        }],
        ..Default::default()
    };
    codec
        .externalize_bounded(&mut response, None, &stop)
        .await
        .unwrap();
    assert!(response.encoded_len() < 4096);
    let once = response.clone();
    codec
        .externalize_bounded(&mut response, None, &stop)
        .await
        .unwrap();
    assert_eq!(response, once);
    let Some(Action::CompleteOrchestration(done)) =
        response.actions.pop().unwrap().orchestrator_action_type
    else {
        panic!()
    };
    assert_eq!(
        done.orchestration_status,
        OrchestrationStatus::ContinuedAsNew as i32
    );
    assert_eq!(done.result.as_deref(), Some("next"));
    assert_eq!(done.carryover_events[1], events[1]);
    let mut request = OrchestratorRequest {
        new_events: done.carryover_events,
        ..Default::default()
    };
    codec.hydrate_bounded(&mut request, &stop).await.unwrap();
    assert_eq!(request.new_events, events);
}

#[derive(Default)]
struct EditingStore {
    source: Mutex<OrchestrationState>,
    blobs: Mutex<Vec<Vec<u8>>>,
}
impl PayloadPolicy for EditingStore {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
    fn recognizes(&self, value: &str) -> bool {
        value.starts_with("item:")
    }
    fn validate_token(&self, value: &str) -> Result<(), PayloadError> {
        value
            .strip_prefix("item:")
            .and_then(|s| s.parse::<usize>().ok())
            .map(|_| ())
            .ok_or(PayloadError::InvalidReference)
    }
}
impl PayloadStore for EditingStore {
    fn upload(&self, data: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        self.source.lock().unwrap().output = Some("changed during upload".into());
        let mut blobs = self.blobs.lock().unwrap();
        let key = format!("item:{}", blobs.len());
        blobs.push(data.to_vec());
        Ok(key)
    }
    fn download(&self, key: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
        let i = key.strip_prefix("item:").unwrap().parse::<usize>().unwrap();
        Ok(self.blobs.lock().unwrap()[i].clone())
    }
}
impl AsyncPayloadStore for EditingStore {
    async fn upload_async(&self, data: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        self.upload(data, id)
    }
    async fn download_async(&self, key: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.download(key, limit)
    }
}
#[tokio::test]
async fn planned_uploads_own_the_original_field_values() {
    for asynchronous in [false, true] {
        let store = EditingStore::default();
        let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
        let original = OrchestrationState {
            input: Some("a".repeat(20)),
            output: Some("b".repeat(20)),
            ..Default::default()
        };
        let plan = {
            let mut source = store.source.lock().unwrap();
            *source = original.clone();
            source.output = Some("b".repeat(33));
            assert!(matches!(
                codec.plan_snapshot(&*source),
                Err(PayloadError::TooLarge { .. })
            ));
            assert!(store.blobs.lock().unwrap().is_empty());
            *source = original.clone();
            let plan = codec.plan_snapshot(&*source).unwrap();
            source.input = Some("changed after planning".into());
            plan
        };
        let mut saved = if asynchronous {
            plan.upload_async(None).await.unwrap()
        } else {
            plan.upload(None).unwrap()
        };
        assert_eq!(
            *store.blobs.lock().unwrap(),
            vec![vec![b'a'; 20], vec![b'b'; 20]]
        );
        assert_eq!(
            store.source.lock().unwrap().output.as_deref(),
            Some("changed during upload")
        );
        codec.hydrate(&mut saved).unwrap();
        assert_eq!(saved, original);
    }
}

#[test]
fn blob_metadata_requires_both_size_and_digest_or_neither() {
    let hash = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5";
    let size = ("Durabletask_Size", "7");
    let digest = ("DURABLETASK_SHA256", hash);
    verify_blob_metadata(b"payload", []).unwrap();
    verify_blob_metadata(b"payload", [size, digest]).unwrap();
    verify_blob_metadata(b"payload", [size, (digest.0, hash.to_uppercase().as_str())]).unwrap();
    for fields in [
        vec![size],
        vec![digest],
        vec![size, (digest.0, "not-a-hash")],
        vec![(size.0, "8"), digest],
        vec![size, digest, size],
    ] {
        assert!(matches!(
            verify_blob_metadata(b"payload", fields),
            Err(BlobFailure::Integrity)
        ));
    }
    assert!(matches!(
        verify_blob_metadata(b"PAYLOAD", [size, digest]),
        Err(BlobFailure::Integrity)
    ));
}

#[test]
fn python_token_syntax_preserves_nested_names() {
    assert_eq!(
        parse_python_blob_token("blob:v1:my-container:some/blob/name").unwrap(),
        ("my-container", "some/blob/name")
    );
    assert_eq!(parse_python_blob_token("blob:v1:c:b").unwrap(), ("c", "b"));
    assert_eq!(
        parse_python_blob_token("blob:v1:c:b:more").unwrap(),
        ("c", "b:more")
    );
    for token in [
        "not-a-token",
        "",
        "blob:v1:",
        "blob:v1:container:",
        "blob:v1::x",
        "blob:v2:c:b",
    ] {
        assert!(matches!(
            parse_python_blob_token(token),
            Err(PayloadError::InvalidReference)
        ));
    }
}

const PRIMARY: &str = "https://account.blob.core.windows.net";
const OTHER: &str = "https://other.blob.core.windows.net";
#[derive(Default)]
struct Calls {
    creates: Vec<(String, String, BlobAuth)>,
    puts: Vec<(String, BlobAuth, bool, Vec<u8>)>,
    gets: Vec<(String, BlobAuth)>,
}
#[derive(Clone, Default)]
struct Backend(Arc<Mutex<Calls>>);
impl BlobBackend for Backend {
    async fn create(
        &self,
        account: &str,
        container: &str,
        auth: BlobAuth,
    ) -> Result<(), BlobFailure> {
        self.0
            .lock()
            .unwrap()
            .creates
            .push((account.into(), container.into(), auth));
        Ok(())
    }
    async fn put(
        &self,
        target: &BlobTarget,
        data: &[u8],
        compress: bool,
    ) -> Result<(), BlobFailure> {
        self.0
            .lock()
            .unwrap()
            .puts
            .push((target.url(), target.auth(), compress, data.to_vec()));
        Ok(())
    }
    async fn get(&self, target: &BlobTarget, _: usize) -> Result<Vec<u8>, BlobFailure> {
        let mut calls = self.0.lock().unwrap();
        calls.gets.push((target.url(), target.auth()));
        Ok(calls
            .puts
            .iter()
            .find(|p| p.0 == target.url())
            .map_or_else(|| b"payload".to_vec(), |p| p.3.clone()))
    }
}
fn options<'a>(root: &'a str, auth: BlobAuth, connection: &'a str) -> BlobOptions<'a> {
    let mut opts = if auth == BlobAuth::Identity {
        BlobOptions::identity(root)
    } else {
        BlobOptions::connection_string(connection)
    };
    opts.container = "mycontainer";
    opts
}
fn credentials(root: &str) -> [(BlobAuth, String); 3] {
    [
        (BlobAuth::Identity, String::new()),
        (
            BlobAuth::SharedKey,
            format!("BlobEndpoint={root};AccountName=account;AccountKey=dGVzdA=="),
        ),
        (
            BlobAuth::Sas,
            format!("BlobEndpoint={root};SharedAccessSignature=sv=2024-01-01&sig=configured"),
        ),
    ]
}
async fn check_read(
    store: &BlobStore<Backend>,
    backend: &Backend,
    token: &str,
    expected: Option<(&str, BlobAuth)>,
) {
    let before = backend.0.lock().unwrap().gets.len();
    assert_eq!(store.validate_token(token).is_ok(), expected.is_some());
    assert_eq!(backend.0.lock().unwrap().gets.len(), before);
    let mut results = vec![store.download_async(token, 100).await];
    if let Some(url) = token.strip_prefix("blob:v2:") {
        results.push(store.resolve_location(url, 100).await);
    }
    let calls = backend.0.lock().unwrap();
    if let Some((url, auth)) = expected {
        assert_eq!(calls.gets.len(), before + results.len());
        for (read, result) in calls.gets[before..].iter().zip(results) {
            assert_eq!(result.unwrap(), b"payload");
            assert_eq!(read, &(url.into(), auth));
        }
    } else {
        assert_eq!(calls.gets.len(), before);
        for result in results {
            assert!(matches!(result, Err(PayloadError::InvalidReference)))
        }
    }
}

#[tokio::test]
async fn read_scope_is_independent_of_primary_container_and_auth() {
    for root in [PRIMARY, "https://127.0.0.1:10000/account1"] {
        for (auth, connection) in credentials(root) {
            for all in [false, true] {
                let extra = auth == BlobAuth::Identity;
                if !extra && !all {
                    continue;
                }
                let mut opts = options(root, auth, &connection);
                opts.allow_all_containers = all;
                if extra {
                    opts.additional_accounts = &[OTHER]
                }
                let backend = Backend::default();
                let store = BlobStore::new(BlobPolicy::new(opts).unwrap(), backend.clone());
                for container in ["mycontainer", "othercontainer"] {
                    for (account, allowed) in [
                        (root, all || container == "mycontainer"),
                        (OTHER, extra),
                        ("https://unlisted.blob.core.windows.net", false),
                    ] {
                        let url = format!("{account}/{container}/blob");
                        let expected = allowed.then_some((url.as_str(), auth));
                        check_read(&store, &backend, &format!("blob:v2:{url}"), expected).await;
                        if account == root {
                            check_read(
                                &store,
                                &backend,
                                &format!("blob:v1:{container}:blob"),
                                expected,
                            )
                            .await
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn signed_token_queries_are_discarded_and_uploads_stay_primary() {
    for (auth, connection) in credentials(PRIMARY) {
        let mut opts = options(PRIMARY, auth, &connection);
        opts.allow_all_containers = true;
        if auth == BlobAuth::Identity {
            opts.additional_accounts = &[OTHER];
        }
        let backend = Backend::default();
        let store = BlobStore::new(BlobPolicy::new(opts).unwrap(), backend.clone());
        for (literal, path) in [
            ("nested/a b%?#", "nested/a%20b%25%3F%23"),
            ("nested/%2e%2e/literal", "nested/%252e%252e/literal"),
            ("nested/日本語", "nested/%E6%97%A5%E6%9C%AC%E8%AA%9E"),
            ("nested//blob", "nested//blob"),
        ] {
            let url = format!("{PRIMARY}/mycontainer/{}", path.replace('/', "%2F"));
            let v2 = format!(
                "blob:v2:{PRIMARY}/mycontainer/{path}?sig=untrusted&snapshot=old&versionid=old#ignored"
            );
            for token in [v2, format!("blob:v1:mycontainer:{literal}")] {
                check_read(&store, &backend, &token, Some((&url, auth))).await;
            }
        }
        let token = store.upload_async(b"payload", None).await.unwrap();
        let name = token
            .strip_prefix(&format!("blob:v2:{PRIMARY}/mycontainer/"))
            .unwrap();
        assert_eq!(name.len(), 32);
        assert!(
            name.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        let calls = backend.0.lock().unwrap();
        assert_eq!(
            calls.creates,
            [(PRIMARY.into(), "mycontainer".into(), auth)]
        );
        assert_eq!(
            calls.puts,
            [(
                format!("{PRIMARY}/mycontainer/{name}"),
                auth,
                true,
                b"payload".to_vec()
            )]
        );
    }
}

#[tokio::test]
async fn python_blob_defaults_and_custom_limits_control_transfers() {
    for missing in [
        BlobOptions::identity(""),
        BlobOptions::connection_string(""),
    ] {
        assert!(PythonBlobStore::new(missing, 0, Backend::default()).is_err());
    }
    for (threshold, container, compression) in [
        (0, "durabletask-payloads", true),
        (500_000, "my-container", false),
    ] {
        let mut opts = BlobOptions::connection_string("AccountName=account;AccountKey=dGVzdA==");
        if threshold != 0 {
            opts.container = container;
            opts.compression_enabled = compression;
        }
        let backend = Backend::default();
        let store = PythonBlobStore::new(opts, threshold, backend.clone()).unwrap();
        let codec = PayloadCodec::new(Some(&store), 0, 0).unwrap();
        let size = if threshold == 0 { 262_144 } else { threshold };
        assert_eq!(codec.limits(), (size, 10 * 1024 * 1024));
        let mut field = Some("z".repeat(size));
        codec.externalize_async(&mut field, None).await.unwrap();
        assert!(backend.0.lock().unwrap().puts.is_empty());
        field.as_mut().unwrap().push('a');
        let original = field.clone();
        assert!(
            codec
                .externalize_async(&mut field, Some("../bad"))
                .await
                .is_err()
        );
        assert!(backend.0.lock().unwrap().puts.is_empty());
        let instance = (threshold != 0).then_some("workflow-17");
        codec.externalize_async(&mut field, instance).await.unwrap();
        let (owner, name) = parse_python_blob_token(field.as_deref().unwrap()).unwrap();
        assert_eq!(owner, container);
        let leaf = match instance {
            Some(_) => name.strip_prefix("workflow-17/").unwrap(),
            None => name,
        };
        assert_eq!(leaf.len(), 32);
        assert!(leaf.bytes().all(|b| b.is_ascii_hexdigit()));
        let url = format!("{PRIMARY}/{container}/{}", name.replace('/', "%2F"));
        assert_eq!(
            backend.0.lock().unwrap().puts,
            [(
                url.clone(),
                BlobAuth::SharedKey,
                compression,
                original.as_deref().unwrap().as_bytes().to_vec()
            )]
        );
        codec.hydrate_async(&mut field).await.unwrap();
        assert_eq!(field, original);
        assert_eq!(backend.0.lock().unwrap().gets, [(url, BlobAuth::SharedKey)]);
    }
}

#[test]
fn compact_public_bytes_drop_invalid_utf8_and_hide_cancelled_causes() {
    let mut message = "wrapped: ".repeat(31).into_bytes();
    message.extend("é".repeat(4096).as_bytes());
    let detail = PayloadError::InvalidReference
        .failure_details_bytes(&message)
        .unwrap();
    assert!(detail.is_non_retriable);
    assert_eq!(detail.error_type, "LargePayloadPermanentFailure");
    assert_eq!(detail.error_message.len(), 1023);
    assert!(detail.inner_failure.is_none());
    assert_eq!(
        PayloadError::InvalidReference
            .failure_details_bytes(b"bad \xff name")
            .unwrap()
            .error_message,
        "bad  name"
    );
    assert!(
        PayloadError::Cancelled(Arc::new(PayloadError::InvalidReference))
            .failure_details_bytes(&message)
            .is_none()
    );
}

#[test]
fn plain_body_discards_partial_data_on_cancel_reset_or_overrun() {
    use durabletask::payload::io::read_plain_blob;
    use std::io::{self, Read};
    struct Partial<'a> {
        stop: &'a AtomicBool,
        cancel: bool,
        started: bool,
    }
    impl Read for Partial<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.started {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "private transport details",
                ));
            }
            self.started = true;
            self.stop.store(self.cancel, SeqCst);
            b"pay".as_slice().read(buf)
        }
    }
    let stop = AtomicBool::new(false);
    assert!(read_plain_blob(&b""[..], 0, &stop).unwrap().is_empty());
    assert_eq!(read_plain_blob(&b"data"[..], 4, &stop).unwrap(), b"data");
    let mut source = &b"payload"[..];
    assert_eq!(
        read_plain_blob(&mut source, 3, &stop),
        Err(BlobFailure::TooLarge {
            size: 4,
            maximum: 3
        })
    );
    assert_eq!(source, b"oad");
    for (cancel, failure) in [
        (false, BlobFailure::Transport),
        (true, BlobFailure::Cancelled),
    ] {
        let result = read_plain_blob(
            Partial {
                stop: &stop,
                cancel,
                started: false,
            },
            1024,
            &stop,
        );
        assert_eq!(result, Err(failure));
        assert!(!PayloadError::from(failure).is_permanent());
    }
}
