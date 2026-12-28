//! Behavioral ports from durabletask-go/payload/azure_blob{,_access,_container}_test.go.
use durabletask::{
    blob_options::{
        BlobAuth, BlobBackend, BlobFailure as Fault, BlobOptions, BlobPolicy, BlobStore, BlobTarget,
    },
    payload::{AsyncPayloadStore, PayloadCodec, PayloadError, PayloadPolicy, StorageFormat},
};
use std::{
    collections::VecDeque,
    error::Error,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Waker},
    time::Duration,
};
use tokio::sync::Notify;

const PRIMARY: &str = "https://account.blob.core.windows.net";
const OTHER: &str = "https://other.blob.core.windows.net";
const IP: &str = "https://127.0.0.1:10000/account1";
const SAS: &str = "BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature=sv=2024-01-01&sig=example";
const KEY: &str =
    "BlobEndpoint=https://account.blob.core.windows.net;AccountName=account;AccountKey=dGVzdA==";

fn identity(account: &str) -> BlobOptions<'_> {
    let mut opts = BlobOptions::identity(account);
    opts.container = "mycontainer";
    opts
}

#[test]
fn additional_accounts_reject_invalid_roots_before_a_backend_exists() {
    for root in [
        "",
        "other.blob.core.windows.net",
        "//other.blob.core.windows.net",
        "http://other.blob.core.windows.net",
        "https://*.blob.core.windows.net",
        "https://user@other.blob.core.windows.net",
        "https://other.blob.core.windows.net?sig=x",
        "https://other.blob.core.windows.net?",
        "https://other.blob.core.windows.net#fragment",
        "https://other.blob.core.windows.net#",
        "https://.blob.core.windows.net",
        "https://other..blob.core.windows.net",
        "https://other.blob.core.windows.net/mycontainer",
        "https://other.blob.core.windows.net/mycontainer/blob",
        "https://other.blob.core.windows.net:0",
        "https://other.blob.core.windows.net:65536",
        "https://localhost/account1",
        "https://127.0.0.1:10000",
        "https://127.0.0.1:10000/account/container",
        "https://127.0.0.1:10000/account%2Fcontainer",
        "https://127.0.0.1:10000/../",
        "https://ACCOUNT.blob.core.windows.net:443/",
        "https://127.0.0.1:10000/account%5Ccontainer",
        "https://bad-.example",
    ] {
        let accounts = [root];
        let mut opts = identity(PRIMARY);
        opts.allow_insecure_http = true;
        opts.additional_accounts = &accounts;
        assert!(
            matches!(BlobPolicy::new(opts), Err(PayloadError::InvalidReference)),
            "{root}"
        );
    }
    for connection in [SAS, KEY] {
        let mut opts = BlobOptions::connection_string(connection);
        opts.additional_accounts = &[OTHER];
        assert!(matches!(
            BlobPolicy::new(opts),
            Err(PayloadError::InvalidOptions)
        ));
    }
}

#[test]
fn policy_owns_canonical_roots_and_additional_accounts_do_not_expand_primary_access() {
    let policy = {
        let mut roots = ["HTTPS://OTHER.blob.core.windows.net:443/", OTHER];
        let mut opts = identity(PRIMARY);
        opts.additional_accounts = &roots;
        let policy = BlobPolicy::new(opts).unwrap();
        roots[0] = "https://new.blob.core.windows.net";
        assert_eq!(policy.additional_accounts().count(), 1);
        assert!(!policy.additional_accounts().any(|u| u == roots[0]));
        policy
    };
    for token in [
        "blob:v2:https://OTHER.blob.core.windows.net:443/othercontainer/blob",
        "blob:v2:https://other.blob.core.windows.net/othercontainer/0f8fad5bd9cb469fa16570867728950e",
    ] {
        let target = policy.authorize(token).unwrap();
        assert_eq!(target.account(), OTHER);
        assert_eq!(target.container(), "othercontainer");
        assert_eq!(target.auth(), BlobAuth::Identity);
    }
    for token in [
        "blob:v2:https://new.blob.core.windows.net/mycontainer/blob",
        "blob:v2:https://another.blob.core.windows.net/mycontainer/blob",
        "blob:v2:https://untrusted.blob.core.windows.net/othercontainer/0f8fad5bd9cb469fa16570867728950e",
        "blob:v1:othercontainer:blob",
    ] {
        assert!(matches!(
            policy.authorize(token),
            Err(PayloadError::InvalidReference)
        ));
    }
}

#[test]
fn connection_endpoints_keep_secrets_out_of_token_destinations_and_errors() {
    for (options, auth) in [
        (identity(PRIMARY), BlobAuth::Identity),
        (BlobOptions::connection_string(SAS), BlobAuth::Sas),
        (BlobOptions::connection_string(KEY), BlobAuth::SharedKey),
        (
            BlobOptions::connection_string(
                "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=dGVzdA==;EndpointSuffix=core.windows.net",
            ),
            BlobAuth::SharedKey,
        ),
    ] {
        let mut opts = options;
        opts.container = "mycontainer";
        let policy = BlobPolicy::new(opts).unwrap();
        for host in [
            "account.blob.core.windows.net",
            "account.blob.core.windows.net:443",
        ] {
            let target=policy.authorize(&format!("blob:v2:https://{host}/mycontainer/0f8fad5bd9cb469fa16570867728950e?sig=ignored#old")).unwrap();
            assert_eq!(
                target.url(),
                format!("{PRIMARY}/mycontainer/0f8fad5bd9cb469fa16570867728950e")
            );
            assert_eq!(target.auth(), auth);
        }
    }
    for raw in [
        "BlobEndpoint=https://example.org;SharedAccessSignature=sv=1&sig=marker;AccountKey=invalid;AccountName=test",
        "BlobEndpoint=https://example.org;BlobEndpoint=https://other.example;SharedAccessSignature=sig=marker",
        "BlobEndpoint=https://user@example.org;SharedAccessSignature=sig=marker",
        "BlobEndpoint=https://example.org?sig=marker;AccountName=test;AccountKey=invalid",
        "BlobEndpoint=https://example.org",
        "AccountName=bad/name;AccountKey=dGVzdA==",
    ] {
        let Err(err) = BlobPolicy::new(BlobOptions::connection_string(raw)) else {
            panic!("invalid connection accepted")
        };
        assert!(!format!("{err:?} {err}").contains("marker"));
    }
    for container in [
        "ab",
        "Aaa",
        "-abc",
        "abc-",
        "abc--de",
        "abc/def",
        &"a".repeat(64),
    ] {
        let mut opts = identity(PRIMARY);
        opts.container = container;
        assert!(BlobPolicy::new(opts).is_err());
    }
    assert!(BlobPolicy::new(identity("http://account.blob.core.windows.net")).is_err());
}

#[test]
fn golden_locations_preserve_names_and_reject_untrusted_owners() {
    let mut opts = identity("http://127.0.0.1:10000/devstoreaccount1");
    opts.allow_insecure_http = true;
    opts.additional_accounts = &["https://myaccount.blob.core.windows.net"];
    let policy = BlobPolicy::new(opts).unwrap();
    for (token, name) in [
        (
            "blob:v2:https://myaccount.blob.core.windows.net/mycontainer/abc123def456",
            "abc123def456",
        ),
        (
            "blob:v2:http://127.0.0.1:10000/devstoreaccount1/mycontainer/abc123def456",
            "abc123def456",
        ),
        ("blob:v1:mycontainer:abc123def456", "abc123def456"),
        (
            "blob:v2:https://myaccount.blob.core.windows.net/mycontainer/nested/abc123def456",
            "nested/abc123def456",
        ),
    ] {
        let t = policy.authorize(token).unwrap();
        assert_eq!(t.container(), "mycontainer");
        assert_eq!(t.name(), name);
    }
    for token in [
        "blob:v1:othercontainer:0f8fad5bd9cb469fa16570867728950e",
        "blob:v2:https://user@myaccount.blob.core.windows.net/mycontainer/0f8fad5bd9cb469fa16570867728950e",
        "blob:v2:https://untrusted.blob.core.windows.net/mycontainer/0f8fad5bd9cb469fa16570867728950e",
    ] {
        assert!(matches!(
            policy.validate_token(token),
            Err(PayloadError::InvalidReference)
        ));
    }
}

type Reply = Result<(), Fault>;

#[derive(Default)]
struct Calls {
    creates: Vec<(String, String, BlobAuth)>,
    puts: Vec<(String, Vec<u8>, bool)>,
    reads: Vec<(String, BlobAuth, usize)>,
    delays: Vec<u128>,
    create: VecDeque<Reply>,
    upload: VecDeque<Reply>,
    wait: VecDeque<Reply>,
    read_error: Option<Fault>,
    pause_create: bool,
    pause_put: bool,
}

#[derive(Clone, Default)]
struct Recorder {
    calls: Arc<Mutex<Calls>>,
    release: Arc<Notify>,
}

impl Recorder {
    fn log(&self) -> std::sync::MutexGuard<'_, Calls> {
        self.calls.lock().unwrap()
    }
    fn store(&self, opts: BlobOptions<'_>) -> BlobStore<Self> {
        BlobStore::new(BlobPolicy::new(opts).unwrap(), self.clone())
    }
}

impl BlobBackend for Recorder {
    async fn create(&self, account: &str, container: &str, auth: BlobAuth) -> Reply {
        let (pause, outcome) = {
            let mut log = self.log();
            log.creates.push((account.into(), container.into(), auth));
            (
                std::mem::take(&mut log.pause_create),
                log.create.pop_front().unwrap_or(Ok(())),
            )
        };
        if pause {
            self.release.notified().await;
        }
        outcome
    }

    async fn put(&self, target: &BlobTarget, data: &[u8], compress: bool) -> Reply {
        let (pause, outcome) = {
            let mut log = self.log();
            log.puts.push((target.url(), data.to_vec(), compress));
            (
                std::mem::take(&mut log.pause_put),
                log.upload.pop_front().unwrap_or(Ok(())),
            )
        };
        if pause {
            self.release.notified().await;
        }
        outcome
    }

    async fn get(&self, target: &BlobTarget, limit: usize) -> Result<Vec<u8>, Fault> {
        let mut log = self.log();
        log.reads.push((target.url(), target.auth(), limit));
        if let Some(err) = log.read_error {
            return Err(err);
        }
        Ok(b"payload".to_vec())
    }

    async fn wait(&self, delay: Duration) -> Reply {
        let mut log = self.log();
        log.delays.push(delay.as_millis());
        log.wait.pop_front().unwrap_or(Ok(()))
    }
}

async fn access(store: &BlobStore<Recorder>, r: &Recorder, token: &str, allowed: bool) {
    let before = r.log().reads.len();
    assert_eq!(store.validate_token(token).is_ok(), allowed);
    assert_eq!(r.log().reads.len(), before);
    let check = |v: Result<Vec<u8>, PayloadError>| {
        if allowed {
            assert_eq!(v.unwrap(), b"payload");
        } else {
            assert!(matches!(v, Err(PayloadError::InvalidReference)));
        }
    };
    check(store.download_async(token, 32).await);
    let mut expected = before + usize::from(allowed);
    if let Some(url) = token.strip_prefix("blob:v2:") {
        check(store.resolve_location(url, 32).await);
        expected += usize::from(allowed);
    }
    assert_eq!(r.log().reads.len(), expected);
}

#[tokio::test]
async fn exact_account_policy_precedes_every_read_and_denials_never_fall_back() {
    for listed in [false, true] {
        let r = Recorder::default();
        let mut opts = identity(IP);
        opts.allow_all_containers = true;
        opts.allow_insecure_http = true;
        if listed {
            opts.additional_accounts = &[
                "https://127.0.0.1:10001/account1",
                "https://127.0.0.1:10000/account2",
            ];
        }
        let store = r.store(opts);
        access(
            &store,
            &r,
            "blob:v2:https://127.0.0.1:10001/account1/othercontainer/blob",
            listed,
        )
        .await;
        access(
            &store,
            &r,
            "blob:v2:https://127.0.0.1:10000/account2/othercontainer/blob",
            listed,
        )
        .await;
        access(
            &store,
            &r,
            "blob:v2:https://127.0.0.1:10000/Account1/mycontainer/blob",
            false,
        )
        .await;
        access(
            &store,
            &r,
            "blob:v2:http://127.0.0.1:10000/account1/mycontainer/blob",
            false,
        )
        .await;
    }
    for explicit in [false, true] {
        let mut opts = identity(PRIMARY);
        if explicit {
            opts.additional_accounts = &[];
        }
        let r = Recorder::default();
        let store = r.store(opts);
        access(
            &store,
            &r,
            "blob:v2:https://account.blob.core.windows.net/othercontainer/blob",
            false,
        )
        .await;
        access(
            &store,
            &r,
            "blob:v2:https://other.blob.core.windows.net/mycontainer/blob",
            false,
        )
        .await;
    }
    let r = Recorder::default();
    let mut opts = identity(PRIMARY);
    opts.additional_accounts = &[OTHER];
    let store = r.store(opts);
    r.log().read_error = Some(Fault::Status(403));
    let token = "blob:v2:https://other.blob.core.windows.net/othercontainer/blob";
    let err = store.download_async(token, 32).await.unwrap_err();
    assert_eq!(cause(&err), Fault::Status(403));
    assert_eq!(
        r.log().reads,
        [(
            format!("{OTHER}/othercontainer/blob"),
            BlobAuth::Identity,
            32
        )]
    );
}

#[tokio::test]
async fn no_token_can_cross_account_or_container_boundaries_during_hydration() {
    let r = Recorder::default();
    let mut opts = identity(PRIMARY);
    opts.additional_accounts = &[OTHER];
    let store = r.store(opts);
    let codec = PayloadCodec::new(Some(&store), 0, 0).unwrap();
    for token in [
        "blob:v2:https://account.blob.core.windows.net.evil.example/mycontainer/blob",
        "blob:v2:https://other.blob.core.windows.net.evil.example/mycontainer/blob",
        "blob:v2:https://user@account.blob.core.windows.net/mycontainer/blob",
        "blob:v2:https://account.blob.core.windows.net/mycontainer/../othercontainer/blob",
        "blob:v2:https://account.blob.core.windows.net/mycontainer/%2e%2e%2fothercontainer/blob",
        "blob:v2:https://account.blob.core.windows.net/mycontainer%2fblob/name",
        "blob:v2:https://account.blob.core.windows.net/mycontainer/nested%5cblob/../../othercontainer/blob",
        "blob:v2:https://account.blob.core.windows.net/mycontainer%5cothercontainer/blob",
        "blob:v2:https://127.0.0.1:10000/account1%5caccount2/mycontainer/blob",
        "blob:v1:mycontainer:../othercontainer/blob",
        "blob:v1:mycontainer:..",
        "blob:v2:https://account.blob.core.windows.net/mycontainer/%zz",
        "blob:v2:https://account.blob.core.windows.net/mycontainer/%00",
    ] {
        access(&store, &r, token, false).await;
        let mut field = Some(token.to_owned());
        assert!(matches!(
            codec.hydrate_async(&mut field).await,
            Err(PayloadError::InvalidReference)
        ));
        assert_eq!(field.as_deref(), Some(token));
    }
    assert!(r.log().reads.is_empty());
}

#[tokio::test]
async fn authorized_names_are_escaped_once_as_one_blob_path_segment() {
    for account in [PRIMARY, IP] {
        let key = format!("BlobEndpoint={account};AccountName=account;AccountKey=dGVzdA==");
        let sas = format!("BlobEndpoint={account};SharedAccessSignature=sig=example");
        for (mut opts, auth) in [
            (identity(account), BlobAuth::Identity),
            (BlobOptions::connection_string(&key), BlobAuth::SharedKey),
            (BlobOptions::connection_string(&sas), BlobAuth::Sas),
        ] {
            opts.container = "mycontainer";
            opts.allow_all_containers = true;
            if auth == BlobAuth::Identity {
                opts.additional_accounts = &[OTHER];
            }
            let r = Recorder::default();
            let store = r.store(opts);
            for (root, container) in [
                (account, "mycontainer"),
                (account, "othercontainer"),
                (OTHER, "mycontainer"),
            ] {
                if root == OTHER && auth != BlobAuth::Identity {
                    continue;
                }
                for (name, encoded) in [
                    (r"nested\blob", "nested%5Cblob"),
                    (r"..\othercontainer/blob", "..%5Cothercontainer%2Fblob"),
                    (r"nested/\blob", "nested%2F%5Cblob"),
                    (r"nested\..\blob", "nested%5C..%5Cblob"),
                    ("literal%5Cblob", "literal%255Cblob"),
                    ("nested/a b%?#", "nested%2Fa%20b%25%3F%23"),
                    ("nested/%2e%2e/literal", "nested%2F%252e%252e%2Fliteral"),
                    ("nested//blob", "nested%2F%2Fblob"),
                    ("nested/日本語", "nested%2F%E6%97%A5%E6%9C%AC%E8%AA%9E"),
                ] {
                    let url = format!("{root}/{container}/{encoded}");
                    let first = r.log().reads.len();
                    access(
                        &store,
                        &r,
                        &format!("blob:v2:{url}?sig=untrusted&snapshot=old&versionid=old#ignored"),
                        true,
                    )
                    .await;
                    if root == account {
                        access(&store, &r, &format!("blob:v1:{container}:{name}"), true).await;
                    }
                    let log = r.log();
                    for (destination, mode, _) in &log.reads[first..] {
                        assert_eq!(destination, &url);
                        assert_eq!(*mode, auth);
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn codec_uses_inclusive_limits_and_always_writes_to_the_primary() {
    let r = Recorder::default();
    let store = r.store(BlobOptions::identity(PRIMARY));
    assert_eq!(store.defaults(), (256 * 1024, 10 * 1024 * 1024));
    assert_eq!(store.format(), StorageFormat::InclusiveNative);
    assert!(PayloadCodec::new(Some(&store), 1024 * 1024, 0).is_ok());
    assert!(PayloadCodec::new(Some(&store), 1024 * 1024 + 1, 0).is_err());
    let codec = PayloadCodec::new(Some(&store), 7, 0).unwrap();
    let mut field = Some("payload".to_owned());
    codec.externalize_async(&mut field, None).await.unwrap();
    let token = field.as_deref().unwrap();
    assert!(token.starts_with(&format!("blob:v2:{PRIMARY}/durabletask-payloads/")));
    assert!(r.log().puts[0].2);
    codec.hydrate_async(&mut field).await.unwrap();
    assert_eq!(field.as_deref(), Some("payload"));
    let mut opts = identity(PRIMARY);
    opts.compression_enabled = false;
    opts.max_payload_bytes = 7;
    opts.allow_all_containers = true;
    opts.additional_accounts = &[OTHER];
    let store = r.store(opts);
    assert!(PayloadCodec::new(Some(&store), 7, 8).is_err());
    assert!(matches!(
        store.upload_async(b"overflow", None).await,
        Err(PayloadError::TooLarge { .. })
    ));
    assert_eq!(r.log().creates.len(), 1);
    let token = store.upload_async(b"payload", None).await.unwrap();
    assert!(token.starts_with(&format!("blob:v2:{PRIMARY}/mycontainer/")));
    assert!(!r.log().puts[1].2);
    assert!(matches!(
        store.download_async(&token, 6).await,
        Err(PayloadError::TooLarge { maximum: 6, .. })
    ));
    assert_eq!(r.log().reads.last().unwrap().2, 6);
}

fn cause(err: &PayloadError) -> Fault {
    *err.source().unwrap().downcast_ref::<Fault>().unwrap()
}

fn valid_token(token: &str) {
    let name = token
        .strip_prefix("blob:v2:https://account.blob.core.windows.net/mycontainer/")
        .unwrap();
    assert_eq!(name.len(), 32);
    assert!(
        name.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
}

#[tokio::test]
async fn container_initialization_and_upload_recovery_are_bounded() {
    use Fault::{
        ContainerAlreadyExists as Exists, ContainerBeingDeleted as Deleting,
        ContainerNotFound as Missing, Status, Transport,
    };
    struct Case {
        creates: Vec<Reply>,
        puts: Vec<Reply>,
        results: Vec<Reply>,
        counts: (usize, usize),
        delays: Vec<u128>,
    }
    for c in [
        Case {
            creates: vec![],
            puts: vec![],
            results: vec![Ok(()); 3],
            counts: (1, 3),
            delays: vec![],
        },
        Case {
            creates: vec![Err(Transport)],
            puts: vec![],
            results: vec![Err(Transport), Ok(())],
            counts: (2, 1),
            delays: vec![],
        },
        Case {
            creates: vec![Err(Exists)],
            puts: vec![],
            results: vec![Ok(()); 2],
            counts: (1, 2),
            delays: vec![],
        },
        Case {
            creates: vec![],
            puts: vec![Err(Missing)],
            results: vec![Ok(())],
            counts: (2, 2),
            delays: vec![],
        },
        Case {
            creates: vec![],
            puts: vec![Err(Missing); 2],
            results: vec![Err(Missing)],
            counts: (2, 2),
            delays: vec![],
        },
        Case {
            creates: vec![],
            puts: vec![Err(Status(500))],
            results: vec![Err(Status(500)), Ok(())],
            counts: (1, 2),
            delays: vec![],
        },
        Case {
            creates: vec![Err(Deleting); 3],
            puts: vec![],
            results: vec![Ok(()); 2],
            counts: (4, 2),
            delays: vec![250, 500, 1000],
        },
        Case {
            creates: vec![Err(Deleting); 9],
            puts: vec![],
            results: vec![Err(Deleting)],
            counts: (9, 0),
            delays: vec![250, 500, 1000, 2000, 4000, 8000, 8000, 8000],
        },
        Case {
            creates: vec![Err(Deleting), Err(Exists)],
            puts: vec![],
            results: vec![Ok(())],
            counts: (2, 1),
            delays: vec![250],
        },
    ] {
        let r = Recorder::default();
        let store = r.store(identity(PRIMARY));
        r.log().create = c.creates.into();
        r.log().upload = c.puts.into();
        for expected in c.results {
            let result = store.upload_async(b"payload", None).await;
            match expected {
                Ok(()) => valid_token(&result.unwrap()),
                Err(err) => assert_eq!(cause(&result.unwrap_err()), err),
            }
        }
        let log = r.log();
        assert_eq!((log.creates.len(), log.puts.len()), c.counts);
        assert_eq!(log.delays, c.delays);
        if c.counts == (2, 2) {
            assert_eq!(log.puts[0], log.puts[1]);
        }
    }
}

#[tokio::test]
async fn classification_and_cancellation_survive_the_create_and_upload_boundaries() {
    for (fault, permanent) in [
        (Fault::Status(400), true),
        (Fault::Status(403), true),
        (Fault::Status(408), false),
        (Fault::Status(409), false),
        (Fault::Status(429), false),
        (Fault::Status(500), false),
        (Fault::Transport, false),
    ] {
        for create in [true, false] {
            let r = Recorder::default();
            let store = r.store(identity(PRIMARY));
            if create {
                r.log().create.push_back(Err(fault));
            } else {
                r.log().upload.push_back(Err(fault));
            }
            let err = store.upload_async(b"payload", None).await.unwrap_err();
            assert_eq!(cause(&err), fault);
            assert_eq!(err.is_permanent(), permanent);
        }
    }
    let r = Recorder::default();
    r.log().create.push_back(Err(Fault::ContainerBeingDeleted));
    r.log().wait.push_back(Err(Fault::Cancelled));
    let store = r.store(identity(PRIMARY));
    let err = store.upload_async(b"payload", None).await.unwrap_err();
    assert!(matches!(err, PayloadError::Cancelled(_)));
    assert_eq!(r.log().creates.len(), 1);
    assert!(r.log().puts.is_empty());
}

fn park<T>(mut future: Pin<&mut impl Future<Output = T>>) {
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[tokio::test]
async fn simultaneous_uploads_share_one_initialization_and_drop_is_caller_local() {
    for cancel in [None, Some(0), Some(1)] {
        let r = Recorder::default();
        let store = r.store(identity(PRIMARY));
        r.log().pause_create = true;
        let mut pending = Vec::new();
        let count = if cancel.is_some() { 2 } else { 16 };
        for _ in 0..count {
            let mut upload = Box::pin(store.upload_async(b"payload", None));
            park(upload.as_mut());
            pending.push(upload);
        }
        assert_eq!(r.log().creates.len(), 1);
        if let Some(index) = cancel {
            drop(pending.remove(index));
        }
        r.release.notify_one();
        for upload in pending {
            valid_token(&upload.await.unwrap());
        }
        let log = r.log();
        assert_eq!(log.creates.len(), if cancel == Some(0) { 2 } else { 1 });
        assert_eq!(log.puts.len(), if cancel.is_some() { 1 } else { 16 });
    }
}

#[tokio::test]
async fn late_missing_upload_cannot_discard_a_newer_container_generation() {
    let r = Recorder::default();
    let store = r.store(identity(PRIMARY));
    let missing = Err(Fault::ContainerNotFound);
    r.log().pause_put = true;
    r.log().upload = [missing, missing, missing, Ok(()), missing, Ok(())].into();
    let mut slow = Box::pin(store.upload_async(b"slow", None));
    park(slow.as_mut());
    let err = store.upload_async(b"missing", None).await.unwrap_err();
    assert_eq!(cause(&err), Fault::ContainerNotFound);
    assert_eq!(r.log().creates.len(), 2);
    valid_token(&store.upload_async(b"recreated", None).await.unwrap());
    r.release.notify_one();
    assert_eq!(cause(&slow.await.unwrap_err()), Fault::ContainerNotFound);
    valid_token(&store.upload_async(b"final", None).await.unwrap());
    let log = r.log();
    assert_eq!(log.creates.len(), 2);
    assert_eq!(log.puts.len(), 6);
    assert_eq!(log.puts[0], log.puts[4]);
}
