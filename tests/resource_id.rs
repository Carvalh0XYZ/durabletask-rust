// Ported from Microsoft's MIT-licensed resource_id_test.go and test_resource_id.py.
use durabletask::resource_id::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering::SeqCst},
};
use tokio::sync::Barrier;
type Case = (Option<&'static str>, Option<&'static str>, &'static str);
const GO: &[Case] = &[
    (None, Some(""), "https://durabletask.io"),
    (Some(""), Some(""), "https://durabletask.io"),
    (Some("westus2"), Some(""), "https://durabletask.io"),
    (Some("chinaeast2"), Some(""), "https://durabletask.io"),
    (Some("notusgov"), Some(""), "https://durabletask.io"),
    (Some("notusdod"), Some(""), "https://durabletask.io"),
    (
        Some("usgovvirginia"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (
        Some("USGOVARIZONA"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (Some("UsGovTexas"), Some(""), "https://durabletask.azure.us"),
    (
        Some("usdodcentral"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (Some("USDODEAST"), Some(""), "https://durabletask.azure.us"),
    (
        Some("UsDodCentral"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (Some("usgov"), Some(""), "https://durabletask.azure.us"),
    (Some("usdod"), Some(""), "https://durabletask.azure.us"),
    (Some(" usgovvirginia"), Some(""), "https://durabletask.io"),
    (
        Some("usgovvirginia"),
        Some("https://durabletask.io"),
        "https://durabletask.io",
    ),
    (
        Some("usdodcentral"),
        Some("https://durabletask.io"),
        "https://durabletask.io",
    ),
    (
        Some("westus2"),
        Some("https://durabletask.azure.us"),
        "https://durabletask.azure.us",
    ),
    (
        Some("chinaeast2"),
        Some("https://Custom.Example/Resource"),
        "https://Custom.Example/Resource",
    ),
    (
        Some(""),
        Some("https://durabletask.azure.us/"),
        "https://durabletask.azure.us",
    ),
    (
        Some(""),
        Some("https://durabletask.azure.us/.default"),
        "https://durabletask.azure.us",
    ),
    (
        Some(""),
        Some("https://durabletask.azure.us//.DEFAULT//"),
        "https://durabletask.azure.us",
    ),
    (
        Some(""),
        Some(" \t\nhttps://durabletask.azure.us/.default/ \r\n"),
        "https://durabletask.azure.us",
    ),
    (
        Some("usgovvirginia"),
        Some("api://CustomAudience/resource/.DEFAULT/"),
        "api://CustomAudience/resource",
    ),
    (
        Some(""),
        Some("api://custom/.default/.default"),
        "api://custom/.default",
    ),
    (
        Some(""),
        Some("api://custom/.DEFAULT//.default/"),
        "api://custom/.DEFAULT",
    ),
    (
        Some(""),
        Some("api://Custom/resource=value"),
        "api://Custom/resource=value",
    ),
];
const PYTHON: &[Case] = &[
    (None, None, "https://durabletask.io"),
    (Some(""), None, "https://durabletask.io"),
    (Some("westus2"), None, "https://durabletask.io"),
    (Some("chinaeast2"), None, "https://durabletask.io"),
    (Some("notusgov"), None, "https://durabletask.io"),
    (Some("notusdod"), None, "https://durabletask.io"),
    (Some("usgovvirginia"), None, "https://durabletask.azure.us"),
    (Some("USGOVARIZONA"), None, "https://durabletask.azure.us"),
    (Some("UsGovTexas"), None, "https://durabletask.azure.us"),
    (Some("usdodcentral"), None, "https://durabletask.azure.us"),
    (Some("USDODEAST"), None, "https://durabletask.azure.us"),
    (Some("UsDodCentral"), None, "https://durabletask.azure.us"),
    (None, Some(""), "https://durabletask.io"),
    (
        Some("usgovvirginia"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (
        Some("usdodcentral"),
        Some(""),
        "https://durabletask.azure.us",
    ),
    (
        Some("usgovvirginia"),
        Some("https://durabletask.io"),
        "https://durabletask.io",
    ),
    (
        Some("usdodcentral"),
        Some("https://durabletask.io"),
        "https://durabletask.io",
    ),
    (
        Some("westus2"),
        Some("https://durabletask.azure.us"),
        "https://durabletask.azure.us",
    ),
    (
        Some("chinaeast2"),
        Some("https://durabletask.example"),
        "https://durabletask.example",
    ),
    (
        None,
        Some("https://durabletask.azure.us/"),
        "https://durabletask.azure.us",
    ),
    (
        None,
        Some("https://durabletask.azure.us/.default"),
        "https://durabletask.azure.us",
    ),
    (
        None,
        Some("https://durabletask.azure.us//.default//"),
        "https://durabletask.azure.us",
    ),
    (
        None,
        Some(" \thttps://durabletask.azure.us/.default/ \t"),
        "https://durabletask.azure.us",
    ),
    (
        Some("usgovvirginia"),
        Some("api://CustomAudience/resource/.DEFAULT/"),
        "api://CustomAudience/resource",
    ),
    (
        None,
        Some("api://custom/.default/.default"),
        "api://custom/.default",
    ),
];
const CONSTRUCTORS: &[Case] = &[
    (None, None, "https://durabletask.io"),
    (Some("UsGovVirginia"), None, "https://durabletask.azure.us"),
    (Some("USDODEAST"), Some(""), "https://durabletask.azure.us"),
    (
        Some("usgovvirginia"),
        Some(" \thttps://durabletask.io/.DEFAULT/ \t"),
        "https://durabletask.io",
    ),
    (
        Some("westus2"),
        Some("https://durabletask.azure.us"),
        "https://durabletask.azure.us",
    ),
    (
        Some("usgovvirginia"),
        Some("api://custom/resource"),
        "api://custom/resource",
    ),
    (
        Some("westus2"),
        Some("api://custom/.default/.default"),
        "api://custom/.default",
    ),
];
const MODES: [Mode; 9] = [
    Mode::None,
    Mode::DefaultAzure,
    Mode::ManagedIdentity,
    Mode::WorkloadIdentity,
    Mode::Environment,
    Mode::AzureCLI,
    Mode::AzurePowerShell,
    Mode::InteractiveBrowser,
    Mode::TokenCredential,
];
const ENDPOINT: &str = "https://scheduler.example.com";
const PUBLIC: &str = "https://durabletask.io";
const GOV: &str = "https://durabletask.azure.us";
const BAD: [&str; 4] = [" \t ", "///", "/.default", " /.DEFAULT/// "];
#[derive(Clone, Default)]
struct Recorder {
    now: Arc<AtomicU64>,
    calls: Arc<Mutex<Vec<String>>>,
}
impl Recorder {
    fn clock(&self) -> Clock {
        let now = self.now.clone();
        Arc::new(move || now.load(SeqCst))
    }
    fn sync(&self) -> SyncCredential {
        let r = self.clone();
        Arc::new(move |scope| {
            r.calls.lock().unwrap().push(scope.into());
            Ok(Token {
                value: "configured-token".into(),
                expires_on: r.now.load(SeqCst) + 3600,
            })
        })
    }
    fn credential(&self) -> AsyncCredential {
        let sync = self.sync();
        Arc::new(move |scope| {
            let sync = sync.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                sync(&scope)
            })
        })
    }
    fn check(&self, expected: &[&str]) {
        assert_eq!(
            *self.calls.lock().unwrap(),
            expected
                .iter()
                .map(|s| format!("{s}/.default"))
                .collect::<Vec<_>>()
        );
    }
    fn expire(&self) {
        self.now.fetch_add(4000, SeqCst);
    }
}

async fn exercise(prepared: &Prepared<AsyncCredential>, recorder: &Recorder, want: &str) {
    for role in [Role::Client, Role::Worker("worker".into())] {
        let before = recorder.calls.lock().unwrap().len();
        let rpc = Arc::new(prepared.rpc(role.clone(), recorder.clock()).unwrap());
        assert_eq!(recorder.calls.lock().unwrap().len(), before);
        for _ in 0..2 {
            let m = rpc.metadata().await.unwrap();
            assert_eq!(m.get("taskhub").unwrap(), "hub");
            assert_eq!(m.get("workerid").is_some(), role != Role::Client);
            if prepared.mode() == Mode::None {
                assert!(m.get("authorization").is_none());
            } else {
                assert_eq!(m.get("authorization").unwrap(), "Bearer configured-token");
                assert!(m.get("authorization").unwrap().is_sensitive());
            }
        }
        if prepared.mode() == Mode::None {
            recorder.check(&[]);
            continue;
        }
        assert_eq!(recorder.calls.lock().unwrap().len(), before + 1);
        recorder.expire();
        let barrier = Arc::new(Barrier::new(16));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let rpc = rpc.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                assert_eq!(
                    rpc.metadata().await.unwrap().get("authorization").unwrap(),
                    "Bearer configured-token"
                );
            });
        }
        while let Some(outcome) = tasks.join_next().await {
            outcome.unwrap();
        }
        recorder.check(&vec![want; before + 2]);
    }
}
fn factory(mode: Mode, r: &Recorder) -> impl FnOnce(Mode) -> anyhow::Result<AsyncCredential> {
    move |selected| {
        assert_eq!(selected, mode);
        assert!(!matches!(selected, Mode::None | Mode::TokenCredential));
        Ok(r.credential())
    }
}
#[tokio::test]
async fn scope_matrix() {
    for &(region, id, want) in GO {
        for mode in MODES {
            for connection in [false, true] {
                let r = Recorder::default();
                let mut o = Options::new(ENDPOINT, "hub", region);
                o.mode = mode;
                o.resource_id = id.unwrap().into();
                if connection {
                    if mode == Mode::TokenCredential {
                        continue;
                    }
                    o = Options::parse(
                        &format!(
                            "Endpoint={ENDPOINT};TaskHub=hub;Authentication={mode:?};ResourceId={}",
                            id.unwrap()
                        ),
                        region,
                    )
                    .unwrap();
                } else if mode == Mode::TokenCredential {
                    o.credential = Some(r.credential());
                }
                let original = o.resource_id.clone();
                let prepared = o.prepare(region, factory(mode, &r)).unwrap();
                assert_eq!(prepared.mode(), mode);
                r.check(&[]);
                exercise(&prepared, &r, want).await;
                assert_eq!(o.resource_id, original);
                assert_eq!(o.endpoint, ENDPOINT);
                assert!(o.authority_host.is_empty());
            }
        }
    }
}
#[tokio::test]
async fn defaults() {
    for source in 0..6 {
        let mut instances = vec![];
        for (region, want) in [
            ("UsGovVirginia", GOV),
            ("westus2", PUBLIC),
            ("USDODEAST", GOV),
        ] {
            let region = Some(region);
            let r = Recorder::default();
            let endpoint = "scheduler.example.com";
            let connection =
                "Endpoint=scheduler.example.com;TaskHub=hub;Authentication=DefaultAzure";
            let options = match source {
                0 => Options::new(endpoint, "hub", region),
                1 => Options::with_credential(endpoint, "hub", region, r.credential()),
                2 => Options::parse(connection, region).unwrap(),
                3 => Options::parse(&format!("{connection};ResourceId="), region).unwrap(),
                4 => Options {
                    endpoint: endpoint.into(),
                    hub: "hub".into(),
                    ..Default::default()
                },
                _ => {
                    let mut o = Options::new(endpoint, "hub", region);
                    o.resource_id.clear();
                    o
                }
            };
            let prepared = options
                .prepare(
                    if source < 4 {
                        Some("changed-after-options")
                    } else {
                        region
                    },
                    factory(options.mode, &r),
                )
                .unwrap();
            instances.push((prepared, r, want));
        }
        for (p, r, want) in instances {
            r.check(&[]);
            exercise(&p, &r, want).await;
        }
    }
}
fn reject<T>(result: anyhow::Result<T>) {
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("resource ID cannot be empty after normalization")
    );
}
#[test]
fn invalid() {
    for id in BAD.into_iter().chain(["\r\n", "/.DEFAULT///", "   "]) {
        for mode in MODES {
            let mut o = Options::<AsyncCredential>::new(ENDPOINT, "hub", None);
            o.mode = mode;
            o.resource_id = id.into();
            reject(o.validate());
            reject(o.prepare(None, |_| panic!()));
            for role in [Role::Client, Role::Worker("worker".into())] {
                reject(o.scheduler(role, None, |_| panic!(), Arc::new(|| 0)));
            }
            if mode != Mode::TokenCredential {
                reject(Options::<AsyncCredential>::parse(
                    &format!(
                        "Endpoint={ENDPOINT};TaskHub=hub;Authentication={mode:?};ResourceId={id}"
                    ),
                    None,
                ));
            }
        }
    }
    let mut o = Options::<AsyncCredential>::new(ENDPOINT, "hub", None);
    o.resource_id = "https://durabletask.io\r\nx".into();
    assert!(
        o.validate()
            .unwrap_err()
            .to_string()
            .contains("resource ID cannot contain newlines")
    );
}
#[tokio::test]
async fn duplicates() {
    let region = Some("usgovvirginia");
    for key in ["ResourceId", "resourceid", "RESOURCEID", "ReSoUrCeId"] {
        for (value, want) in [
            ("", GOV),
            ("api://Custom/.default/.DEFAULT/", "api://Custom/.default"),
        ] {
            let r = Recorder::default();
            let o=Options::parse(&format!("Endpoint=scheduler.example.com;TaskHub=hub;Authentication=DefaultAzure;ResourceId=///;{key}={value}"),region).unwrap();
            exercise(&o.prepare(None, factory(o.mode, &r)).unwrap(), &r, want).await;
        }
        reject(Options::<AsyncCredential>::parse(
            &format!(
                "Endpoint=scheduler.example.com;TaskHub=hub;Authentication=None;ResourceId=api://valid;{key}=  "
            ),
            region,
        ));
    }
}
#[tokio::test]
async fn endpoints() {
    for endpoint in [
        "https://scheduler.durabletask.azure.us",
        "https://scheduler.durabletask.io",
    ] {
        let r = Recorder::default();
        let o = Options::new(endpoint, "hub", Some(""));
        exercise(&o.prepare(None, factory(o.mode, &r)).unwrap(), &r, PUBLIC).await;
    }
}
#[test]
fn normalized() {
    for (id, want) in [
        ("", PUBLIC),
        (
            "  https://custom.example.com  ",
            "https://custom.example.com",
        ),
        ("https://custom.example.com", "https://custom.example.com"),
        ("   ", ""),
        ("\t", ""),
        ("\n", ""),
    ] {
        let mut o = Options::<AsyncCredential>::new("http://127.0.0.1:8080", "hub", None);
        o.mode = Mode::None;
        o.resource_id = id.into();
        let result = o.prepare(None, |_| panic!());
        if want.is_empty() {
            reject(result);
        } else {
            let p = result.unwrap();
            assert_eq!(p.resource(), want);
            assert_eq!(p.scope(), format!("{want}/.default"));
        }
    }
}
#[test]
fn sync_token_scope_and_refresh() {
    for &(region, id, want) in PYTHON {
        let r = Recorder::default();
        let m = Manager::new(region, id, Some(r.sync()), r.clock()).unwrap();
        r.check(&[]);
        for _ in 0..2 {
            assert_eq!(m.token_sync().unwrap().unwrap().value, "configured-token");
        }
        r.check(&[want]);
        r.expire();
        assert_eq!(m.token_sync().unwrap().unwrap().value, "configured-token");
        r.check(&[want, want]);
    }
}
#[tokio::test]
async fn async_token_scope_and_refresh() {
    for &(region, id, want) in PYTHON {
        let r = Recorder::default();
        let m = Manager::new(region, id, Some(r.credential()), r.clock()).unwrap();
        r.check(&[]);
        for _ in 0..2 {
            assert_eq!(m.token().await.unwrap().unwrap().value, "configured-token");
        }
        r.check(&[want]);
        r.expire();
        assert_eq!(m.token().await.unwrap().unwrap().value, "configured-token");
        r.check(&[want, want]);
    }
}
#[test]
fn invalid_resource_ids_are_rejected_without_credentials() {
    for id in BAD {
        reject(Manager::<SyncCredential>::new(
            None,
            Some(id),
            None,
            Arc::new(|| 0),
        ));
        reject(Manager::<AsyncCredential>::new(
            None,
            Some(id),
            None,
            Arc::new(|| 0),
        ));
    }
}
#[tokio::test]
async fn region_default_is_resolved_per_manager_and_pinned_for_refresh() {
    let s = Recorder::default();
    let a = Recorder::default();
    let make = |region| {
        (
            Manager::new(region, None, Some(s.sync()), s.clock()).unwrap(),
            Manager::new(region, None, Some(a.credential()), a.clock()).unwrap(),
        )
    };
    let government = make(Some("usgovvirginia"));
    let public = make(Some("westus2"));
    let _later = make(Some("usdodcentral"));
    for (sync, asynchronous) in [government, public] {
        sync.token_sync().unwrap();
        s.expire();
        sync.token_sync().unwrap();
        asynchronous.token().await.unwrap();
        a.expire();
        asynchronous.token().await.unwrap();
    }
    for r in [s, a] {
        r.check(&[GOV, GOV, PUBLIC, PUBLIC]);
    }
}
fn configured<C: Clone>(
    region: Option<&str>,
    id: Option<&str>,
    role: Role,
    credential: Option<C>,
    clock: Clock,
) -> anyhow::Result<Scheduler<C>> {
    let mut o = Options::new("localhost:4001", "test-hub", region);
    o.mode = Mode::TokenCredential;
    o.credential = credential;
    if let Some(id) = id {
        o.resource_id = id.into();
    }
    o.scheduler(role, region, |_| panic!(), clock)
}
#[tokio::test]
async fn public_clients_and_worker_request_configured_scope() {
    for &(region, id, want) in CONSTRUCTORS {
        for role in [Role::Client, Role::Worker("worker".into())] {
            let r = Recorder::default();
            let rpc = configured(region, id, role.clone(), Some(r.sync()), r.clock()).unwrap();
            assert_eq!(rpc.endpoint(), "localhost:4001");
            r.check(&[]);
            let m = rpc.metadata_sync().unwrap();
            assert_eq!(m.get("taskhub").unwrap(), "test-hub");
            assert_eq!(m.get("authorization").unwrap(), "Bearer configured-token");
            if role != Role::Client {
                assert_eq!(m.get("workerid").unwrap(), "worker");
            }
            r.check(&[want]);
        }
        let r = Recorder::default();
        let rpc = configured(region, id, Role::Client, Some(r.credential()), r.clock()).unwrap();
        assert_eq!(rpc.endpoint(), "localhost:4001");
        r.check(&[]);
        let m = rpc.metadata().await.unwrap();
        assert_eq!(m.get("taskhub").unwrap(), "test-hub");
        assert_eq!(m.get("authorization").unwrap(), "Bearer configured-token");
        r.check(&[want]);
    }
}
#[test]
fn public_constructors_reject_invalid_resource_without_credentials() {
    for id in BAD {
        for role in [Role::Client, Role::Worker("worker".into())] {
            reject(configured::<SyncCredential>(
                None,
                Some(id),
                role,
                None,
                Arc::new(|| 0),
            ));
        }
        reject(configured::<AsyncCredential>(
            None,
            Some(id),
            Role::Client,
            None,
            Arc::new(|| 0),
        ));
    }
}
#[tokio::test]
async fn cancelled_and_failed_refresh_can_retry() {
    let attempts = Arc::new(AtomicU64::new(0));
    let credential: AsyncCredential = Arc::new(move |_| {
        let n = attempts.fetch_add(1, SeqCst);
        Box::pin(async move {
            match n {
                0 => std::future::pending().await,
                1 => anyhow::bail!("unavailable"),
                2 => Ok(Token {
                    value: "expired".into(),
                    expires_on: 0,
                }),
                _ => Ok(Token {
                    value: "fresh".into(),
                    expires_on: 1000,
                }),
            }
        })
    });
    let m = Manager::new(None, None, Some(credential), Arc::new(|| 0)).unwrap();
    tokio::select! {biased; _=m.token()=>panic!(), _=std::future::ready(())=>{}}
    assert!(m.token().await.is_err());
    assert!(m.token().await.is_err());
    assert_eq!(m.token().await.unwrap().unwrap().value, "fresh");
}

fn scripted(answers: Vec<anyhow::Result<Token>>) -> (SyncCredential, Arc<AtomicU64>) {
    let calls = Arc::new(AtomicU64::new(0));
    let seen = calls.clone();
    let answers = Mutex::new(answers.into_iter());
    let provider: SyncCredential = Arc::new(move |_| {
        seen.fetch_add(1, SeqCst);
        answers.lock().unwrap().next().unwrap()
    });
    (provider, calls)
}

#[tokio::test]
async fn failed_refresh_keeps_the_valid_token_until_it_expires() {
    let token = |value: &str, expires_on| {
        Ok(Token {
            value: value.into(),
            expires_on,
        })
    };
    let refused = || Err(anyhow::anyhow!("private provider detail"));
    // Seconds, answer in use and total provider calls. The refresh is due from 400.
    let steps = [
        (0, Some("old"), 1),
        (500, Some("old"), 2),
        (500, Some("old"), 2),
        (501, Some("old"), 3),
        (502, Some("old"), 4),
        (503, Some("old"), 5),
        (1000, None, 6),
        (1000, None, 7),
        (1000, Some("new"), 8),
    ];
    for blocking in [true, false] {
        let (provider, calls) = scripted(vec![
            token("old", 1000),
            refused(),
            token(" ", 5000),
            token("expired", 502),
            token("two\nlines", 5000),
            refused(),
            token("two\nlines", 5000),
            token("new", 5000),
        ]);
        let now = Arc::new(AtomicU64::new(0));
        let time = now.clone();
        let clock: Clock = Arc::new(move || time.load(SeqCst));
        let sync = Manager::new(None, None, Some(provider.clone()), clock.clone()).unwrap();
        let credential: AsyncCredential = Arc::new(move |scope| {
            let answer = provider(&scope);
            Box::pin(async move { answer })
        });
        let asynchronous = Manager::new(None, None, Some(credential), clock).unwrap();
        for (second, expected, total) in steps {
            now.store(second, SeqCst);
            let result = if blocking {
                sync.token_sync()
            } else {
                asynchronous.token().await
            };
            match (result, expected) {
                (Ok(token), Some(value)) => assert_eq!(token.unwrap().value, value),
                (Err(error), None) => {
                    // A worker session reconnects on this code.
                    let status = error.downcast_ref::<tonic::Status>().unwrap();
                    assert_eq!(status.code(), tonic::Code::Unavailable);
                    assert!(!error.to_string().contains("private"));
                }
                (result, _) => panic!("{second}: unexpected {}", result.is_ok()),
            }
            assert_eq!(calls.load(SeqCst), total, "second {second}");
        }
    }
}

#[tokio::test]
async fn slow_refresh_does_not_block_callers_with_a_valid_token() {
    let calls = Arc::new(AtomicU64::new(0));
    let seen = calls.clone();
    let credential: AsyncCredential = Arc::new(move |_| {
        let first = seen.fetch_add(1, SeqCst) == 0;
        Box::pin(async move {
            if !first {
                std::future::pending::<()>().await;
            }
            Ok(Token {
                value: "old".into(),
                expires_on: 1000,
            })
        })
    });
    let now = Arc::new(AtomicU64::new(0));
    let time = now.clone();
    let clock: Clock = Arc::new(move || time.load(SeqCst));
    let m = Manager::new(None, None, Some(credential), clock).unwrap();
    m.token().await.unwrap();
    now.store(500, SeqCst);
    tokio::select! {
        biased;
        _ = m.token() => panic!("the refresh is still pending"),
        token = m.token() => assert_eq!(token.unwrap().unwrap().value, "old"),
        () = std::future::ready(()) => panic!("blocked behind the refresh"),
    }
    assert_eq!(calls.load(SeqCst), 2);
}
