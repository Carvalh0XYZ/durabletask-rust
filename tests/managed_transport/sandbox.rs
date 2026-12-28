use super::*;
use durabletask::{
    managed_transport::sandbox::{
        self, ActivityCount, Messages, RegistrationTransport, RemoveProfile, SandboxWorker,
        SessionResult,
    },
    resource_id::{Role, Token},
    sandbox_profile::{Activity, Payload, WorkerMessage, WorkerProfile},
};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicUsize, Ordering},
};
use tokio_stream::StreamExt;
use tonic::server::ClientStreamingService;

fn settings(region: &str) -> HashMap<String, String> {
    [
        ("DTS_ENDPOINT", "https://example.scheduler"),
        ("DTS_TASK_HUB", "env-hub"),
        ("DTS_WORKER_PROFILE_ID", "env-profile"),
        ("DTS_SANDBOX_PROVIDER", "Sandbox"),
        ("DTS_AUTHENTICATION", "ManagedIdentity"),
        ("DTS_UMI_CLIENT_ID", "identity"),
        ("DTS_SANDBOX_ID", "sandbox"),
        ("REGION_NAME", region),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}
fn worker() -> SandboxWorker {
    SandboxWorker::new(
        &settings("westus2"),
        None,
        |_| Ok(Arc::new(|_| panic!("unexpected credential request"))),
        [Activity::from("echo")],
    )
    .unwrap()
}
#[test]
fn registration_distinguishes_retry_from_replacement() {
    for (status, retry, rebuild) in [
        (Status::unavailable("offline"), true, false),
        (
            Status::failed_precondition("sandbox not ready"),
            true,
            false,
        ),
        (
            Status::failed_precondition("worker profile does not match"),
            true,
            false,
        ),
        (Status::invalid_argument("bad"), false, false),
        (
            Status::cancelled("Locally cancelled by application!"),
            true,
            false,
        ),
        (Status::cancelled("Channel closed!"), true, true),
    ] {
        let error = anyhow::Error::new(status);
        assert_eq!(sandbox::retryable(&error), retry);
        assert_eq!(sandbox::replace_channel(&error), rebuild);
    }
    let reset = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
    assert!(sandbox::retryable(&reset));
    assert!(sandbox::replace_channel(&reset));
}
#[test]
fn activity_hooks_saturate_at_zero() {
    let worker = worker();
    let counter = worker.activities();
    counter.started();
    assert_eq!(counter.active(), 1);
    counter.completed();
    assert_eq!(counter.active(), 0);
    counter.completed();
    assert_eq!(counter.active(), 0);
    let guard = counter.enter();
    assert_eq!(counter.active(), 1);
    drop(guard);
    assert_eq!(counter.active(), 0);
}
struct Probe {
    attempts: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
    failures: usize,
    closed: bool,
    stop: tokio::sync::watch::Sender<bool>,
    connected: Option<Arc<Notify>>,
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl RegistrationTransport for Probe {
    async fn register(&mut self, mut messages: Messages) -> anyhow::Result<()> {
        let Some(Payload::Start(start)) = messages.next().await.unwrap().message else {
            panic!("expected start")
        };
        assert_eq!(start.worker_profile_id, "env-profile");
        assert_eq!(start.task_hub, "env-hub");
        assert_eq!(start.activities, [Activity::from("echo")]);
        let n = self.attempts.fetch_add(1, Ordering::SeqCst);
        if n < self.failures {
            return Err(if self.closed {
                Status::cancelled("Channel closed!")
            } else {
                Status::unavailable("offline")
            }
            .into());
        }
        if let Some(connected) = &self.connected {
            connected.notify_one();
            std::future::pending::<()>().await;
        }
        self.stop.send_replace(true);
        Ok(())
    }
}
#[tokio::test]
async fn transient_registration_errors_reuse_a_single_channel() {
    let worker = worker();
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut drops = Vec::new();
    let mut delays = Vec::new();
    worker
        .run_with(
            |ctx| {
                let count = Arc::new(AtomicUsize::new(0));
                drops.push(count.clone());
                Ok(Probe {
                    attempts: attempts.clone(),
                    drops: count,
                    failures: 3,
                    closed: false,
                    stop: ctx.stop_signal(),
                    connected: None,
                })
            },
            |limit| {
                delays.push(limit.as_secs());
                Duration::ZERO
            },
        )
        .await
        .unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    assert_eq!(delays, [1, 2, 4]);
    assert_eq!(drops.len(), 1);
    assert_eq!(drops[0].load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn execution_and_registration_pin_the_same_credential_and_audience() {
    for (region, resource, expected) in [
        ("westus2", None, "https://durabletask.io"),
        ("UsGovVirginia", None, "https://durabletask.azure.us"),
        ("USDODEAST", Some(""), "https://durabletask.azure.us"),
        (
            "usgovvirginia",
            Some(" https://durabletask.example/.default/ "),
            "https://durabletask.example",
        ),
        (
            "westus2",
            Some("api://custom/.default/.default"),
            "api://custom/.default",
        ),
    ] {
        let mut env = settings(region);
        let scopes = Arc::new(Mutex::new(Vec::new()));
        let log = scopes.clone();
        let credential: AsyncCredential = Arc::new(move |scope| {
            log.lock().unwrap().push(scope);
            Box::pin(async {
                Ok(Token {
                    value: "fixture-only".into(),
                    expires_on: 9_999_999_999,
                })
            })
        });
        let worker = SandboxWorker::new(
            &env,
            resource,
            |id| {
                assert_eq!(id, "identity");
                Ok(credential.clone())
            },
            [Activity::from("echo")],
        )
        .unwrap();
        let options = worker.execution_options();
        let scheduler = options
            .prepare(None, |_| panic!("unexpected factory"))
            .unwrap()
            .scheduler
            .scheduler(
                Role::Worker("id".into()),
                None,
                |_| panic!("unexpected factory"),
                Arc::new(|| 0),
            )
            .unwrap();
        scheduler.metadata().await.unwrap();
        assert_eq!(*scopes.lock().unwrap(), [format!("{expected}/.default")]);
        env.insert(
            "REGION_NAME".into(),
            if region == "westus2" {
                "usdodcentral"
            } else {
                "westus2"
            }
            .into(),
        );
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut drops = Vec::new();
        worker
            .run_with(
                |ctx| {
                    let registration = ctx.execution_options();
                    assert_eq!(
                        registration.resource_id,
                        resource.filter(|s| !s.is_empty()).unwrap_or(expected)
                    );
                    assert!(Arc::ptr_eq(
                        registration.credential.as_ref().unwrap(),
                        &credential
                    ));
                    let count = Arc::new(AtomicUsize::new(0));
                    drops.push(count.clone());
                    Ok(Probe {
                        attempts: attempts.clone(),
                        drops: count,
                        failures: 1,
                        closed: true,
                        stop: ctx.stop_signal(),
                        connected: None,
                    })
                },
                |_| Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            drops
                .iter()
                .map(|n| n.load(Ordering::SeqCst))
                .collect::<Vec<_>>(),
            [1, 1]
        );
    }
}
#[tokio::test]
async fn stop_interrupts_an_open_registration_and_drops_it_once() {
    let worker = worker();
    let connected = Arc::new(Notify::new());
    let drops = Arc::new(AtomicUsize::new(0));
    let attempts = Arc::new(AtomicUsize::new(0));
    let running = worker.run_with(
        |ctx| {
            Ok(Probe {
                attempts: attempts.clone(),
                drops: drops.clone(),
                failures: 0,
                closed: false,
                stop: ctx.stop_signal(),
                connected: Some(connected.clone()),
            })
        },
        |_| panic!("unexpected retry"),
    );
    let (result, ()) = tokio::join!(running, async {
        connected.notified().await;
        worker.stop_signal().send_replace(true);
    });
    result.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[derive(Default, Clone)]
struct SandboxService(Arc<Mutex<Vec<String>>>);
impl NamedService for SandboxService {
    const NAME: &'static str = "microsoft.durabletask.sandboxes.SandboxActivities";
}
impl Service<http::Request<Body>> for SandboxService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            assert_eq!(req.headers()["taskhub"], "default");
            service.0.lock().unwrap().push(req.uri().path().into());
            Ok(match req.uri().path().rsplit('/').next().unwrap() {
                "ConnectSandboxActivityWorker" => {
                    Grpc::new(tonic_prost::ProstCodec::<SessionResult, WorkerMessage>::new())
                        .client_streaming(service, req)
                        .await
                }
                "DeclareSandboxWorkerProfile" => {
                    Grpc::new(tonic_prost::ProstCodec::<(), WorkerProfile>::new())
                        .unary(service, req)
                        .await
                }
                "RemoveSandboxWorkerProfile" => {
                    Grpc::new(tonic_prost::ProstCodec::<(), RemoveProfile>::new())
                        .unary(service, req)
                        .await
                }
                _ => Status::unimplemented("unexpected method").into_http(),
            })
        })
    }
}
impl ClientStreamingService<WorkerMessage> for SandboxService {
    type Response = SessionResult;
    type Future = BoxFuture<Response<SessionResult>, Status>;
    fn call(&mut self, req: Request<tonic::Streaming<WorkerMessage>>) -> Self::Future {
        Box::pin(async move {
            let mut stream = req.into_inner();
            assert!(matches!(
                stream.message().await?.unwrap().message,
                Some(Payload::Start(_))
            ));
            let Some(Payload::Heartbeat(beat)) = stream.message().await?.unwrap().message else {
                panic!("missing heartbeat")
            };
            assert_eq!(beat.active_activities_count, 1);
            Ok(Response::new(SessionResult {
                message: "ok".into(),
            }))
        })
    }
}
macro_rules! profile_rpc {
    ($req:ty) => {
        impl UnaryService<$req> for SandboxService {
            type Response = ();
            type Future = BoxFuture<Response<()>, Status>;
            fn call(&mut self, r: Request<$req>) -> Self::Future {
                assert_eq!(r.get_ref().worker_profile_id, "profile");
                Box::pin(async { Ok(Response::new(())) })
            }
        }
    };
}
profile_rpc!(WorkerProfile);
profile_rpc!(RemoveProfile);

#[tokio::test]
async fn sandbox_calls_use_the_wire_contract_and_scoped_client() {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let endpoint = format!("http://{}", incoming.local_addr().unwrap());
    let f = Fixture {
        endpoint,
        service: Sidecar::default(),
        _server: JoinSet::new(),
    };
    let service = SandboxService::default();
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(f.service.clone())
            .add_service(service.clone())
            .serve_with_incoming(incoming),
    );
    let worker = open(f.options(), RpcRole::Worker).await.unwrap();
    let client = f.client(5).await;
    assert!(worker.profiles().is_err());
    assert!(client.registration_channel().is_err());
    let count = ActivityCount::default();
    let _work = count.enter();
    let first = WorkerMessage::start(
        "default",
        "profile",
        2,
        [Activity::from("echo")],
        Some("Sandbox"),
        Some("sandbox"),
    )
    .unwrap();
    let messages = Messages::new(first, count, Duration::from_millis(1)).unwrap();
    worker
        .registration_channel()
        .unwrap()
        .register(messages)
        .await
        .unwrap();
    let lifetime = {
        let mut profiles = client.profiles().unwrap();
        let lifetime = profiles.channel();
        assert!(lifetime.upgrade().is_some());
        profiles
            .declare(WorkerProfile {
                worker_profile_id: "profile".into(),
                activities: vec![Activity::from("echo")],
                ..Default::default()
            })
            .await
            .unwrap();
        profiles.remove("profile").await.unwrap();
        lifetime
    };
    assert!(lifetime.upgrade().is_none());
    assert_eq!(
        *service.0.lock().unwrap(),
        [
            "/microsoft.durabletask.sandboxes.SandboxActivities/ConnectSandboxActivityWorker",
            "/microsoft.durabletask.sandboxes.SandboxActivities/DeclareSandboxWorkerProfile",
            "/microsoft.durabletask.sandboxes.SandboxActivities/RemoveSandboxWorkerProfile",
        ]
    );
}

// In-process registration only. This transport never resolves a credential,
// starts a listener or opens a channel.
struct CapturedRegistration {
    started: Option<tokio::sync::oneshot::Sender<WorkerMessage>>,
    failure: Option<Status>,
}
impl RegistrationTransport for CapturedRegistration {
    async fn register(&mut self, mut messages: Messages) -> anyhow::Result<()> {
        let first = messages.next().await.expect("registration start");
        self.started
            .take()
            .expect("unexpected second registration")
            .send(first)
            .unwrap();
        if let Some(error) = self.failure.take() {
            return Err(error.into());
        }
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn stop_keeps_the_live_registration_until_cleanup_finishes() -> anyhow::Result<()> {
    use tokio::{sync::oneshot, time::Instant};
    let (started, connected) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let (stopped, observed) = oneshot::channel();
    let mut registration = worker().start_registration_with(move |worker| async move {
        let mut transport = Some(CapturedRegistration {
            started: Some(started),
            failure: None,
        });
        worker
            .run_with(
                |_| Ok(transport.take().unwrap()),
                |_| panic!("unexpected retry"),
            )
            .await?;
        stopped.send(*worker.stop_signal().borrow()).unwrap();
        held.await?;
        Ok(())
    })?;
    let start = connected.await?;
    assert!(matches!(start.message, Some(Payload::Start(_))));
    let id = registration.task_id().unwrap();
    let at = Instant::now();
    assert!(!registration.stop().await?);
    assert_eq!(at.elapsed(), std::time::Duration::from_secs(10));
    assert!(observed.await?);
    assert_eq!(registration.task_id(), Some(id));
    release.send(()).unwrap();
    assert!(registration.stop().await?);
    assert_eq!(registration.task_id(), None);
    assert!(registration.stop().await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn registration_join_reports_the_permanent_stream_failure() -> anyhow::Result<()> {
    let (started, connected) = tokio::sync::oneshot::channel();
    let mut registration = worker().start_registration_with(move |worker| async move {
        let mut transport = Some(CapturedRegistration {
            started: Some(started),
            failure: Some(Status::invalid_argument("invalid profile")),
        });
        worker
            .run_with(
                |_| Ok(transport.take().unwrap()),
                |_| panic!("permanent failure retried"),
            )
            .await
    })?;
    connected.await?;
    let error = registration.stop().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::InvalidArgument
    );
    assert_eq!(registration.task_id(), None);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn profile_options_feed_the_same_activities_to_registration_and_dispatch()
-> anyhow::Result<()> {
    use durabletask::worker_options::Registry;
    let env = settings("westus2");
    let mut options = sandbox::ProfileOptions::new("env-profile");
    options.image.image_ref = "example.invalid/worker:v1".into();
    options.image.managed_identity_client_id = "image".into();
    options.scheduler_managed_identity_client_id = "identity".into();
    options.add_activity(sandbox::Activity::from(" Echo "))?;
    options.add_activities([
        Activity::from("echo"),
        Activity {
            name: "Convert".into(),
            version: " v2 ".into(),
        },
    ])?;
    let profile: sandbox::WorkerProfile = options.build()?;
    let mut other = profile.clone();
    other.worker_profile_id = "another-profile".into();
    assert!(
        SandboxWorker::from_profile(
            &env,
            None,
            |_| panic!("wrong profile resolved an identity"),
            &other
        )
        .is_err()
    );
    let worker = SandboxWorker::from_profile(
        &env,
        None,
        |_| Ok(Arc::new(|_| panic!("unexpected token request"))),
        &profile,
    )?;
    let subscription = worker.subscription(Registry {
        activities: &[("Echo", ""), ("Convert", "v2")],
        ..Default::default()
    })?;
    assert!(subscription.routing.activity("echo", "unlisted"));
    assert!(subscription.routing.activity("Convert", "v2"));
    assert!(!subscription.routing.activity("Convert", "v1"));
    assert!(!subscription.routing.activity("Other", ""));
    assert!(!subscription.routing.orchestration("Echo", ""));
    assert!(!subscription.routing.entity("Echo"));
    let (started, connected) = tokio::sync::oneshot::channel();
    let mut registration = worker.start_registration_with(move |worker| async move {
        let mut transport = Some(CapturedRegistration {
            started: Some(started),
            failure: None,
        });
        worker
            .run_with(
                |_| Ok(transport.take().unwrap()),
                |_| panic!("unexpected retry"),
            )
            .await
    })?;
    let Some(Payload::Start(start)) = connected.await?.message else {
        panic!("missing start")
    };
    assert_eq!(start.worker_profile_id, profile.worker_profile_id);
    let registered: Vec<Activity> = start.activities;
    assert_eq!(registered, profile.activities);
    assert_eq!(
        registered,
        [
            Activity::from("Echo"),
            Activity {
                name: "Convert".into(),
                version: "v2".into()
            }
        ]
    );
    assert!(registration.stop().await?);
    Ok(())
}

#[test]
fn profile_versions_share_one_execution_filter_without_losing_wildcards() -> anyhow::Result<()> {
    for wildcard_first in [true, false] {
        let mut any = [
            Activity::from("Echo"),
            Activity {
                name: "echo".into(),
                version: "v2".into(),
            },
        ];
        if !wildcard_first {
            any.reverse();
        }
        let mut profile = sandbox::ProfileOptions::new("env-profile");
        profile.image.image_ref = "example.invalid/worker:v1".into();
        profile.image.managed_identity_client_id = "image".into();
        profile.scheduler_managed_identity_client_id = "identity".into();
        profile.add_activities(any)?;
        profile.add_activities(["v1", "v3"].map(|version| Activity {
            name: "Convert".into(),
            version: version.into(),
        }))?;
        let profile = profile.build()?;
        let worker = SandboxWorker::from_profile(
            &settings("westus2"),
            None,
            |_| Ok(Arc::new(|_| panic!("unexpected token request"))),
            &profile,
        )?;
        let subscription = worker.subscription(Default::default())?;
        assert!(subscription.routing.activity("Echo", "v9"));
        assert!(subscription.routing.activity("Convert", "v1"));
        assert!(subscription.routing.activity("Convert", "v3"));
        assert!(!subscription.routing.activity("Convert", "v2"));
        let filters = subscription.request().work_item_filters.unwrap().activities;
        assert_eq!(filters.len(), 2);
        assert_eq!(
            filters
                .iter()
                .find(|f| f.name == "Convert")
                .unwrap()
                .versions,
            ["v1", "v3"]
        );
        assert!(
            filters
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case("echo"))
                .unwrap()
                .versions
                .is_empty()
        );
    }
    Ok(())
}
