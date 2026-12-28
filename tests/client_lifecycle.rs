//! Exercise transport recovery against a local tonic sidecar.
use anyhow::{Result, bail};
use durabletask::{
    client_lifecycle::{
        AsyncClient, BlockingClient, ChannelOptions, Connection, ReadRetry, Worker,
    },
    resilience::{ClientPolicy, WorkerPolicy},
    wire::{self, work_item::Request as Work},
};
use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http, tokio_stream},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use tonic_prost::ProstCodec;

#[derive(Default)]
struct Script {
    reads: VecDeque<Code>,
    headers: Vec<(String, String)>,
    hellos: Vec<String>,
    hello_error: Option<Code>,
    stall_first_body: bool,
    streams: VecDeque<Batch>,
    subscriptions: usize,
    stream_peers: Vec<std::net::SocketAddr>,
    settlement_peers: Vec<std::net::SocketAddr>,
    outcomes: Vec<(&'static str, String)>,
    reject: bool,
    activity_responses: Vec<wire::ActivityResponse>,
}
#[derive(Default)]
struct Batch {
    messages: Vec<wire::WorkItem>,
    failure: Option<Code>,
    idle: bool,
}
fn error(code: Code) -> Batch {
    Batch {
        failure: Some(code),
        ..Default::default()
    }
}
fn items(messages: Vec<wire::WorkItem>) -> Batch {
    Batch {
        messages,
        ..Default::default()
    }
}
fn activity(id: i32) -> wire::WorkItem {
    wire::WorkItem {
        completion_token: format!("token-{id}"),
        request: Some(Work::ActivityRequest(wire::ActivityRequest {
            name: "test_activity".into(),
            task_id: id,
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: "instance-id".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}
fn orchestration() -> wire::WorkItem {
    wire::WorkItem {
        completion_token: "original-token".into(),
        request: Some(Work::OrchestratorRequest(wire::OrchestratorRequest {
            instance_id: "instance-id".into(),
            ..Default::default()
        })),
    }
}
#[derive(Clone, Default)]
struct Sidecar {
    script: Arc<Mutex<Script>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    rotated: Arc<Notify>,
    disconnected: Arc<Notify>,
}
impl NamedService for Sidecar {
    const NAME: &'static str = "TaskHubSidecarService";
}
impl Service<http::Request<Body>> for Sidecar {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let svc = self.clone();
        Box::pin(async move {
            Ok(match req.uri().path() {
                "/TaskHubSidecarService/GetInstance" => {
                    Grpc::new(ProstCodec::<
                        wire::GetInstanceResponse,
                        wire::GetInstanceRequest,
                    >::new())
                    .unary(svc, req)
                    .await
                }
                "/TaskHubSidecarService/Hello" => {
                    let stall = std::mem::take(&mut svc.script.lock().unwrap().stall_first_body);
                    let mut rpc = Grpc::new(ProstCodec::<(), ()>::new());
                    if stall {
                        rpc.server_streaming(StalledHello, req).await
                    } else {
                        rpc.unary(svc, req).await
                    }
                }
                "/TaskHubSidecarService/GetWorkItems" => {
                    Grpc::new(ProstCodec::<wire::WorkItem, wire::GetWorkItemsRequest>::new())
                        .server_streaming(svc, req)
                        .await
                }
                "/TaskHubSidecarService/AbandonTaskActivityWorkItem" => {
                    Grpc::new(ProstCodec::<
                        wire::AbandonActivityTaskResponse,
                        wire::AbandonActivityTaskRequest,
                    >::new())
                    .unary(svc, req)
                    .await
                }
                "/TaskHubSidecarService/CompleteActivityTask" => {
                    Grpc::new(ProstCodec::<
                        wire::CompleteTaskResponse,
                        wire::ActivityResponse,
                    >::new())
                    .unary(svc, req)
                    .await
                }
                "/TaskHubSidecarService/CompleteOrchestratorTask" => {
                    Grpc::new(ProstCodec::<
                        wire::CompleteTaskResponse,
                        wire::OrchestratorResponse,
                    >::new())
                    .unary(svc, req)
                    .await
                }
                "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem" => {
                    Grpc::new(ProstCodec::<
                        wire::AbandonOrchestrationTaskResponse,
                        wire::AbandonOrchestrationTaskRequest,
                    >::new())
                    .unary(svc, req)
                    .await
                }
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}
impl UnaryService<wire::GetInstanceRequest> for Sidecar {
    type Response = wire::GetInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, req: Request<wire::GetInstanceRequest>) -> Self::Future {
        let header = |key: &'static str| {
            req.metadata()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned()
        };
        let failure = {
            let mut state = self.script.lock().unwrap();
            state.headers.push((header("key1"), header("key2")));
            state.reads.pop_front()
        };
        let id = req.into_inner().instance_id;
        let server = self.clone();
        Box::pin(async move {
            if id == "blocked" {
                server.entered.notify_one();
                server.release.notified().await;
            }
            if let Some(code) = failure {
                return Err(Status::new(code, "read failed"));
            }
            let mut response = wire::GetInstanceResponse::default();
            if id == "large" {
                response.exists = true;
                response.orchestration_state = Some(wire::OrchestrationState {
                    instance_id: "a".repeat(2048),
                    ..Default::default()
                });
            }
            Ok(Response::new(response))
        })
    }
}
// Deliver the headers but never the Hello message. Only a new call can succeed.
struct StalledHello;
impl ServerStreamingService<()> for StalledHello {
    type Response = ();
    type ResponseStream = BoxStream<()>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, _: Request<()>) -> Self::Future {
        let stream: Self::ResponseStream = Box::pin(tokio_stream::pending());
        Box::pin(async move { Ok(Response::new(stream)) })
    }
}

impl UnaryService<()> for Sidecar {
    type Response = ();
    type Future = BoxFuture<Response<()>, Status>;
    fn call(&mut self, req: Request<()>) -> Self::Future {
        let mut state = self.script.lock().unwrap();
        state.hellos.push(
            req.metadata()
                .get("grpc-timeout")
                .unwrap()
                .to_str()
                .unwrap()
                .into(),
        );
        let failure = state.hello_error.take();
        Box::pin(async move {
            if let Some(code) = failure {
                return Err(Status::new(code, "handshake failed"));
            }
            Ok(Response::new(()))
        })
    }
}
impl ServerStreamingService<wire::GetWorkItemsRequest> for Sidecar {
    type Response = wire::WorkItem;
    type ResponseStream = BoxStream<wire::WorkItem>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, req: Request<wire::GetWorkItemsRequest>) -> Self::Future {
        use tokio_stream::StreamExt as _;
        let mut state = self.script.lock().unwrap();
        state.stream_peers.push(req.remote_addr().unwrap());
        state.subscriptions += 1;
        if state.subscriptions == 2 {
            self.rotated.notify_one();
        }
        let batch = state.streams.pop_front();
        let disconnected = self.disconnected.clone();
        Box::pin(async move {
            let batch = batch.ok_or_else(|| Status::invalid_argument("unexpected subscription"))?;
            let messages = tokio_stream::iter(batch.messages.into_iter().map(Ok));
            let stream: Self::ResponseStream = if batch.idle {
                struct Silent(Arc<Notify>);
                impl Drop for Silent {
                    fn drop(&mut self) {
                        self.0.notify_one();
                    }
                }
                let silent = Silent(disconnected);
                Box::pin(messages.chain(tokio_stream::pending().map(move |item| {
                    let _keep_alive = &silent;
                    item
                })))
            } else {
                Box::pin(
                    messages.chain(tokio_stream::iter(
                        batch
                            .failure
                            .map(|c| Status::new(c, "stream failed"))
                            .into_iter()
                            .map(Err),
                    )),
                )
            };
            Ok(Response::new(stream))
        })
    }
}
macro_rules! settlement {
    ($input:ty,$output:ty,$kind:literal $(,$responses:ident)?) => {
        impl UnaryService<$input> for Sidecar {
            type Response = $output;
            type Future = BoxFuture<Response<Self::Response>, Status>;
            fn call(&mut self, req: Request<$input>) -> Self::Future {
                let mut state = self.script.lock().unwrap();
                state.settlement_peers.push(req.remote_addr().unwrap());
                $(state.$responses.push(req.get_ref().clone());)?
                state
                    .outcomes
                    .push(($kind, req.into_inner().completion_token));
                let reject = state.reject;
                Box::pin(async move {
                    if reject {
                        return Err(Status::unavailable("outcome uncertain"));
                    }
                    Ok(Response::new(Default::default()))
                })
            }
        }
    };
}
settlement!(
    wire::ActivityResponse,
    wire::CompleteTaskResponse,
    "activity",
    activity_responses
);
settlement!(
    wire::OrchestratorResponse,
    wire::CompleteTaskResponse,
    "complete"
);
settlement!(
    wire::AbandonOrchestrationTaskRequest,
    wire::AbandonOrchestrationTaskResponse,
    "abandon"
);

settlement!(
    wire::AbandonActivityTaskRequest,
    wire::AbandonActivityTaskResponse,
    "cancel"
);

struct Hub {
    sidecar: Sidecar,
    host: String,
    stop: Option<oneshot::Sender<()>>,
    server: Option<std::thread::JoinHandle<()>>,
}
impl Hub {
    fn new(script: Script) -> Self {
        let sidecar = Sidecar {
            script: Arc::new(Mutex::new(script)),
            ..Default::default()
        };
        let service = sidecar.clone();
        let (stop, done) = oneshot::channel();
        let (send, receive) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
                send.send(incoming.local_addr().unwrap().to_string()).unwrap();
                tokio::select! {
                    result = Server::builder().add_service(service).serve_with_incoming(incoming) => result.unwrap(),
                    _ = done => {},
                }
            });
        });
        Self {
            sidecar,
            host: receive.recv().unwrap(),
            stop: Some(stop),
            server: Some(server),
        }
    }
    fn reads(count: usize) -> Self {
        Self::new(Script {
            reads: vec![Code::Unavailable; count].into(),
            ..Default::default()
        })
    }
    fn streams(steps: impl Into<VecDeque<Batch>>) -> Self {
        Self::new(Script {
            streams: steps.into(),
            ..Default::default()
        })
    }
    fn options(&self) -> ChannelOptions {
        let mut plan = ChannelOptions::new(Some(&self.host), false).unwrap();
        plan.metadata.insert("key1", "value1".parse().unwrap());
        plan.metadata.insert("key2", "value2".parse().unwrap());
        plan.client_policy = ClientPolicy::new(1, 0.).unwrap();
        plan
    }
    fn state(&self) -> std::sync::MutexGuard<'_, Script> {
        self.sidecar.script.lock().unwrap()
    }
}
impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.server.take().unwrap().join().unwrap();
    }
}
fn unavailable<T>(result: Result<T>) {
    let Err(error) = result else {
        panic!("expected RPC failure")
    };
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::Unavailable
    );
}

#[test]
fn blocking_endpoint_honors_explicit_tls_and_case_insensitive_prefixes() {
    let defaults = BlockingClient::new(ChannelOptions::new(None, false).unwrap()).unwrap();
    assert_eq!(
        defaults.client().channel().unwrap().options().uri(),
        "http://localhost:4001/"
    );
    for (prefix, tls) in [
        ("", false),
        ("", true),
        ("http://", false),
        ("HTTP://", false),
        ("grpc://", false),
        ("GRPC://", false),
        ("https://", true),
        ("HTTPS://", true),
        ("grpcs://", true),
        ("GRPCS://", true),
    ] {
        let host = format!("{prefix}myserver.com:1234");
        let mut plan =
            ChannelOptions::new(Some(&host), if prefix.is_empty() { tls } else { !tls }).unwrap();
        plan.client_policy = ClientPolicy::new(7, 30.).unwrap();
        plan.max_receive = Some(1234);
        let client = BlockingClient::new(plan).unwrap();
        let channel = client.client().channel().unwrap();
        let scheme = if tls { "https" } else { "http" };
        assert_eq!(
            channel.options().uri(),
            format!("{scheme}://myserver.com:1234/")
        );
        assert_eq!(channel.options().client_policy.threshold(), 7);
        assert_eq!(channel.options().max_receive, Some(1234));
    }
}

#[tokio::test]
async fn async_endpoint_uses_the_selected_protocol_and_default_authority() {
    let defaults = AsyncClient::new(ChannelOptions::new(None, false).unwrap());
    assert!(defaults.current().is_none());
    let channel = defaults.channel().unwrap();
    assert_eq!(channel.options().uri(), "http://localhost:4001/");
    assert!(channel.options().metadata.is_empty());
    assert!(defaults.owns_channel());
    for (prefix, tls) in [
        ("", false),
        ("", true),
        ("http://", false),
        ("grpc://", false),
        ("https://", true),
        ("grpcs://", true),
    ] {
        let host = format!("{prefix}myserver.com:1234");
        let client = AsyncClient::new(
            ChannelOptions::new(Some(&host), if prefix.is_empty() { tls } else { !tls }).unwrap(),
        );
        let channel = client.channel().unwrap();
        let scheme = if tls { "https" } else { "http" };
        assert_eq!(
            channel.options().uri(),
            format!("{scheme}://myserver.com:1234/")
        );
        assert!(channel.options().metadata.is_empty());
    }
}

#[test]
fn deferred_client_can_be_created_outside_the_runtime_and_closed_after_first_read() {
    let hub = Hub::reads(0);
    let client = AsyncClient::new(hub.options());
    assert!(client.current().is_none());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert!(client.get_instance("abc").await.unwrap().is_none());
        let first = client.current().unwrap();
        assert_eq!(hub.state().headers, [("value1".into(), "value2".into())]);
        client.close();
        assert!(first.upgrade().is_none());
    });
}

#[test]
fn read_retry_configuration_drives_real_unavailable_retries() {
    let error = ReadRetry::new(2, 1e-15, 1e-15).unwrap_err();
    assert!(error.to_string().contains("rounds to zero"));
    let hub = Hub::reads(4);
    let mut plan = hub.options();
    plan.retry = Some(ReadRetry::new(5, 0.001, 0.002).unwrap());
    let options = plan.grpc_options();
    assert_eq!(options["grpc.enable_retries"], 1);
    let config: serde_json::Value =
        serde_json::from_str(options["grpc.service_config"].as_str().unwrap()).unwrap();
    let policy = &config["methodConfig"][0]["retryPolicy"];
    assert_eq!(policy["maxAttempts"], 5);
    assert_eq!(
        policy["retryableStatusCodes"],
        serde_json::json!(["UNAVAILABLE"])
    );
    let client = BlockingClient::new(plan).unwrap();
    assert!(client.get_instance("abc").unwrap().is_none());
    assert_eq!(hub.state().headers.len(), 5);
    assert_eq!(client.client().retired_count(), 0);
}

#[test]
fn scoped_client_returns_itself_propagates_errors_and_closes_only_once() {
    let hub = Hub::reads(0);
    let client = BlockingClient::new(hub.options()).unwrap();
    let first = client.client().current().unwrap();
    let outcome: Result<()> = client.scope(|entered| {
        assert!(std::ptr::eq(entered, &client));
        assert!(!entered.client().is_closed());
        assert!(entered.client().owns_channel());
        assert!(entered.get_instance("abc")?.is_none());
        bail!("boom")
    });
    assert_eq!(outcome.unwrap_err().to_string(), "boom");
    assert!(client.client().is_closed());
    assert!(first.upgrade().is_none());
    client.close();
    assert!(client.client().current().is_none());
    let other = BlockingClient::new(hub.options()).unwrap();
    let live = other.client().current().unwrap();
    other.scope(|entered| assert!(std::ptr::eq(entered, &other)));
    assert!(other.client().is_closed());
    assert!(live.upgrade().is_none());
    other.close();
}

#[test]
fn blocking_recovery_retains_metadata_and_limits_then_drains_every_generation() {
    for count in [1, 2] {
        let hub = Hub::reads(count);
        let mut plan = hub.options();
        plan.max_receive = Some(1234);
        let client = BlockingClient::new(plan).unwrap();
        let mut retired = vec![];
        client.scope(|entered| {
            for i in 0..count {
                let channel = entered.client().channel().unwrap();
                let before = Arc::downgrade(&channel);
                unavailable(entered.get_instance("abc"));
                let after = entered.client().channel().unwrap();
                assert!(!Arc::ptr_eq(&channel, &after));
                assert!(Arc::ptr_eq(channel.options(), after.options()));
                assert_eq!(entered.client().retired_count(), i + 1);
                retired.push(before);
            }
            let active = entered.client().current().unwrap();
            assert!(entered.get_instance("abc").unwrap().is_none());
            assert!(entered.get_instance("large").is_err());
            assert!(retired.iter().all(|old| old.upgrade().is_some()));
            retired.push(active);
        });
        assert_eq!(client.client().retired_count(), 0);
        assert!(client.client().is_closed());
        assert!(retired.iter().all(|old| old.upgrade().is_none()));
        assert_eq!(
            hub.state().headers,
            vec![("value1".into(), "value2".into()); count + 2]
        );
    }
}

#[tokio::test]
async fn async_replacement_preserves_interception_and_send_limits_and_closes_retired_channel() {
    let hub = Hub::reads(1);
    let mut plan = hub.options();
    plan.max_send = Some(4321);
    let client = AsyncClient::new(plan);
    let before = client.channel().unwrap();
    unavailable(client.get_instance("abc").await);
    let after = client.channel().unwrap();
    assert!(!Arc::ptr_eq(&before, &after));
    assert!(Arc::ptr_eq(before.options(), after.options()));
    assert_eq!(after.options().max_send, Some(4321));
    assert!(client.get_instance("abc").await.unwrap().is_none());
    assert!(client.get_instance(&"x".repeat(5000)).await.is_err());
    assert_eq!(
        hub.state().headers,
        vec![("value1".into(), "value2".into()); 2]
    );
    let old = Arc::downgrade(&before);
    let active = Arc::downgrade(&after);
    drop((before, after));
    assert!(old.upgrade().is_some());
    assert_eq!(client.retired_count(), 1);
    client.close();
    assert!(old.upgrade().is_none() && active.upgrade().is_none());
    assert_eq!(client.retired_count(), 0);
}

#[tokio::test]
async fn closing_during_a_failed_read_cannot_reopen_the_client() {
    let hub = Hub::reads(1);
    let client = Arc::new(AsyncClient::new(hub.options()));
    let first = Arc::downgrade(&client.channel().unwrap());
    let task = tokio::spawn({
        let client = client.clone();
        async move { client.get_instance("blocked").await }
    });
    tokio::time::timeout(Duration::from_secs(5), hub.sidecar.entered.notified())
        .await
        .unwrap();
    client.close();
    hub.sidecar.release.notify_one();
    unavailable(task.await.unwrap());
    assert!(client.current().is_none());
    assert!(client.channel().is_err());
    assert!(first.upgrade().is_none());
    assert_eq!(client.retired_count(), 0);
    assert_eq!(hub.state().headers.len(), 1);
}

#[test]
fn blocking_borrowed_channel_survives_transport_failures_and_scope_exit() {
    let hub = Hub::reads(2);
    let owner = BlockingClient::new(hub.options()).unwrap();
    let original = owner.client().channel().unwrap();
    let borrowed = BlockingClient::borrowed(original.clone()).unwrap();
    borrowed.scope(|client| {
        assert!(!client.client().owns_channel());
        for _ in 0..2 {
            unavailable(client.get_instance("abc"));
            assert!(Arc::ptr_eq(&original, &client.client().channel().unwrap()));
        }
    });
    assert!(!borrowed.client().is_closed());
    assert_eq!(borrowed.client().retired_count(), 0);
    assert!(owner.get_instance("abc").unwrap().is_none());
}

#[tokio::test]
async fn async_borrowed_channel_survives_transport_failures_and_close() {
    let hub = Hub::reads(2);
    let owner = AsyncClient::new(hub.options());
    let original = owner.channel().unwrap();
    let borrowed = AsyncClient::borrowed(original.clone());
    for _ in 0..2 {
        unavailable(borrowed.get_instance("abc").await);
        assert!(Arc::ptr_eq(&original, &borrowed.channel().unwrap()));
    }
    borrowed.close();
    assert!(!borrowed.is_closed());
    assert_eq!(borrowed.retired_count(), 0);
    assert!(owner.get_instance("abc").await.unwrap().is_none());
}

fn subscription() -> wire::GetWorkItemsRequest {
    wire::GetWorkItemsRequest {
        max_concurrent_activity_work_items: 1,
        max_concurrent_orchestration_work_items: 1,
        ..Default::default()
    }
}
fn owned(hub: &Hub, threshold: i32) -> Worker {
    let mut options = hub.options();
    options.worker_policy = WorkerPolicy::new(12.5, 5., threshold, 1.5, 9.).unwrap();
    Worker::owned(options, subscription()).unwrap()
}

#[tokio::test]
async fn hello_deadline_and_backoff_apply_without_replacing_a_healthy_channel() {
    let hub = Hub::new(Script {
        stall_first_body: true,
        streams: [items(vec![activity(1)])].into(),
        ..Default::default()
    });
    let mut options = hub.options();
    options.worker_policy = WorkerPolicy::new(1., 5., 9, 1.5, 9.).unwrap();
    let mut worker = Worker::owned(options, subscription()).unwrap();
    let lease = tokio::time::timeout(Duration::from_secs(10), worker.next_with(|| 0.25, no_wait))
        .await
        .expect("stalled Hello prevented recovery")
        .unwrap();
    assert_eq!(hub.state().subscriptions, 1);
    drop(lease);
    for failure in [Code::Unknown, Code::Unavailable] {
        let hub = Hub::new(Script {
            hello_error: Some(failure),
            streams: [items(vec![activity(1)])].into(),
            ..Default::default()
        });
        let threshold = if failure == Code::Unknown { 1 } else { 9 };
        let mut worker = owned(&hub, threshold);
        assert_eq!(worker.policy().threshold(), threshold as u32);
        let first = worker.channel().clone();
        let mut waits = vec![];
        let lease = worker
            .next_with(
                || 0.25,
                |delay| {
                    waits.push(delay);
                    std::future::ready(())
                },
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, worker.channel()));
        assert_eq!(waits, [Duration::from_millis(750)]);
        assert_eq!(worker.policy().base(), Duration::from_millis(1500));
        assert_eq!(worker.policy().cap(), Duration::from_secs(9));
        assert_eq!(hub.state().hellos, ["12500000u", "12500000u"]);
        assert_eq!(hub.state().subscriptions, 1);
        drop(lease);
        let channel = Arc::downgrade(&first);
        drop((first, worker));
        assert!(channel.upgrade().is_none());
    }
}

#[tokio::test]
async fn two_transport_errors_replace_an_owned_channel_only_at_threshold() {
    let hub = Hub::streams([
        error(Code::Unavailable),
        error(Code::Unavailable),
        items(vec![activity(1)]),
    ]);
    let mut worker = owned(&hub, 2);
    let original = Arc::downgrade(worker.channel());
    unavailable(worker.receive().await);
    assert!(Arc::ptr_eq(&original.upgrade().unwrap(), worker.channel()));
    unavailable(worker.receive().await);
    assert!(original.upgrade().is_none());
    let replacement = Arc::downgrade(worker.channel());
    let lease = worker.receive().await.unwrap().unwrap();
    assert!(Arc::ptr_eq(lease.channel(), worker.channel()));
    {
        let state = hub.state();
        assert_eq!(state.subscriptions, 3);
        assert_eq!(state.stream_peers[0], state.stream_peers[1]);
        assert_ne!(state.stream_peers[1], state.stream_peers[2]);
    }
    drop((worker, lease));
    assert!(replacement.upgrade().is_none());
}

#[tokio::test]
async fn health_and_activity_messages_break_the_transport_failure_streak() {
    for health in [true, false] {
        let message = if health {
            wire::WorkItem {
                request: Some(Work::HealthPing(Default::default())),
                ..Default::default()
            }
        } else {
            activity(1)
        };
        let hub = Hub::streams([
            error(Code::Unavailable),
            Batch {
                messages: vec![message],
                failure: Some(Code::Unavailable),
                idle: false,
            },
            items(vec![activity(2)]),
        ]);
        let mut worker = owned(&hub, 2);
        let original = worker.channel().clone();
        unavailable(worker.receive().await);
        let mut submitted = 0;
        if !health {
            let lease = worker.receive().await.unwrap().unwrap();
            lease.activity(|_| Ok(None)).await.unwrap();
            submitted += 1;
        }
        unavailable(worker.receive().await);
        assert_eq!(submitted, usize::from(!health));
        assert_eq!(hub.state().outcomes.len(), submitted);
        assert!(Arc::ptr_eq(&original, worker.channel()));
        let delivery = worker.receive().await.unwrap().unwrap();
        assert_eq!(delivery.item().completion_token, "token-2");
        assert!(Arc::ptr_eq(&original, worker.channel()));
    }
}

#[tokio::test]
async fn peer_cancellation_and_transport_failure_reconnect_without_replacing_borrowed_channel() {
    for code in [Code::Cancelled, Code::Unavailable] {
        let hub = Hub::streams([error(code), items(vec![activity(1)])]);
        let mut options = hub.options();
        options.worker_policy = WorkerPolicy::new(12.5, 5., 1, 1., 30.).unwrap();
        let original = Connection::open(Arc::new(options)).unwrap();
        let mut worker = Worker::borrowed(original.clone(), subscription());
        assert!(!worker.owns_channel());
        let delivery = worker.next_with(|| 0., no_wait).await.unwrap();
        assert_eq!(hub.state().subscriptions, 2);
        assert!(Arc::ptr_eq(&original, delivery.channel()));
        assert!(Arc::ptr_eq(&original, worker.channel()));
        drop((worker, delivery));
        assert!(
            AsyncClient::borrowed(original)
                .get_instance("abc")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn clean_stream_end_replaces_owned_channel_and_keeps_inflight_activity_alive() {
    let empty = Hub::streams([Batch::default(), items(vec![activity(1)])]);
    let mut listener = owned(&empty, 2);
    let original = Arc::downgrade(listener.channel());
    assert!(listener.receive().await.unwrap().is_none());
    assert!(original.upgrade().is_none());
    let replacement = Arc::downgrade(listener.channel());
    let delivery = listener.receive().await.unwrap().unwrap();
    assert!(Arc::ptr_eq(listener.channel(), delivery.channel()));
    drop((delivery, listener));
    assert!(replacement.upgrade().is_none());
    assert_eq!(empty.state().subscriptions, 2);

    for fail in [false, true] {
        let hub = Hub::streams([items(vec![activity(1)]), items(vec![activity(2)])]);
        let mut worker = owned(&hub, 2);
        let old = Arc::downgrade(worker.channel());
        let first = worker.receive().await.unwrap().unwrap();
        assert!(worker.receive().await.unwrap().is_none());
        assert!(!Arc::ptr_eq(first.channel(), worker.channel()));
        let second = worker.receive().await.unwrap().unwrap();
        let new = Arc::downgrade(worker.channel());
        assert!(Arc::ptr_eq(second.channel(), worker.channel()));
        drop((worker, second));
        assert!(new.upgrade().is_none());
        assert!(old.upgrade().is_some());
        let result = first
            .activity(|req| {
                assert_eq!(req.task_id, 1);
                assert!(old.upgrade().is_some());
                if fail {
                    bail!("boom");
                }
                Ok(Some("42".into()))
            })
            .await;
        result.unwrap();
        let state = hub.state();
        assert_eq!(state.outcomes, [("activity", "token-1".into())]);
        let response = &state.activity_responses[0];
        assert_eq!(
            response
                .failure_details
                .as_ref()
                .map(|f| f.error_message.as_str()),
            fail.then_some("boom")
        );
        assert_eq!(response.result.as_deref(), (!fail).then_some("42"));
        assert!(old.upgrade().is_none());
    }
}

#[tokio::test]
async fn graceful_reset_preserves_external_channel_for_deferred_settlement() {
    let hub = Hub::streams([items(vec![activity(1)]), items(vec![activity(2)])]);
    let original = Connection::open(Arc::new(hub.options())).unwrap();
    let mut worker = Worker::borrowed(original.clone(), subscription());
    let first = worker.receive().await.unwrap().unwrap();
    assert!(worker.receive().await.unwrap().is_none());
    let next = worker.receive().await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&original, first.channel()));
    assert!(Arc::ptr_eq(&original, next.channel()));
    drop((next, worker));
    first.activity(|_| Ok(None)).await.unwrap();
    assert_eq!(hub.state().outcomes, [("activity", "token-1".into())]);
    assert!(
        AsyncClient::borrowed(original)
            .get_instance("abc")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn uncertain_settlement_invalidates_only_the_stream_that_issued_the_lease() {
    for abandon in [true, false] {
        let hub = Hub::streams([
            items(vec![orchestration()]),
            items(vec![activity(2), activity(3)]),
        ]);
        hub.state().reject = true;
        let original = Connection::open(Arc::new(hub.options())).unwrap();
        let mut worker = Worker::borrowed(original.clone(), subscription());
        let old = worker.receive().await.unwrap().unwrap();
        let reset = old.reset_signal();
        assert!(worker.receive().await.unwrap().is_none());
        let current = worker.receive().await.unwrap().unwrap();
        let current_reset = current.reset_signal();
        if abandon {
            unavailable(old.abandon_orchestration().await);
        } else {
            unavailable(old.complete_orchestration(Default::default()).await);
        }
        assert!(*reset.borrow());
        assert!(!*current_reset.borrow());
        let op = if abandon { "abandon" } else { "complete" };
        assert_eq!(hub.state().outcomes, [(op, "original-token".into())]);
        let next = worker.receive().await.unwrap().unwrap();
        assert_eq!(next.item().completion_token, "token-3");
        assert_eq!(hub.state().subscriptions, 2);
        assert!(Arc::ptr_eq(&original, worker.channel()));
        drop((worker, current, next));
        assert!(
            AsyncClient::borrowed(original)
                .get_instance("abc")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn failed_completion_interrupts_an_already_waiting_receive() {
    let hub = Hub::streams([
        Batch {
            messages: vec![orchestration()],
            idle: true,
            ..Default::default()
        },
        items(vec![activity(2)]),
    ]);
    hub.state().reject = true;
    let original = Connection::open(Arc::new(hub.options())).unwrap();
    let mut worker = Worker::borrowed(original, subscription());
    let delivery = worker.receive().await.unwrap().unwrap();
    let reset = delivery.reset_signal();
    let received = tokio::time::timeout(Duration::from_secs(5), async {
        let (next, result) = tokio::join!(
            worker.next_with(|| 0., no_wait),
            delivery.complete_orchestration(Default::default())
        );
        unavailable(result);
        next.unwrap()
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), hub.sidecar.disconnected.notified())
        .await
        .unwrap();
    assert!(*reset.borrow());
    assert_eq!(received.item().completion_token, "token-2");
    assert_eq!(hub.state().subscriptions, 2);
    assert_eq!(
        hub.state().outcomes,
        [("complete", "original-token".into())]
    );
}

fn no_wait(_: Duration) -> std::future::Ready<()> {
    std::future::ready(())
}

#[test]
fn immediate_repeated_failure_respects_the_recreation_cooldown() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let hub = Hub::reads(3);
    let mut options = hub.options();
    options.client_policy = ClientPolicy::new(1, 30.).unwrap();
    let seconds = Arc::new(AtomicU64::new(100));
    let now = seconds.clone();
    let base = std::time::Instant::now();
    let client = BlockingClient::with_clock(options, move || {
        base + Duration::from_secs(now.load(Ordering::Relaxed))
    })
    .unwrap();
    let first = client.client().channel().unwrap();
    unavailable(client.get_instance("abc"));
    let second = client.client().channel().unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    seconds.store(101, Ordering::Relaxed);
    unavailable(client.get_instance("abc"));
    assert!(Arc::ptr_eq(&second, &client.client().channel().unwrap()));
    seconds.store(131, Ordering::Relaxed);
    unavailable(client.get_instance("abc"));
    assert!(!Arc::ptr_eq(&second, &client.client().channel().unwrap()));
    assert_eq!(client.client().retired_count(), 2);
    assert_eq!(hub.state().headers.len(), 3);
}

#[tokio::test]
async fn silent_stream_is_cancelled_and_replaced_after_the_configured_idle_deadline() {
    let hub = Hub::streams([
        Batch {
            idle: true,
            ..Default::default()
        },
        items(vec![activity(2)]),
    ]);
    let mut options = hub.options();
    options.worker_policy = WorkerPolicy::new(12.5, 0.5, 1, 1., 30.).unwrap();
    let mut worker = Worker::owned(options, subscription()).unwrap();
    let old = Arc::downgrade(worker.channel());
    let mut waits = vec![];
    let delivery = tokio::time::timeout(
        Duration::from_secs(5),
        worker.next_with(
            || 0.125,
            |delay| {
                waits.push(delay);
                no_wait(delay)
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), hub.sidecar.disconnected.notified())
        .await
        .unwrap();
    assert_eq!(waits, [Duration::from_millis(250)]);
    assert_eq!(worker.policy().base(), Duration::from_secs(1));
    assert_eq!(worker.policy().cap(), Duration::from_secs(30));
    assert!(old.upgrade().is_none());
    assert!(Arc::ptr_eq(worker.channel(), delivery.channel()));
    let new = Arc::downgrade(worker.channel());
    assert_eq!(hub.state().subscriptions, 2);
    drop((delivery, worker));
    assert!(new.upgrade().is_none());
}

#[tokio::test]
async fn shutdown_drains_the_retired_channel_before_closing_its_runtime() {
    use durabletask::{client_lifecycle::ActivityRunner, worker_drain::WorkerExit};
    for reject_second in [false, true] {
        let hub = Hub::streams([
            items(vec![activity(1), activity(2)]),
            Batch {
                idle: true,
                ..Default::default()
            },
        ]);
        let mut runner = ActivityRunner::new(hub.options(), "test_activity").unwrap();
        let started = Arc::new(Notify::new());
        let started_first = started.clone();
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let handle = runner
            .start(move |request| {
                if request.task_id == 1 {
                    started_first.notify_one();
                    wait.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                } else if reject_second {
                    bail!("handler failed");
                }
                Ok(Some(request.task_id.to_string()))
            })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            started.notified().await;
            hub.sidecar.rotated.notified().await;
        })
        .await
        .unwrap();
        handle.stop();
        assert!(hub.state().outcomes.is_empty());
        release.send(()).unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(5), handle.wait())
            .await
            .unwrap();
        assert_eq!(outcome, WorkerExit::Drained);
        runner.join().unwrap();
        assert_eq!(
            hub.state().activity_responses[1].failure_details.is_some(),
            reject_second
        );
        assert_eq!(
            hub.state().outcomes,
            [
                ("activity", "token-1".into()),
                ("activity", "token-2".into())
            ]
        );
        let state = hub.state();
        assert_eq!(state.subscriptions, 2);
        assert_ne!(state.stream_peers[0], state.stream_peers[1]);
        assert_eq!(state.settlement_peers, [state.stream_peers[0]; 2]);
    }
}

#[tokio::test]
async fn restarting_activity_runner_replaces_the_pool_and_clears_the_stop_request() {
    use durabletask::{client_lifecycle::ActivityRunner, worker_drain::WorkerExit};
    let hub = Hub::streams([
        Batch {
            messages: vec![activity(1)],
            idle: true,
            ..Default::default()
        },
        Batch {
            messages: vec![activity(2)],
            idle: true,
            ..Default::default()
        },
    ]);
    let mut runner = ActivityRunner::new(hub.options(), "test_activity").unwrap();
    let mut threads = vec![];
    for id in 1..=2 {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = runner
            .start(move |req| {
                tx.send((
                    req.task_id,
                    std::thread::current().id(),
                    tokio::runtime::Handle::current(),
                ))
                .unwrap();
                Ok(None)
            })
            .unwrap();
        let (received, thread, old) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, id);
        threads.push(thread);
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        runner.join().unwrap();
        assert!(old.spawn(async {}).await.unwrap_err().is_cancelled());
    }
    assert_ne!(threads[0], threads[1]);
    assert_eq!(
        hub.state().outcomes,
        [
            ("activity", "token-1".into()),
            ("activity", "token-2".into())
        ]
    );
}

#[tokio::test]
async fn application_failure_settles_once_without_reset_and_cancellation_abandons() {
    let hub = Hub::streams([items(vec![activity(1), activity(2), activity(3)])]);
    let mut worker = owned(&hub, 2);
    let first = worker.receive().await.unwrap().unwrap();
    let reset = first.reset_signal();
    first.activity(|_| bail!("bad input")).await.unwrap();
    worker
        .receive()
        .await
        .unwrap()
        .unwrap()
        .abandon_activity()
        .await
        .unwrap();
    worker
        .receive()
        .await
        .unwrap()
        .unwrap()
        .activity(|_| Ok(Some("ok".into())))
        .await
        .unwrap();
    assert!(!*reset.borrow());
    let state = hub.state();
    assert_eq!(state.subscriptions, 1);
    assert_eq!(
        state.outcomes,
        [
            ("activity", "token-1".into()),
            ("cancel", "token-2".into()),
            ("activity", "token-3".into())
        ]
    );
    let failed = &state.activity_responses[0];
    assert_eq!(failed.task_id, 1);
    assert!(failed.result.is_none());
    assert_eq!(
        failed.failure_details.as_ref().unwrap().error_message,
        "bad input"
    );
}
