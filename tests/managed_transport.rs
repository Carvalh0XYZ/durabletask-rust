//! Managed scheduler calls against a loopback-only gRPC service.
use durabletask::{
    ClientError, PurgeResult,
    connection_options::ConnectionOptions,
    managed_options::RpcRole,
    managed_transport::{BlockingTransport, InstanceRead, ManagedTransport, retry_service_config},
    resilience::ClientPolicy,
    resource_id::AsyncCredential,
    wire::*,
};
use prost::Message;
use serde_json::json;
use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::{sync::Notify, task::JoinSet};
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http, tokio_stream},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Server, server::TcpIncoming},
};

const MIB: usize = 1 << 20;
const LOST: &str = "event accepted but acknowledgement failed";
type Options = ConnectionOptions<AsyncCredential>;

#[derive(Debug)]
struct Call {
    method: String,
    peer: SocketAddr,
    hub: String,
    workers: Vec<String>,
    agent: String,
    tag: Option<String>,
}
#[derive(Default)]
struct Script {
    leases: Option<recover::Scheduler>,
    calls: Vec<Call>,
    output: Option<String>,
    delivery: Option<WorkItem>,
    hold_hello: bool,
    starts: Vec<CreateInstanceRequest>,
    completions: Vec<OrchestratorResponse>,
    released: Vec<String>,
    hello_failures: usize,
    deny: bool,
    read_failures: usize,
    events: Vec<RaiseEventRequest>,
    purges: Vec<PurgeInstancesRequest>,
    history: Vec<HistoryChunk>,
    reject_history: bool,
    history_trailer: Option<Status>,
    intake_trailer: Option<Status>,
}
#[derive(Clone, Default)]
struct Sidecar {
    script: Arc<Mutex<Script>>,
    started: Arc<Notify>,
    release: Arc<Notify>,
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
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            let method = request.uri().path().rsplit('/').next().unwrap().to_owned();
            let meta = request.headers();
            let peer = request
                .extensions()
                .get::<tonic::transport::server::TcpConnectInfo>()
                .unwrap()
                .remote_addr()
                .unwrap();
            service.script.lock().unwrap().calls.push(Call {
                method: method.clone(),
                peer,
                hub: meta["taskhub"].to_str().unwrap().into(),
                workers: meta
                    .get_all("workerid")
                    .iter()
                    .map(|v| v.to_str().unwrap().to_owned())
                    .collect(),
                tag: meta.get("x-tag").map(|v| v.to_str().unwrap().to_owned()),
                agent: meta["x-user-agent"].to_str().unwrap().into(),
            });
            macro_rules! rpc {
                ($kind:ident,$input:ty,$output:ty) => {{
                    let codec = tonic_prost::ProstCodec::<$output, $input>::new();
                    Grpc::new(codec)
                        .max_decoding_message_size(8 * MIB)
                        .max_encoding_message_size(8 * MIB)
                        .$kind(service, request)
                        .await
                }};
            }
            Ok(match method.as_str() {
                "StartInstance" => rpc!(unary, CreateInstanceRequest, CreateInstanceResponse),
                "CompleteOrchestratorTask" => {
                    rpc!(unary, OrchestratorResponse, CompleteTaskResponse)
                }
                "AbandonTaskOrchestratorWorkItem" => rpc!(
                    unary,
                    AbandonOrchestrationTaskRequest,
                    AbandonOrchestrationTaskResponse
                ),
                "CompleteActivityTask" => rpc!(unary, ActivityResponse, CompleteTaskResponse),
                "AbandonTaskActivityWorkItem" => rpc!(
                    unary,
                    AbandonActivityTaskRequest,
                    AbandonActivityTaskResponse
                ),
                "Hello" => rpc!(unary, (), ()),
                "GetInstance" | "WaitForInstanceStart" | "WaitForInstanceCompletion" => {
                    rpc!(unary, GetInstanceRequest, GetInstanceResponse)
                }
                "RaiseEvent" => rpc!(unary, RaiseEventRequest, RaiseEventResponse),
                "PurgeInstances" => rpc!(unary, PurgeInstancesRequest, PurgeInstancesResponse),
                "StreamInstanceHistory" => {
                    rpc!(server_streaming, StreamInstanceHistoryRequest, HistoryChunk)
                }
                "GetWorkItems" => rpc!(server_streaming, GetWorkItemsRequest, WorkItem),
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}
macro_rules! unary {
    ($input:ty,$output:ty,|$server:ident,$req:pat_param| $body:block) => {
        impl UnaryService<$input> for Sidecar {
            type Response = $output;
            type Future = BoxFuture<Response<$output>, Status>;
            fn call(&mut self, message: Request<$input>) -> Self::Future {
                let $server = self.clone();
                Box::pin(async move {
                    let $req = message.into_inner();
                    $body
                })
            }
        }
    };
}
unary!(CreateInstanceRequest, CreateInstanceResponse, |s, req| {
    if let Some(scheduler) = s.script.lock().unwrap().leases.as_mut() {
        return scheduler.start(req);
    }
    let instance_id = req.instance_id.clone();
    s.script.lock().unwrap().starts.push(req);
    Ok(Response::new(CreateInstanceResponse { instance_id }))
});
unary!(
    AbandonOrchestrationTaskRequest,
    AbandonOrchestrationTaskResponse,
    |s, req| {
        s.script.lock().unwrap().released.push(req.completion_token);
        Ok(Response::new(Default::default()))
    }
);
unary!(OrchestratorResponse, CompleteTaskResponse, |s, req| {
    if let Some(scheduler) = s.script.lock().unwrap().leases.as_mut() {
        return scheduler.turn(req);
    }
    s.script.lock().unwrap().completions.push(req);
    Ok(Response::new(CompleteTaskResponse::default()))
});
unary!((), (), |s, ()| {
    let hold = s.script.lock().unwrap().hold_hello;
    if hold {
        s.started.notify_one();
        s.release.notified().await;
    }
    let mut script = s.script.lock().unwrap();
    if script.deny {
        return Err(Status::permission_denied("forbidden"));
    }
    if script.hello_failures > 0 {
        script.hello_failures -= 1;
        return Err(Status::unavailable("handshake"));
    }
    Ok(Response::new(()))
});
unary!(RaiseEventRequest, RaiseEventResponse, |s, req| {
    let mut script = s.script.lock().unwrap();
    let result = match req.name.as_str() {
        "ok" => Ok(Response::new(RaiseEventResponse::default())),
        "invalid" => Err(Status::invalid_argument("application error")),
        _ => Err(Status::unavailable(LOST)),
    };
    script.events.push(req);
    result
});
unary!(PurgeInstancesRequest, PurgeInstancesResponse, |s, req| {
    s.script.lock().unwrap().purges.push(req);
    Ok(Response::new(PurgeInstancesResponse {
        deleted_instance_count: 3,
        is_complete: None,
    }))
});
unary!(GetInstanceRequest, GetInstanceResponse, |s, req| {
    {
        let mut script = s.script.lock().unwrap();
        if let Some(scheduler) = script.leases.as_mut() {
            return scheduler.read(req);
        }
        if script.read_failures > 0 {
            script.read_failures -= 1;
            return Err(Status::unavailable("temporary read failure"));
        }
    }
    if req.get_inputs_and_outputs
        && let Some(output) = s.script.lock().unwrap().output.clone()
    {
        return Ok(Response::new(GetInstanceResponse {
            exists: true,
            orchestration_state: Some(OrchestrationState {
                instance_id: req.instance_id,
                name: "orchestrator".into(),
                orchestration_status: i32::from(OrchestrationStatus::Completed),
                output: Some(output),
                ..Default::default()
            }),
        }));
    }
    match req.instance_id.as_str() {
        "deadline" => return Err(Status::deadline_exceeded("server deadline")),
        "block" => {
            s.started.notify_one();
            s.release.notified().await;
        }
        "instance" => return Ok(Response::new(GetInstanceResponse::default())),
        _ => {}
    }
    Ok(Response::new(GetInstanceResponse {
        exists: true,
        orchestration_state: Some(OrchestrationState {
            instance_id: req.instance_id,
            input: req.get_inputs_and_outputs.then(|| "x".repeat(5 * MIB)),
            ..Default::default()
        }),
    }))
});
impl ServerStreamingService<StreamInstanceHistoryRequest> for Sidecar {
    type Response = HistoryChunk;
    type ResponseStream = tokio_stream::Iter<std::vec::IntoIter<Result<HistoryChunk, Status>>>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, _: Request<StreamInstanceHistoryRequest>) -> Self::Future {
        let s = self.clone();
        Box::pin(async move {
            let mut script = s.script.lock().unwrap();
            if script.reject_history {
                return Err(Status::unavailable("stream unavailable"));
            }
            let mut chunks = script.history.drain(..).map(Ok).collect::<Vec<_>>();
            // Tonic encodes a terminal status (including Code::Ok) as HTTP/2 trailers.
            if let Some(status) = script.history_trailer.take() {
                chunks.push(Err(status));
            }
            Ok(Response::new(tokio_stream::iter(chunks)))
        })
    }
}
impl ServerStreamingService<GetWorkItemsRequest> for Sidecar {
    type Response = WorkItem;
    type ResponseStream =
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<WorkItem, Status>> + Send>>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, _: Request<GetWorkItemsRequest>) -> Self::Future {
        if self.script.lock().unwrap().leases.is_some() {
            let stream: Self::ResponseStream = Box::pin(recover::Intake::new(self.clone()));
            return Box::pin(async move { Ok(Response::new(stream)) });
        }
        let mut script = self.script.lock().unwrap();
        let stream: Self::ResponseStream = match script.delivery.take() {
            Some(item) if script.intake_trailer.is_some() => Box::pin(tokio_stream::iter([
                Ok(item),
                Err(script.intake_trailer.take().unwrap()),
            ])),
            Some(item) => Box::pin(tokio_stream::iter([Ok(item)])),
            None => Box::pin(tokio_stream::pending()),
        };
        Box::pin(async move { Ok(Response::new(stream)) })
    }
}
struct Fixture {
    service: Sidecar,
    endpoint: String,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}
impl Fixture {
    fn new() -> Self {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let endpoint = format!("http://{}", incoming.local_addr().unwrap());
        let service = Sidecar::default();
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(service.clone())
                .serve_with_incoming(incoming),
        );
        Self {
            service,
            endpoint,
            _server: server,
        }
    }
    fn options(&self) -> Options {
        Options::parse(
            &format!(
                "Endpoint={};TaskHub=default;Authentication=None",
                self.endpoint
            ),
            None,
        )
        .unwrap()
    }
    fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.service.script.lock().unwrap()
    }
    async fn client(&self, threshold: i32) -> ManagedTransport {
        let mut options = self.options();
        options.limits.recovery = ClientPolicy::new(threshold, 3600.).unwrap();
        open(options, RpcRole::Client).await.unwrap()
    }
}
async fn open(options: Options, role: RpcRole) -> anyhow::Result<ManagedTransport> {
    ManagedTransport::connect(options, role, None, |_| panic!("anonymous"), Arc::new(|| 0)).await
}
fn status(error: &anyhow::Error) -> &Status {
    error.downcast_ref().unwrap()
}

#[tokio::test]
async fn hello_retries_only_transient_client_failures() {
    let f = Fixture::new();
    f.script().hello_failures = 3;
    let client = open(f.options(), RpcRole::Client).await.unwrap();
    assert_eq!(f.script().calls.len(), 4);
    assert_eq!(f.script().calls[3].hub, "default");
    drop(client);
    f.script().calls.clear();
    f.script().hello_failures = 10;
    let error = open(f.options(), RpcRole::Client).await.err().unwrap();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert_eq!(f.script().calls.len(), 5);
    f.script().calls.clear();
    f.script().deny = true;
    let error = open(f.options(), RpcRole::Client).await.err().unwrap();
    assert_eq!(status(&error).code(), Code::PermissionDenied);
    assert!(error.to_string().contains("Hello"));
    assert!(error.to_string().contains("PermissionDenied"));
    assert_eq!(f.script().calls.len(), 1);
}
#[tokio::test]
async fn worker_handshake_has_no_client_retry() {
    let f = Fixture::new();
    f.script().hello_failures = 3;
    let mut options = f.options();
    options.worker_id = "worker-1".into();
    let error = open(options, RpcRole::Worker).await.err().unwrap();
    assert_eq!(status(&error).code(), Code::Unavailable);
    let script = f.script();
    assert_eq!(script.calls.len(), 1);
    assert_eq!(script.calls[0].workers, ["worker-1"]);
}
#[tokio::test]
async fn worker_stream_uses_its_own_stable_identity() {
    for id in ["worker-id", ""] {
        let f = Fixture::new();
        let options = || {
            let mut opts = f.options();
            opts.worker_id = id.into();
            opts
        };
        let client = open(options(), RpcRole::Client).await.unwrap();
        let worker = open(options(), RpcRole::Worker).await.unwrap();
        let stream = worker
            .work_items(GetWorkItemsRequest::default())
            .await
            .unwrap();
        {
            let script = f.script();
            let [management, hello, work] = script.calls.as_slice() else {
                panic!("unexpected calls")
            };
            assert_eq!(management.hub, "default");
            assert!(management.workers.is_empty());
            assert!(management.agent.contains("DurableTaskClient"));
            assert_ne!(management.peer, hello.peer);
            assert_eq!(hello.peer, work.peer);
            assert_eq!(hello.method, "Hello");
            assert_eq!(work.method, "GetWorkItems");
            for call in [hello, work] {
                assert_eq!(call.hub, "default");
                assert!(call.agent.contains("DurableTaskWorker"));
                assert_eq!(call.workers.len(), 1);
            }
            assert_eq!(hello.workers, work.workers);
            if id.is_empty() {
                let parts = hello.workers[0].split(',').collect::<Vec<_>>();
                assert_eq!(parts.len(), 3);
                assert!(!parts[0].is_empty());
            } else {
                assert_eq!(hello.workers, [id]);
            }
        }
        assert!(client.work_items(Default::default()).await.is_err());
        assert!(worker.raise_event("id", "event", None).await.is_err());
        let channel = worker.channel();
        drop((stream, worker, client));
        assert!(channel.upgrade().is_none());
    }
}
#[tokio::test]
async fn unavailable_read_retries_but_lost_event_ack_does_not() {
    let f = Fixture::new();
    f.script().read_failures = 3;
    let client = f.client(5).await;
    let error = client.fetch("instance", false).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<ClientError>(),
        Some(&ClientError::InstanceNotFound)
    );
    let error = client
        .raise_event("instance", "event", Some(json!("once")))
        .await
        .unwrap_err();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert!(error.to_string().contains(LOST));
    let script = f.script();
    assert_eq!(
        script
            .calls
            .iter()
            .filter(|call| call.method == "GetInstance")
            .count(),
        4
    );
    assert_eq!(
        script.events,
        [RaiseEventRequest {
            instance_id: "instance".into(),
            name: "event".into(),
            input: Some("\"once\"".into())
        }]
    );
}
#[test]
fn service_config_only_retries_safe_reads() {
    let cfg = retry_service_config();
    let methods = cfg["methodConfig"].as_array().unwrap();
    assert_eq!(methods.len(), 1);
    let mut names = methods[0]["name"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| {
            assert_eq!(name.as_object().unwrap().len(), 2);
            assert_eq!(name["service"], "TaskHubSidecarService");
            name["method"].as_str().unwrap()
        })
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "GetEntity",
            "GetInstance",
            "Hello",
            "ListInstanceIds",
            "QueryEntities",
            "QueryInstances",
            "StreamInstanceHistory",
            "WaitForInstanceCompletion",
            "WaitForInstanceStart"
        ]
    );
    assert_eq!(
        methods[0]["retryPolicy"],
        json!({"maxAttempts":5,"initialBackoff":"0.050s","maxBackoff":"0.250s","backoffMultiplier":2.0,"retryableStatusCodes":["UNAVAILABLE"]})
    );
}

#[tokio::test]
async fn send_limits_use_encoded_size_and_respect_the_server() {
    let f = Fixture::new();
    let limit = 4 * MIB;
    for (send, size, expected) in [
        (0, limit + 1, Code::Ok),
        (limit, limit, Code::Ok),
        (limit, limit + 1, Code::ResourceExhausted),
        (2 * limit, limit + 1, Code::Ok),
        (0, 2 * limit + 1, Code::ResourceExhausted),
    ] {
        let mut options = f.options();
        options.limits.max_send_bytes = send;
        let client = open(options, RpcRole::Client).await.unwrap();
        assert_eq!(
            client.send_limit().map(|limit| limit.get()),
            (send > 0).then_some(send)
        );
        let request = GetInstanceRequest {
            instance_id: "x".repeat(size - 5),
            get_inputs_and_outputs: false,
        };
        assert_eq!(request.encoded_len(), size);
        let result = client.read(InstanceRead::Get, request).await;
        assert_eq!(
            result.err().map_or(Code::Ok, |e| status(&e).code()),
            expected
        );
    }
}
#[tokio::test]
async fn configured_receive_limit_applies_to_get() {
    let f = Fixture::new();
    let client = f.client(5).await;
    assert_eq!(
        client
            .fetch("large-message", true)
            .await
            .unwrap()
            .input
            .unwrap()
            .len(),
        5 * MIB
    );
    let mut options = f.options();
    options.limits.max_receive_bytes = 4 * MIB;
    let limited = open(options, RpcRole::Client).await.unwrap();
    let error = limited.fetch("large-message", true).await.unwrap_err();
    assert_eq!(status(&error).code(), Code::ResourceExhausted);
}
fn chunk_len(chunk: HistoryChunk) -> usize {
    let Some(history_event::EventType::GenericEvent(event)) = &chunk.events[0].event_type else {
        panic!("missing generic event")
    };
    event.data.as_ref().unwrap().len()
}
#[tokio::test]
async fn receive_budget_is_per_history_chunk() {
    let f = Fixture::new();
    for limited in [false, true] {
        f.script().history = [2, 2, 2, 4]
            .into_iter()
            .map(|size| HistoryChunk {
                events: vec![HistoryEvent {
                    event_type: Some(history_event::EventType::GenericEvent(GenericEvent {
                        data: Some("x".repeat(size * MIB)),
                    })),
                    ..Default::default()
                }],
            })
            .collect();
        let mut options = f.options();
        if limited {
            options.limits.max_receive_bytes = 4 * MIB;
        }
        let client = open(options, RpcRole::Client).await.unwrap();
        let mut stream = client.history(Default::default()).await.unwrap();
        for _ in 0..3 {
            assert_eq!(chunk_len(stream.message().await.unwrap().unwrap()), 2 * MIB);
        }
        let last = stream.message().await;
        if limited {
            assert_eq!(status(&last.unwrap_err()).code(), Code::ResourceExhausted);
        } else {
            assert_eq!(chunk_len(last.unwrap().unwrap()), 4 * MIB);
        }
    }
}
fn check_purge(f: &Fixture, recursive: Option<bool>, result: PurgeResult) {
    assert_eq!(
        result,
        PurgeResult {
            deleted_instance_count: 3,
            is_complete: None
        }
    );
    assert_eq!(
        std::mem::take(&mut f.script().purges),
        [PurgeInstancesRequest {
            request: Some(purge_instances_request::Request::InstanceId(
                "instance".into()
            )),
            recursive: recursive.unwrap_or(true),
            is_orchestration: true,
        }]
    );
}
#[tokio::test]
async fn async_purge_sends_one_orchestration_request() {
    let f = Fixture::new();
    for recursive in [None, Some(true), Some(false)] {
        let client = f.client(5).await;
        check_purge(
            &f,
            recursive,
            client
                .purge_orchestration("instance", recursive)
                .await
                .unwrap(),
        );
    }
}
#[tokio::test]
async fn blocking_purge_sends_one_orchestration_request() {
    let f = Fixture::new();
    for recursive in [None, Some(true), Some(false)] {
        let options = f.options();
        let (send, receive) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            let client =
                BlockingTransport::connect(options, None, |_| panic!("anonymous"), Arc::new(|| 0))
                    .unwrap();
            send.send(client.purge_orchestration("instance", recursive).unwrap())
                .unwrap();
        });
        let result = receive.await.unwrap();
        thread.join().unwrap();
        check_purge(&f, recursive, result);
    }
}
async fn fail(client: &ManagedTransport) {
    let err = client.raise_event("id", "event", None).await.unwrap_err();
    assert_eq!(status(&err).code(), Code::Unavailable);
}
#[tokio::test]
async fn success_and_application_errors_break_failure_streaks() {
    let f = Fixture::new();
    let client = f.client(2).await;
    let initial = client.channel();
    fail(&client).await;
    client.raise_event("id", "ok", None).await.unwrap();
    fail(&client).await;
    let err = client.raise_event("id", "invalid", None).await.unwrap_err();
    assert_eq!(status(&err).code(), Code::InvalidArgument);
    fail(&client).await;
    assert_eq!(client.consecutive_failures(), 1);
    assert!(initial.ptr_eq(&client.channel()));
}
#[tokio::test]
async fn long_poll_deadlines_are_neutral_but_get_deadlines_replace() {
    let f = Fixture::new();
    let client = f.client(2).await;
    let initial = client.channel();
    fail(&client).await;
    for method in [
        InstanceRead::WaitForStart,
        InstanceRead::WaitForCompletion,
        InstanceRead::Get,
    ] {
        let err = client
            .read(
                method,
                GetInstanceRequest {
                    instance_id: "deadline".into(),
                    get_inputs_and_outputs: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(status(&err).code(), Code::DeadlineExceeded);
        if method != InstanceRead::Get {
            assert!(initial.ptr_eq(&client.channel()));
            assert_eq!(client.consecutive_failures(), 1);
        }
    }
    assert!(initial.upgrade().is_none());
    assert_eq!(client.consecutive_failures(), 0);
    assert!(client.fetch("new", false).await.is_ok());
    let script = f.script();
    assert_ne!(
        script.calls.first().unwrap().peer,
        script.calls.last().unwrap().peer
    );
}
#[tokio::test]
async fn stream_eof_resets_and_failed_open_replaces() {
    let f = Fixture::new();
    let client = f.client(2).await;
    let initial = client.channel();
    fail(&client).await;
    assert_eq!(client.consecutive_failures(), 1);
    let mut history = client.history(Default::default()).await.unwrap();
    assert!(history.message().await.unwrap().is_none());
    assert_eq!(client.consecutive_failures(), 0);
    fail(&client).await;
    assert!(initial.ptr_eq(&client.channel()));
    f.script().reject_history = true;
    let error = client.history(Default::default()).await.err().unwrap();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert!(initial.upgrade().is_none());
}
#[tokio::test]
async fn retired_channel_lives_until_late_success_without_resetting_new_streak() {
    let f = Fixture::new();
    let client = f.client(1).await;
    let initial = client.channel();
    let other = client.clone();
    let mut late = Box::pin(other.fetch("block", false));
    tokio::select! {
        result=&mut late=>panic!("read returned before release: {result:?}"),
        ()=f.service.started.notified()=>{},
    }
    fail(&client).await;
    assert!(!initial.ptr_eq(&client.channel()));
    assert!(initial.upgrade().is_some());
    fail(&client).await;
    f.service.release.notify_one();
    late.await.unwrap();
    assert_eq!(client.consecutive_failures(), 1);
    assert!(initial.upgrade().is_none());
}
#[tokio::test]
async fn expired_and_cancelled_reads_do_not_count_as_service_failures() {
    let f = Fixture::new();
    let client = f.client(2).await;
    let initial = client.channel();
    fail(&client).await;
    let err = client
        .read_until(
            InstanceRead::Get,
            Default::default(),
            Some(tokio::time::Instant::now()),
            std::future::pending(),
        )
        .await
        .unwrap_err();
    assert_eq!(status(&err).code(), Code::DeadlineExceeded);
    assert_eq!(client.consecutive_failures(), 1);
    assert!(initial.ptr_eq(&client.channel()));
    let client = f.client(1).await;
    let initial = client.channel();
    let err = client
        .read_until(
            InstanceRead::Get,
            Default::default(),
            None,
            std::future::ready(()),
        )
        .await
        .unwrap_err();
    assert_eq!(status(&err).code(), Code::Cancelled);
    assert!(initial.ptr_eq(&client.channel()));
    assert_eq!(client.consecutive_failures(), 0);
    assert!(
        !f.script()
            .calls
            .iter()
            .any(|call| call.method == "GetInstance")
    );
}
#[tokio::test]
async fn replacement_without_logger_recovers_and_releases_the_last_channel() {
    let f = Fixture::new();
    let mut options = f.options();
    options.limits.recovery = ClientPolicy::new(1, 0.).unwrap();
    let client = open(options, RpcRole::Client).await.unwrap();
    f.script().read_failures = 5;
    let initial = client.channel();
    let error = client.fetch("nil-logger", false).await.unwrap_err();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert!(initial.upgrade().is_none());
    assert_eq!(
        client.fetch("nil-logger", false).await.unwrap().instance_id,
        "nil-logger"
    );
    let last = client.channel();
    drop(client);
    assert!(last.upgrade().is_none());
}

use durabletask::{
    dispatch_recovery::Exception,
    managed_transport::{ManagedWorker, ReplacementDecision, StartDefaults, TransportOptions},
    python_codec::{DEFAULT_DATA_CONVERTER, DataConverter, Decoded},
    resilience::WorkerPolicy,
    tracing::{Span, SpanContext, Tracer},
};
use std::time::Duration;
use tokio::time::{Instant, advance};

async fn configured(
    options: Options,
    settings: TransportOptions,
) -> anyhow::Result<ManagedTransport> {
    ManagedTransport::connect_with(
        options,
        RpcRole::Client,
        None,
        |_| panic!("anonymous"),
        Arc::new(|| 0),
        settings,
    )
    .await
}

// Inhibit Tokio's automatic time jumps while the loopback socket is in use.
// Only advance virtual time after the server has received Hello.
async fn hold_clock() -> tokio::sync::oneshot::Sender<()> {
    let (release, wait) = tokio::sync::oneshot::channel();
    let (ready, started) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = ready.send(());
        let _ = wait.blocking_recv();
    });
    started.await.unwrap();
    release
}
async fn delayed_hello<T>(
    f: &Fixture,
    opening: impl Future<Output = anyhow::Result<T>>,
    success: bool,
) -> anyhow::Result<T> {
    let guard = hold_clock().await;
    f.script().hold_hello = true;
    let mut opening = Box::pin(opening);
    tokio::select! {
        _=&mut opening=>panic!("returned before the delayed Hello"),
        ()=f.service.started.notified()=>{}
    }
    if success {
        advance(Duration::from_millis(50)).await;
        f.service.release.notify_one();
        return opening.await;
    }
    // A missed deadline must fail the test even if the server would reply later.
    let before = Instant::now();
    drop(guard);
    let result = tokio::time::timeout(Duration::from_secs(3), opening)
        .await
        .expect("Hello budget was ignored");
    assert!((Duration::from_millis(100)..=Duration::from_millis(101)).contains(&before.elapsed()));
    let error = result.as_ref().err().unwrap();
    assert_eq!(status(error).code(), Code::DeadlineExceeded);
    assert!(error.to_string().contains("Hello failed"));
    result
}
#[tokio::test(start_paused = true)]
async fn client_hello_obeys_the_shorter_budget() {
    for caller in [false, true] {
        let f = Fixture::new();
        let mut options = f.options();
        options.limits.hello_timeout = if caller {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(100)
        };
        let settings = TransportOptions {
            deadline: caller.then(|| Instant::now() + Duration::from_millis(100)),
            ..Default::default()
        };
        let error = delayed_hello(&f, configured(options, settings), false)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("DTS client Hello failed"));
    }
}
#[tokio::test(start_paused = true)]
async fn client_accepts_a_delayed_hello_within_budget() {
    let f = Fixture::new();
    let mut options = f.options();
    options.limits.hello_timeout = Duration::from_secs(10);
    let client = delayed_hello(&f, open(options, RpcRole::Client), true)
        .await
        .unwrap();
    let generation = client.channel();
    client.close().await;
    assert!(generation.upgrade().is_none());
}
#[tokio::test(start_paused = true)]
async fn failed_worker_start_respects_explicit_override_and_stays_stopped() {
    for override_timeout in [false, true] {
        let f = Fixture::new();
        let mut options = f.options();
        options.limits.hello_timeout = if override_timeout {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(100)
        };
        let settings = TransportOptions {
            worker_policy: override_timeout
                .then(|| Arc::new(WorkerPolicy::new(0.1, 120., 5, 1., 30.).unwrap())),
            ..Default::default()
        };
        let mut worker = ManagedWorker::new(options, settings).unwrap();
        let result = delayed_hello(
            &f,
            worker.start(
                None,
                |_| panic!("anonymous"),
                Arc::new(|| 0),
                Default::default(),
            ),
            false,
        )
        .await;
        assert!(result.is_err());
        assert!(!worker.running());
        assert_eq!(f.script().calls.len(), 1);
    }
}

#[derive(Default)]
struct Prefix;
impl DataConverter<serde_json::Value> for Prefix {
    fn serialize(&self, value: Option<&serde_json::Value>) -> anyhow::Result<Option<String>> {
        Ok(value.map(|v| format!("converter:{v}")))
    }
    fn deserialize(&self, raw: Option<&str>) -> anyhow::Result<Decoded<serde_json::Value>> {
        DEFAULT_DATA_CONVERTER.deserialize(raw.map(|v| v.strip_prefix("converter:").unwrap()))
    }
    fn coerce(&self, value: serde_json::Value) -> anyhow::Result<Decoded<serde_json::Value>> {
        Ok(Decoded::Typed(value))
    }
}
#[tokio::test]
async fn scheduler_defaults_win_and_trailing_tracer_propagates() {
    let f = Fixture::new();
    let spans = Arc::new(Mutex::new(Vec::new()));
    let log = spans.clone();
    let settings = TransportOptions {
        scheduler: StartDefaults {
            version: Some("1.0".into()),
            converter: Some(Arc::new(Prefix)),
        },
        trailing: StartDefaults {
            version: Some("2.0".into()),
            converter: Some(Arc::new(DEFAULT_DATA_CONVERTER)),
        },
        tracer: Some(Tracer::new(move |span: &Span| {
            log.lock().unwrap().push(span.clone())
        })),
        ..Default::default()
    };
    let client = configured(f.options(), settings).await.unwrap();
    assert_eq!(
        client
            .start("instance-1", "Orch", Some(json!("hello")))
            .await
            .unwrap(),
        "instance-1"
    );
    let script = f.script();
    let [request] = script.starts.as_slice() else {
        panic!("expected one start")
    };
    assert_eq!(request.version.as_deref(), Some("1.0"));
    assert_eq!(request.input.as_deref(), Some("converter:\"hello\""));
    let spans = spans.lock().unwrap();
    let [span] = spans.as_slice() else {
        panic!("expected one ended producer")
    };
    assert_eq!(span.name, "create_orchestration:Orch@(1.0)");
    assert_eq!(
        SpanContext::try_from(request.parent_trace_context.as_ref().unwrap())
            .unwrap()
            .span_id(),
        span.context.span_id()
    );
}

#[tokio::test]
async fn invalid_interceptor_entries_fail_before_hello() {
    let f = Fixture::new();
    for stream in [false, true] {
        let mut settings = TransportOptions::default();
        let (list, expected) = if stream {
            (&mut settings.stream, "stream interceptors")
        } else {
            (&mut settings.unary, "unary interceptors")
        };
        list.push(None);
        let error = configured(f.options(), settings).await.err().unwrap();
        assert!(error.to_string().contains(expected));
    }
    assert!(f.script().calls.is_empty());
}
#[tokio::test]
async fn client_policy_identity_and_interceptors_survive_replacement() {
    let f = Fixture::new();
    let policy = Arc::new(ClientPolicy::new(1, 0.).unwrap());
    let settings = TransportOptions {
        client_policy: Some(policy.clone()),
        unary: vec![Some(Arc::new(|_| {
            Ok(("x-tag".parse().unwrap(), "unary".parse().unwrap()))
        }))],
        stream: vec![Some(Arc::new(|_| {
            Ok(("x-tag".parse().unwrap(), "stream".parse().unwrap()))
        }))],
        ..Default::default()
    };
    let client = configured(f.options(), settings).await.unwrap();
    assert!(Arc::ptr_eq(&policy, &client.client_policy()));
    let initial = client.channel();
    fail(&client).await;
    assert!(initial.upgrade().is_none());
    let mut history = client.history(Default::default()).await.unwrap();
    fail(&client).await;
    assert!(history.message().await.unwrap().is_none());
    let script = f.script();
    let [hello, first, history, last] = script.calls.as_slice() else {
        panic!("unexpected calls")
    };
    assert_ne!(first.peer, history.peer);
    for call in [hello, first, last] {
        assert_eq!(call.tag.as_deref(), Some("unary"));
    }
    assert_eq!(history.tag.as_deref(), Some("stream"));
}
#[tokio::test]
async fn blocking_client_forwards_shared_policy() {
    let f = Fixture::new();
    let options = f.options();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let thread = std::thread::spawn(move || {
        let policy = Arc::new(ClientPolicy::new(1, 0.).unwrap());
        let settings = TransportOptions {
            client_policy: Some(policy.clone()),
            ..Default::default()
        };
        let client = BlockingTransport::connect_with(
            options,
            None,
            |_| panic!("anonymous"),
            Arc::new(|| 0),
            settings,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&policy, &client.client_policy()));
        assert_eq!(client.fetch("policy", false).unwrap().instance_id, "policy");
        tx.send(()).unwrap();
    });
    rx.await.unwrap();
    thread.join().unwrap();
}

#[tokio::test]
async fn concurrent_failures_share_one_pending_replacement() {
    let f = Fixture::new();
    let (started, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let settings = TransportOptions {
        client_policy: Some(Arc::new(ClientPolicy::new(2, 0.).unwrap())),
        reconnect: Some(Arc::new(move |attempt| {
            started.send(attempt.candidate()).unwrap();
            let gate = gate.clone();
            Box::pin(async move {
                gate.notified().await;
                ReplacementDecision::Replace
            })
        })),
        ..Default::default()
    };
    let client = configured(f.options(), settings).await.unwrap();
    let initial = client.channel();
    fail(&client).await;
    assert!(candidates.try_recv().is_err());
    fail(&client).await;
    let next = candidates.recv().await.unwrap();
    for _ in 0..3 {
        fail(&client).await;
    }
    assert!(initial.ptr_eq(&client.channel()));
    assert!(candidates.try_recv().is_err());
    release.notify_one();
    client.wait_for_recovery().await;
    assert!(next.ptr_eq(&client.channel()));
    assert!(initial.upgrade().is_none());
    assert_eq!(
        client.fetch("healthy", false).await.unwrap().instance_id,
        "healthy"
    );
    assert!(candidates.try_recv().is_err());
}
#[tokio::test]
async fn retaining_current_channel_resets_streak_and_starts_cooldown() {
    let f = Fixture::new();
    let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let settings = TransportOptions {
        client_policy: Some(Arc::new(ClientPolicy::new(1, 3600.).unwrap())),
        reconnect: Some(Arc::new(move |attempt| {
            tx.send(attempt.candidate()).unwrap();
            Box::pin(async { ReplacementDecision::KeepCurrent })
        })),
        ..Default::default()
    };
    let client = configured(f.options(), settings).await.unwrap();
    let initial = client.channel();
    fail(&client).await;
    client.wait_for_recovery().await;
    assert_eq!(client.consecutive_failures(), 0);
    assert!(initial.ptr_eq(&client.channel()));
    assert!(calls.try_recv().unwrap().upgrade().is_none());
    fail(&client).await;
    client.wait_for_recovery().await;
    assert!(initial.ptr_eq(&client.channel()));
    assert!(calls.try_recv().is_err());
}
#[tokio::test]
async fn closing_cancels_recovery_and_discards_late_replacement() {
    let f = Fixture::new();
    let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = cancelled.clone();
    let settings = TransportOptions {
        client_policy: Some(Arc::new(ClientPolicy::new(1, 0.).unwrap())),
        reconnect: Some(Arc::new(move |mut attempt| {
            tx.send(attempt.candidate()).unwrap();
            let observed = observed.clone();
            Box::pin(async move {
                attempt.cancelled().await;
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
                ReplacementDecision::Replace
            })
        })),
        ..Default::default()
    };
    let client = configured(f.options(), settings).await.unwrap();
    let initial = client.channel();
    fail(&client).await;
    let next = calls.recv().await.unwrap();
    assert!(next.upgrade().is_some());
    client.close().await;
    assert!(cancelled.load(std::sync::atomic::Ordering::SeqCst));
    assert!(initial.upgrade().is_none());
    assert!(next.upgrade().is_none());
    assert!(client.fetch("closed", false).await.is_err());
    client.close().await;
}

struct Fault(bool);
impl durabletask::Workflow for Fault {
    const NAME: &'static str = "orchestrator";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["work"];
    fn run(
        &self,
        ctx: &mut durabletask::Context<'_>,
        _: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        if self.0 {
            ctx.activity(
                "work",
                serde_json::Value::Null,
                durabletask::Retry {
                    attempts: 1,
                    delay: Duration::ZERO,
                },
            )
        } else {
            Err(Exception::group(
                "activity group",
                vec![
                    Exception::ordinary("builtins.ValueError", "nested failure", "")
                        .with_note("nested note"),
                    Exception::ordinary("builtins.RuntimeError", "other failure", ""),
                ],
            )
            .into())
        }
    }
    fn activity(
        &self,
        _: &str,
        _: i32,
        _: &str,
        _: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        unreachable!()
    }
}
#[tokio::test]
async fn managed_worker_preserves_policy_token_and_failure_diagnostics() {
    use durabletask::wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    };
    for teardown in [false, true] {
        let f = Fixture::new();
        let event = |kind| HistoryEvent {
            event_id: -1,
            event_type: Some(kind),
            ..Default::default()
        };
        f.script().delivery = Some(WorkItem {
            completion_token: "original-token".into(),
            request: Some(work_item::Request::OrchestratorRequest(
                OrchestratorRequest {
                    instance_id: "instance".into(),
                    new_events: vec![
                        event(Event::OrchestratorStarted(Default::default())),
                        event(Event::ExecutionStarted(ExecutionStartedEvent {
                            name: "orchestrator".into(),
                            version: Some("1".into()),
                            ..Default::default()
                        })),
                    ],
                    ..Default::default()
                },
            )),
        });
        let policy = Arc::new(WorkerPolicy::default());
        let provider: durabletask::managed_transport::PropertiesProvider =
            Arc::new(|_| Ok(json!({"field":"input"})));
        let settings = TransportOptions {
            worker_policy: Some(policy.clone()),
            properties: Some(provider.clone()),
            ..Default::default()
        };
        let mut worker = ManagedWorker::new(f.options(), settings).unwrap();
        worker
            .start(
                None,
                |_| panic!("anonymous"),
                Arc::new(|| 0),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(worker.running());
        assert!(Arc::ptr_eq(&policy, worker.policy()));
        assert!(Arc::ptr_eq(
            &provider,
            worker.properties_provider().unwrap()
        ));
        worker
            .dispatch_next(
                &Fault(teardown),
                move || {
                    if teardown {
                        Err(Exception::unexpected(
                            "app.TeardownExit",
                            "deterministic teardown failure",
                            "",
                        )
                        .into())
                    } else {
                        Ok(())
                    }
                },
                |_, _| {},
            )
            .await
            .unwrap();
        worker.stop().await;
        assert!(!worker.running());
        let script = f.script();
        assert!(
            !script
                .calls
                .iter()
                .any(|c| c.method == "AbandonTaskOrchestratorWorkItem")
        );
        let [response] = script.completions.as_slice() else {
            panic!("expected one completion")
        };
        assert_eq!(response.completion_token, "original-token");
        let [action] = response.actions.as_slice() else {
            panic!("expected one decision")
        };
        let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
            panic!("missing completion")
        };
        assert_eq!(
            end.orchestration_status,
            i32::from(OrchestrationStatus::Failed)
        );
        let failure = end.failure_details.as_ref().unwrap();
        if teardown {
            assert!(failure.properties.is_empty());
            assert_eq!(failure.error_message, "deterministic teardown failure");
        } else {
            assert_eq!(failure.error_type, "builtins.ExceptionGroup");
            assert_eq!(failure.to_json_properties(), Some(json!({"field":"input"})));
            for detail in [
                "ValueError: nested failure",
                "RuntimeError: other failure",
                "nested note",
            ] {
                assert!(failure.stack_trace.as_ref().unwrap().contains(detail));
            }
        }
    }
}

#[tokio::test]
async fn failover_retains_payload_resolver_converter_and_headers() {
    use durabletask::{
        managed_transport::PayloadResolver,
        payload::{MemoryStore, PayloadCodec},
    };
    use tokio_stream::{StreamExt, wrappers::ReceiverStream};
    // Route the initial socket to the unavailable service. Only a new TCP
    // connection to the same address reaches the healthy service.
    let mut incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let endpoint = format!("http://{}", incoming.local_addr().unwrap());
    let first = Sidecar::default();
    first.script.lock().unwrap().read_failures = usize::MAX;
    let second = Sidecar::default();
    let store = Arc::new(MemoryStore::new(1024));
    let mut state = OrchestrationState {
        output: Prefix.serialize(Some(&json!("preserved"))).unwrap(),
        ..Default::default()
    };
    PayloadCodec::new(Some(store.as_ref()), 1, 1024)
        .unwrap()
        .externalize(&mut state, Some("recreated-instance"))
        .unwrap();
    assert_ne!(state.output.as_deref(), Some("converter:\"preserved\""));
    second.script.lock().unwrap().output = state.output;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let mut servers = JoinSet::new();
    servers.spawn(
        Server::builder()
            .add_service(first.clone())
            .serve_with_incoming(ReceiverStream::new(rx)),
    );
    let healthy = second.clone();
    servers.spawn(async move {
        let socket = incoming.next().await.unwrap();
        tx.send(socket).await.unwrap();
        Server::builder()
            .add_service(healthy)
            .serve_with_incoming(incoming)
            .await
    });
    let options = Options::parse(
        &format!("Endpoint={endpoint};TaskHub=default;Authentication=None"),
        None,
    )
    .unwrap();
    let settings = TransportOptions {
        scheduler: StartDefaults {
            version: None,
            converter: Some(Arc::new(Prefix)),
        },
        resolver: Some(PayloadResolver::new(store, 1, 1024).unwrap()),
        client_policy: Some(Arc::new(ClientPolicy::new(1, 0.).unwrap())),
        unary: vec![Some(Arc::new(|_| {
            Ok(("x-tag".parse().unwrap(), "preserved".parse().unwrap()))
        }))],
        ..Default::default()
    };
    let client = configured(options, settings).await.unwrap();
    let error = client.fetch("recreated-instance", true).await.unwrap_err();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert_eq!(
        client.fetch_output("recreated-instance").await.unwrap(),
        Some(json!("preserved"))
    );
    let initial = first.script.lock().unwrap();
    let recovered = second.script.lock().unwrap();
    let [call] = recovered.calls.as_slice() else {
        panic!("expected one recovered read")
    };
    assert_ne!(initial.calls[0].peer, call.peer);
    assert_eq!(call.hub, "default");
    assert_eq!(call.tag.as_deref(), Some("preserved"));
    assert!(call.agent.contains("DurableTaskClient"));
}

#[path = "managed_transport/recover.rs"]
mod recover;
#[path = "managed_transport/sandbox.rs"]
mod sandbox;

#[path = "managed_transport/connector.rs"]
mod connector;
#[path = "managed_transport/tls_fixture.rs"]
mod tls_fixture;

#[cfg(feature = "managed-proof")]
#[path = "managed_transport/identity.rs"]
mod identity;

#[cfg(feature = "managed-proof")]
#[path = "managed_transport/sign_in.rs"]
mod sign_in;

#[path = "managed_transport/affinity.rs"]
mod affinity;
