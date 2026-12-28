//! Local HTTP/2 sidecar. Each accepted TCP socket receives its own transport ID.
use anyhow::{Result, bail};
use durabletask::{
    Client,
    resilience::StreamEnd,
    session_recovery::{Connections, Recovery, Session, SessionObserver, receive_until},
    streamed_history::WorkerLimits,
    wire::{
        self, orchestrator_action::OrchestratorActionType as Action, work_item::Request as Work,
    },
    worker_drain::{WorkerExit, worker_run},
    worker_filters::{
        Admission, ChannelAllocation, ChannelOwner, CompletionChannels, OwnedChannels, Settlement,
        WorkerChannel,
    },
    worker_options::{Registry, WorkerOptions},
};
use std::{
    convert::Infallible,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::{mpsc, oneshot},
};
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{
        BoxFuture, BoxStream, Service, http,
        tokio_stream::{self, StreamExt},
    },
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Endpoint, Server, server::TcpIncoming},
};
use tonic_prost::ProstCodec;

// Observe the server end of the actual TCP connection. In the shared
// transport baseline there is no external pool owner to count closes.
struct Socket {
    stream: TcpStream,
    index: usize,
    closed: mpsc::UnboundedSender<usize>,
}
impl Connected for Socket {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> TcpConnectInfo {
        self.stream.connect_info()
    }
}
impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}
impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
impl Drop for Socket {
    fn drop(&mut self) {
        if self.index != 0 {
            let _ = self.closed.send(self.index - 1);
        }
    }
}

type Feed = mpsc::UnboundedSender<Result<wire::WorkItem, Status>>;
enum Event {
    Hello(usize),
    Intake(usize, Feed, oneshot::Receiver<()>),
    Ack(usize, String, bool, oneshot::Sender<Result<(), Status>>),
    Closed(usize),
}
struct Owner(usize, mpsc::UnboundedSender<Event>);
impl ChannelOwner for Owner {
    fn close(&self) -> Result<()> {
        let _ = self.1.send(Event::Closed(self.0));
        Ok(())
    }
}
struct StreamLease(Option<oneshot::Sender<()>>);
impl Drop for StreamLease {
    fn drop(&mut self) {
        let _ = self.0.take().unwrap().send(());
    }
}
#[derive(Clone)]
struct Sidecar {
    peers: Arc<Mutex<Vec<SocketAddr>>>,
    events: mpsc::UnboundedSender<Event>,
    reject: Arc<Mutex<Option<Code>>>,
    limits: Arc<Mutex<Vec<i32>>>,
    failures: Arc<Mutex<Vec<(String, wire::TaskFailureDetails)>>>,
}
impl Sidecar {
    fn peer<T>(&self, req: &Request<T>) -> usize {
        assert_eq!(req.metadata().get("taskhub").unwrap(), "my-hub");
        let addr = req.remote_addr().unwrap();
        // The first connection belongs to the SDK client used for metadata.
        self.peers
            .lock()
            .unwrap()
            .iter()
            .position(|p| *p == addr)
            .unwrap()
            - 1
    }
    fn ack(&self, id: usize, token: String, release: bool) -> BoxFuture<(), Status> {
        let (tx, rx) = oneshot::channel();
        self.events
            .send(Event::Ack(id, token, release, tx))
            .unwrap();
        Box::pin(async move {
            rx.await.map_err(|_| Status::cancelled("test ended"))??;
            Ok(())
        })
    }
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
                "/TaskHubSidecarService/Hello" => {
                    Grpc::new(ProstCodec::<(), ()>::new()).unary(svc, req).await
                }
                "/TaskHubSidecarService/GetWorkItems" => {
                    Grpc::new(ProstCodec::<wire::WorkItem, wire::GetWorkItemsRequest>::new())
                        .server_streaming(svc, req)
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
                "/TaskHubSidecarService/CompleteEntityTask" => {
                    Grpc::new(ProstCodec::<
                        wire::CompleteTaskResponse,
                        wire::EntityBatchResult,
                    >::new())
                    .unary(svc, req)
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
impl UnaryService<()> for Sidecar {
    type Response = ();
    type Future = BoxFuture<Response<()>, Status>;
    fn call(&mut self, req: Request<()>) -> Self::Future {
        self.events.send(Event::Hello(self.peer(&req))).unwrap();
        let reject = self.reject.lock().unwrap().take();
        Box::pin(async move {
            if let Some(code) = reject {
                return Err(Status::new(code, "registration refused"));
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
        assert_eq!(req.metadata().get("workerid").unwrap(), "one-worker");
        assert_eq!(req.get_ref().max_concurrent_orchestration_work_items, 1000);
        self.limits
            .lock()
            .unwrap()
            .push(req.get_ref().max_concurrent_activity_work_items);
        let (tx, rx) = mpsc::unbounded_channel();
        let (released, closed) = oneshot::channel();
        let lease = StreamLease(Some(released));
        self.events
            .send(Event::Intake(self.peer(&req), tx, closed))
            .unwrap();
        let stream: Self::ResponseStream = Box::pin(
            tokio_stream::wrappers::UnboundedReceiverStream::new(rx).map(move |v| {
                let _guard = &lease;
                v
            }),
        );
        Box::pin(async move { Ok(Response::new(stream)) })
    }
}
macro_rules! settle {
    ($input:ty,$output:ty,$release:expr,$failure:expr) => {
        impl UnaryService<$input> for Sidecar {
            type Response = $output;
            type Future = BoxFuture<Response<Self::Response>, Status>;
            fn call(&mut self, req: Request<$input>) -> Self::Future {
                let peer = self.peer(&req);
                let body = req.into_inner();
                let failure: fn(&$input) -> Option<wire::TaskFailureDetails> = $failure;
                if let Some(details) = failure(&body) {
                    let entry = (body.completion_token.clone(), details);
                    self.failures.lock().unwrap().push(entry);
                }
                let ack = self.ack(peer, body.completion_token, $release);
                Box::pin(async move {
                    ack.await?;
                    Ok(Response::new(Default::default()))
                })
            }
        }
    };
}
settle!(
    wire::ActivityResponse,
    wire::CompleteTaskResponse,
    false,
    |r| r.failure_details.clone()
);
settle!(
    wire::OrchestratorResponse,
    wire::CompleteTaskResponse,
    false,
    |r| {
        // The held lock is released before the terminal decision.
        let [unlock, end] = r.actions.as_slice() else {
            return None;
        };
        let (Some(Action::SendEntityMessage(_)), Some(Action::CompleteOrchestration(end))) = (
            &unlock.orchestrator_action_type,
            &end.orchestrator_action_type,
        ) else {
            return None;
        };
        assert_eq!(
            end.orchestration_status,
            i32::from(wire::OrchestrationStatus::Failed)
        );
        end.failure_details.clone()
    }
);
settle!(
    wire::EntityBatchResult,
    wire::CompleteTaskResponse,
    false,
    |r| r.failure_details.clone()
);
settle!(
    wire::AbandonActivityTaskRequest,
    wire::AbandonActivityTaskResponse,
    true,
    |_| None
);
settle!(
    wire::AbandonOrchestrationTaskRequest,
    wire::AbandonOrchestrationTaskResponse,
    true,
    |_| None
);
struct Hub {
    client: Client,
    endpoint: Endpoint,
    sidecar: Sidecar,
    events: mpsc::UnboundedReceiver<Event>,
    server: tokio::task::JoinHandle<()>,
    sockets: mpsc::UnboundedReceiver<usize>,
}
impl Drop for Hub {
    fn drop(&mut self) {
        self.server.abort()
    }
}
impl Hub {
    async fn new() -> Self {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let port = incoming.local_addr().unwrap().port();
        let (tx, events) = mpsc::unbounded_channel();
        let sidecar = Sidecar {
            peers: Default::default(),
            events: tx,
            reject: Default::default(),
            limits: Default::default(),
            failures: Default::default(),
        };
        let peers = sidecar.peers.clone();
        let svc = sidecar.clone();
        let (closed, sockets) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let sockets = incoming.map(move |socket| {
                socket.map(|stream| {
                    let mut peers = peers.lock().unwrap();
                    let index = peers.len();
                    peers.push(stream.peer_addr().unwrap());
                    Socket {
                        stream,
                        index,
                        closed: closed.clone(),
                    }
                })
            });
            Server::builder()
                .max_concurrent_streams(100_u32)
                .add_service(svc)
                .serve_with_incoming(sockets)
                .await
                .unwrap();
        });
        let client = Client::emulator(port, "my-hub").await.unwrap();
        let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
        Self {
            client,
            endpoint,
            sidecar,
            events,
            sockets,
            server,
        }
    }
    fn factory(&self, budget: i32) -> impl AsyncFnMut() -> Result<Connections> + use<> {
        let endpoint = self.endpoint.clone();
        let events = self.sidecar.events.clone();
        let mut next = 0;
        async move || {
            let pool = OwnedChannels::acquire(budget, async || {
                let id = next;
                next += 1;
                ChannelAllocation {
                    channel: WorkerChannel::connect(&endpoint).await.map(Some),
                    owner: Some(Arc::new(Owner(id, events.clone()))),
                }
            })
            .await?;
            Ok(Connections::Owned(pool))
        }
    }
    fn session(&self, slots: i64) -> Session {
        let options = WorkerOptions {
            activities: slots,
            orchestrations: 1000,
            retry_attempts: 1,
            reconnect_ns: (10_000_000, 80_000_000),
            ..Default::default()
        };
        Session::new(
            self.client.clone(),
            "one-worker",
            Admission::new(options, Registry::default(), None).unwrap(),
        )
        .unwrap()
    }
    async fn event(&mut self) -> Event {
        self.events.recv().await.unwrap()
    }
    async fn opened(&mut self, id: usize) -> (Feed, oneshot::Receiver<()>) {
        assert!(matches!(self.event().await,Event::Hello(i) if i==id));
        let Event::Intake(i, feed, closed) = self.event().await else {
            panic!("expected intake")
        };
        assert_eq!(i, id);
        (feed, closed)
    }
    async fn ack(
        &mut self,
        id: usize,
        expected: &str,
        abandon: bool,
    ) -> oneshot::Sender<Result<(), Status>> {
        let Event::Ack(i, token, release, tx) = self.event().await else {
            panic!("expected settlement")
        };
        assert_eq!((i, token.as_str(), release), (id, expected, abandon));
        tx
    }
    async fn released(&mut self, start: usize, len: usize) {
        let mut ids = vec![];
        for _ in 0..len {
            let Event::Closed(i) = self.event().await else {
                panic!("expected close")
            };
            ids.push(i);
        }
        ids.sort_unstable();
        assert_eq!(ids, (start..start + len).collect::<Vec<_>>());
    }
}
fn activity(token: &str) -> wire::WorkItem {
    wire::WorkItem {
        completion_token: token.into(),
        request: Some(Work::ActivityRequest(wire::ActivityRequest {
            name: "echo".into(),
            task_id: 1,
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: token.into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}
fn ping() -> wire::WorkItem {
    wire::WorkItem {
        request: Some(Work::HealthPing(Default::default())),
        ..Default::default()
    }
}
async fn execute(item: wire::WorkItem) -> Result<Settlement> {
    let Some(Work::ActivityRequest(req)) = item.request else {
        bail!("unexpected work")
    };
    Ok(Settlement::Activity(wire::ActivityResponse {
        instance_id: req.orchestration_instance.unwrap().instance_id,
        task_id: req.task_id,
        completion_token: "must-be-replaced".into(),
        ..Default::default()
    }))
}
async fn immediate(_: Duration) {}

#[tokio::test]
async fn budgets_open_one_intake_and_route_acknowledgements_to_the_first_extra_socket() {
    for n in [1, 8] {
        let mut hub = Hub::new().await;
        let session = hub.session(1000);
        let (run, handle) = worker_run();
        let worker = session.run_with(run, hub.factory(n), execute, immediate);
        let (result, ()) = tokio::join!(worker, async {
            let (feed, _closed) = hub.opened(0).await;
            feed.send(Ok(activity("budget"))).unwrap();
            hub.ack(1, "budget", false).await.send(Ok(())).unwrap();
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(0, n as usize + 1).await;
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn registration_failure_and_nil_factory_release_every_reservation() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    *hub.sidecar.reject.lock().unwrap() = Some(Code::PermissionDenied);
    let (run, handle) = worker_run();
    let e = session
        .run_with(run, hub.factory(3), execute, immediate)
        .await
        .unwrap_err();
    assert_eq!(
        e.downcast_ref::<Status>().unwrap().code(),
        Code::PermissionDenied
    );
    assert!(format!("{e:#}").contains("worker Hello"));
    assert_eq!(handle.wait().await, WorkerExit::Failed);
    assert!(matches!(hub.event().await, Event::Hello(0)));
    hub.released(0, 4).await;
    let events = hub.sidecar.events.clone();
    let (run, handle) = worker_run();
    let e = session
        .run_with(
            run,
            async || {
                Ok(Connections::Owned(
                    OwnedChannels::acquire(1, async || ChannelAllocation {
                        channel: Ok(None),
                        owner: Some(Arc::new(Owner(4, events.clone()))),
                    })
                    .await?,
                ))
            },
            execute,
            immediate,
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("returned a nil connection"));
    assert_eq!(handle.wait().await, WorkerExit::Failed);
    hub.released(4, 1).await;
    assert!(hub.events.try_recv().is_err());
}

#[tokio::test]
async fn old_acknowledgement_and_fallback_keep_the_whole_original_group_alive() {
    for fail in [false, true] {
        let mut hub = Hub::new().await;
        let session = hub.session(1000);
        let (run, handle) = worker_run();
        let worker = session.run_with(run, hub.factory(3), execute, immediate);
        let (result, ()) = tokio::join!(worker, async {
            let (first, _) = hub.opened(0).await;
            first.send(Ok(activity("old"))).unwrap();
            let held = hub.ack(1, "old", false).await;
            first.send(Err(Status::unavailable("reconnect"))).unwrap();
            let (second, _) = hub.opened(4).await;
            second.send(Ok(activity("new"))).unwrap();
            hub.ack(5, "new", false).await.send(Ok(())).unwrap();
            assert!(hub.events.try_recv().is_err());
            if fail {
                held.send(Err(Status::invalid_argument("bad completion")))
                    .unwrap();
                hub.ack(2, "old", true).await.send(Ok(())).unwrap();
            } else {
                held.send(Ok(())).unwrap()
            }
            hub.released(0, 4).await;
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(4, 4).await;
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn default_session_keeps_intake_after_an_unconfirmed_or_expired_abandonment() {
    for status in [
        Status::unavailable("unconfirmed"),
        Status::not_found("expired"),
    ] {
        let mut hub = Hub::new().await;
        let session = hub.session(1);
        let (run, handle) = worker_run();
        let worker = session.run_with(run, hub.factory(1), execute, async |_| {
            panic!("unexpected reconnect")
        });
        let (result, ()) = tokio::join!(worker, async {
            let (feed, mut closed) = hub.opened(0).await;
            feed.send(Ok(activity("failed"))).unwrap();
            hub.ack(1, "failed", false)
                .await
                .send(Err(Status::invalid_argument("rejected")))
                .unwrap();
            hub.ack(1, "failed", true).await.send(Err(status)).unwrap();
            feed.send(Ok(activity("next"))).unwrap();
            hub.ack(1, "next", false).await.send(Ok(())).unwrap();
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(0, 2).await;
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn expired_fallback_does_not_reset_settlement_backoff() {
    let mut hub = Hub::new().await;
    let session = hub
        .session(1)
        .with_recovery_timer(|_| std::future::pending());
    let (run, handle) = worker_run();
    let mut delays = Vec::new();
    let worker = session.run_with(run, hub.factory(1), execute, async |delay| {
        delays.push(delay)
    });
    let (result, ()) = tokio::join!(worker, async {
        for base in [0, 2] {
            let (feed, _) = hub.opened(base).await;
            if base == 2 {
                feed.send(Ok(activity("lost"))).unwrap();
                hub.ack(base + 1, "lost", false)
                    .await
                    .send(Err(Status::invalid_argument("rejected")))
                    .unwrap();
                hub.ack(base + 1, "lost", true)
                    .await
                    .send(Err(Status::not_found("expired")))
                    .unwrap();
            }
            feed.send(Ok(activity("failed"))).unwrap();
            for abandon in [false, true] {
                hub.ack(base + 1, "failed", abandon)
                    .await
                    .send(Err(Status::unavailable("unconfirmed")))
                    .unwrap();
            }
            hub.released(base, 2).await;
        }
        let (_feed, _) = hub.opened(4).await;
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        hub.released(4, 2).await;
    });
    result.unwrap();
    assert_eq!(delays, [10, 20].map(Duration::from_millis));
}

#[tokio::test]
async fn expired_lease_releases_the_only_slot_without_retry_or_abandonment() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    let (run, handle) = worker_run();
    let worker = session.run_with(run, hub.factory(3), execute, immediate);
    let (result, ()) = tokio::join!(worker, async {
        let (feed, _) = hub.opened(0).await;
        for id in ["gone", "next"] {
            feed.send(Ok(activity(id))).unwrap()
        }
        hub.ack(1, "gone", false)
            .await
            .send(Err(Status::not_found("lease expired")))
            .unwrap();
        hub.ack(2, "next", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        hub.released(0, 4).await;
        assert!(hub.events.try_recv().is_err());
    });
    result.unwrap();
}

#[tokio::test]
async fn transient_and_authentication_failures_replace_the_group_and_retry_registration() {
    for auth in [false, true] {
        let mut hub = Hub::new().await;
        let session = hub.session(1);
        let (run, handle) = worker_run();
        let mut delays = vec![];
        let worker = session.run_with(run, hub.factory(1), execute, async |d| delays.push(d));
        let (result, ()) = tokio::join!(worker, async {
            let (feed, _) = hub.opened(0).await;
            if auth {
                *hub.sidecar.reject.lock().unwrap() = Some(Code::Unauthenticated);
                feed.send(Err(Status::unauthenticated("expired"))).unwrap();
            } else {
                feed.send(Err(Status::unavailable("disconnect"))).unwrap();
            }
            hub.released(0, 2).await;
            if auth {
                assert!(matches!(hub.event().await, Event::Hello(2)));
                hub.released(2, 2).await;
            }
            let base = if auth { 4 } else { 2 };
            let (again, _) = hub.opened(base).await;
            again.send(Ok(ping())).unwrap();
            again.send(Ok(activity("ok"))).unwrap();
            hub.ack(base + 1, "ok", false).await.send(Ok(())).unwrap();
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(base, 2).await;
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
        assert_eq!(
            delays,
            if auth {
                vec![Duration::from_millis(10), Duration::from_millis(20)]
            } else {
                vec![Duration::from_millis(10)]
            }
        );
    }
}

#[tokio::test]
async fn borrowed_stream_reopens_on_the_same_socket_and_both_channels_remain_usable() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    let intake = WorkerChannel::connect(&hub.endpoint).await.unwrap();
    let completion = WorkerChannel::connect(&hub.endpoint).await.unwrap();
    let (run, handle) = worker_run();
    let worker = session.run_with(
        run,
        async || {
            Ok(Connections::Borrowed(CompletionChannels::borrowed(
                &intake,
                &[Some(&completion)],
                None,
            )?))
        },
        execute,
        immediate,
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, _) = hub.opened(0).await;
        feed.send(Ok(ping())).unwrap();
        feed.send(Err(Status::unavailable("disconnect"))).unwrap();
        let (again, _) = hub.opened(0).await;
        again.send(Ok(activity("third"))).unwrap();
        hub.ack(1, "third", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    });
    result.unwrap();
    for (id, channel) in [&intake, &completion].into_iter().enumerate() {
        let mut stub = wire::task_hub_sidecar_service_client::TaskHubSidecarServiceClient::new(
            channel.channel(),
        );
        let mut req = Request::new(());
        req.metadata_mut()
            .insert("taskhub", "my-hub".parse().unwrap());
        stub.hello(req).await.unwrap();
        assert!(matches!(hub.event().await,Event::Hello(i) if i==id));
    }
    assert_eq!(hub.sidecar.peers.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn shutdown_abandons_queued_work_while_retaining_the_active_stream_lease() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    let (run, handle) = worker_run();
    let (started, mut starts) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let (read, mut reads) = mpsc::unbounded_channel();
    let session = session.with_idle_timer(move |_| {
        read.send(()).unwrap();
        std::future::pending()
    });
    let worker = session.run_with(
        run,
        hub.factory(1),
        move |item| {
            let gate = gate.clone();
            started.send(item.completion_token.clone()).unwrap();
            async move {
                gate.notified().await;
                execute(item).await
            }
        },
        immediate,
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, mut closed) = hub.opened(0).await;
        feed.send(Ok(activity("running"))).unwrap();
        assert_eq!(starts.recv().await.unwrap(), "running");
        feed.send(Ok(activity("queued"))).unwrap();
        // A following read proves that the listener accepted the queued delivery.
        for _ in 0..3 {
            reads.recv().await.unwrap()
        }
        handle.stop();
        hub.ack(1, "queued", true).await.send(Ok(())).unwrap();
        assert!(matches!(
            closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release.notify_one();
        hub.ack(1, "running", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.wait().await, WorkerExit::Drained);
        assert!(starts.try_recv().is_err());
        hub.released(0, 2).await;
        closed.await.unwrap();
    });
    result.unwrap();
}

#[tokio::test]
async fn stopping_during_execution_or_acknowledgement_keeps_the_server_lease_live() {
    for pending_ack in [false, true] {
        let mut hub = Hub::new().await;
        let (armed, mut timers) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
        let session = hub.session(1).with_idle_timer(move |_| {
            let (signal, expiry) = oneshot::channel();
            armed.send(signal).unwrap();
            async move {
                let _ = expiry.await;
            }
        });
        let (run, handle) = worker_run();
        let gate = Arc::new(tokio::sync::Notify::new());
        let release = gate.clone();
        let started = Arc::new(tokio::sync::Notify::new());
        let executing = started.clone();
        let worker = session.run_with(
            run,
            hub.factory(1),
            move |item| {
                let gate = gate.clone();
                executing.notify_one();
                async move {
                    gate.notified().await;
                    execute(item).await
                }
            },
            immediate,
        );
        let (result, ()) = tokio::join!(worker, async {
            let (feed, mut closed) = hub.opened(0).await;
            feed.send(Ok(activity("drain"))).unwrap();
            started.notified().await;
            let _initial = timers.recv().await.unwrap();
            let mut timer = timers.recv().await.unwrap();
            if !pending_ack {
                handle.stop()
            }
            release.notify_one();
            let ack = hub.ack(1, "drain", false).await;
            handle.stop();
            timer.closed().await;
            assert!(timer.send(()).is_err());
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            ack.send(Ok(())).unwrap();
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(0, 2).await;
            closed.await.unwrap();
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn silent_generations_escalate_until_a_ping_proves_the_stream_healthy() {
    for healthy in [false, true] {
        let mut hub = Hub::new().await;
        let (tick, mut ticks) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
        let session = hub.session(1).with_idle_timer(move |_| {
            let (trigger, wait) = oneshot::channel();
            tick.send(trigger).unwrap();
            async move {
                let _ = wait.await;
            }
        });
        let (run, handle) = worker_run();
        let mut delays = vec![];
        let worker = session.run_with(run, hub.factory(1), execute, async |delay| {
            delays.push(delay)
        });
        let (result, ()) = tokio::join!(worker, async {
            for i in 0..5 {
                let (feed, _) = hub.opened(2 * i).await;
                let mut timer = ticks.recv().await.unwrap();
                if healthy {
                    feed.send(Ok(ping())).unwrap();
                    let after = ticks.recv().await.unwrap();
                    assert!(timer.is_closed());
                    timer = after;
                }
                timer.send(()).unwrap();
                hub.released(2 * i, 2).await;
            }
            let (_feed, _) = hub.opened(10).await;
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
            hub.released(10, 2).await;
        });
        result.unwrap();
        let millis = if healthy {
            [10; 5]
        } else {
            [10, 20, 40, 80, 80]
        };
        assert_eq!(delays, millis.map(Duration::from_millis));
    }
}

#[tokio::test]
async fn failed_dials_share_the_streams_existing_backoff() {
    let mut hub = Hub::new().await;
    let session = Session::new(
        hub.client.clone(),
        "one-worker",
        Admission::new(
            WorkerOptions {
                reconnect_ns: (10_000_000, 40_000_000),
                orchestrations: 1000,
                ..Default::default()
            },
            Registry::default(),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let (run, handle) = worker_run();
    let mut open = hub.factory(1);
    let mut first = true;
    let mut delays = vec![];
    let stop = handle.clone();
    let worker = session.run_with(
        run,
        async || {
            if std::mem::take(&mut first) {
                open().await
            } else {
                Err(Status::unavailable("cannot dial").into())
            }
        },
        execute,
        async |delay| {
            delays.push(delay);
            if delays.len() == 4 {
                stop.stop()
            }
        },
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, _) = hub.opened(0).await;
        feed.send(Err(Status::unavailable("failed first stream")))
            .unwrap();
        hub.released(0, 2).await;
        assert_eq!(handle.wait().await, WorkerExit::Drained);
    });
    result.unwrap();
    assert_eq!(delays, [10, 20, 40, 40].map(Duration::from_millis));
}

#[tokio::test]
async fn silence_cancels_the_receiver_but_preserves_concurrent_scheduler_statuses() {
    for code in [
        None,
        Some(Code::Cancelled),
        Some(Code::PermissionDenied),
        Some(Code::Unauthenticated),
        Some(Code::Unavailable),
    ] {
        let (cancel, signal) = oneshot::channel();
        let read = async move {
            signal.await?;
            if let Some(code) = code {
                return Err(Status::new(code, "terminal").into());
            }
            let (sender, receiver) = oneshot::channel::<()>();
            drop(sender);
            receiver.await?;
            Ok(None)
        };
        let error = receive_until(read, std::future::ready(()), move || {
            cancel.send(()).unwrap()
        })
        .await
        .unwrap_err();
        match code {
            Some(Code::Cancelled) | None => assert_eq!(
                error.downcast_ref::<StreamEnd>(),
                Some(&StreamEnd::SilentDisconnect)
            ),
            Some(expected) => {
                let status = error.downcast_ref::<Status>().unwrap();
                assert_eq!(status.code(), expected);
                assert_eq!(status.message(), "terminal");
            }
        }
    }
}

#[tokio::test]
async fn second_disconnect_cannot_open_a_third_group_until_the_first_acknowledges() {
    let mut hub = Hub::new().await;
    let session = hub.session(1000);
    let (run, handle) = worker_run();
    let worker = session.run_with(run, hub.factory(3), execute, immediate);
    let (result, ()) = tokio::join!(worker, async {
        let (first, _) = hub.opened(0).await;
        first.send(Ok(activity("held"))).unwrap();
        let held = hub.ack(1, "held", false).await;
        first
            .send(Err(Status::unavailable("first disconnect")))
            .unwrap();
        let (second, _) = hub.opened(4).await;
        second
            .send(Err(Status::unavailable("second disconnect")))
            .unwrap();
        hub.released(4, 4).await;
        assert_eq!(hub.sidecar.peers.lock().unwrap().len(), 9);
        held.send(Ok(())).unwrap();
        hub.released(0, 4).await;
        let (_third, _) = hub.opened(8).await;
        assert_eq!(hub.sidecar.peers.lock().unwrap().len(), 13);
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        hub.released(8, 4).await;
        assert!(hub.events.try_recv().is_err());
    });
    result.unwrap();
}

#[tokio::test]
async fn a_pool_for_another_endpoint_is_rejected_before_hello() {
    let mut origin = Hub::new().await;
    let mut unrelated = Hub::new().await;
    let session = origin.session(1);
    let (run, handle) = worker_run();
    let error = session
        .run_with(run, unrelated.factory(1), execute, immediate)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("endpoint"));
    assert_eq!(handle.wait().await, WorkerExit::Failed);
    unrelated.released(0, 2).await;
    assert!(origin.events.try_recv().is_err());
    assert!(unrelated.events.try_recv().is_err());
}

#[tokio::test]
async fn run_context_stop_drains_running_work_on_the_shared_intake_transport() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    let (run, handle) = worker_run();
    let (stop, stopped) = oneshot::channel();
    let started = Arc::new(tokio::sync::Notify::new());
    let executing = started.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let ready = release.clone();
    let (armed, mut armed_rx) = mpsc::unbounded_channel();
    let session = session.with_idle_timer(move |_| {
        let (tx, rx) = oneshot::channel::<()>();
        armed.send(tx).unwrap();
        async move {
            let _ = rx.await;
        }
    });
    let worker = session.run_until(
        run,
        async || Ok(Connections::Fresh(0)),
        move |item| {
            executing.notify_one();
            let ready = ready.clone();
            async move {
                ready.notified().await;
                execute(item).await
            }
        },
        immediate,
        async { stopped.await.unwrap() },
        std::future::pending(),
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, mut closed) = hub.opened(0).await;
        let _initial = armed_rx.recv().await.unwrap();
        feed.send(Ok(activity("drain"))).unwrap();
        started.notified().await;
        let mut next = armed_rx.recv().await.unwrap();
        stop.send(()).unwrap();
        next.closed().await;
        assert!(matches!(
            closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release.notify_one();
        hub.ack(0, "drain", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.wait().await, WorkerExit::Drained);
        closed.await.unwrap();
        assert_eq!(hub.sidecar.peers.lock().unwrap().len(), 2);
        assert!(hub.events.try_recv().is_err());
    });
    result.unwrap();
}

#[tokio::test]
async fn forced_shutdown_releases_active_and_queued_slots_without_another_dispatch() {
    let mut hub = Hub::new().await;
    let (armed, mut read) = mpsc::unbounded_channel();
    let session = hub.session(2).with_idle_timer(move |_| {
        armed.send(()).unwrap();
        std::future::pending()
    });
    let (run, handle) = worker_run();
    let (cancel, signal) = oneshot::channel();
    let (called, mut calls) = mpsc::unbounded_channel();
    let worker = session.run_until(
        run,
        hub.factory(1),
        move |item| {
            called.send(item.completion_token).unwrap();
            std::future::pending::<Result<Settlement>>()
        },
        immediate,
        std::future::pending(),
        async { signal.await.unwrap() },
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, _) = hub.opened(0).await;
        for name in ["a1", "a2"] {
            feed.send(Ok(activity(name))).unwrap();
            assert_eq!(calls.recv().await.unwrap(), name);
        }
        for name in ["a3", "a4"] {
            feed.send(Ok(activity(name))).unwrap()
        }
        for _ in 0..5 {
            read.recv().await.unwrap()
        }
        cancel.send(()).unwrap();
        assert_eq!(handle.wait().await, WorkerExit::Cancelled);
        hub.released(0, 2).await;
        assert!(calls.try_recv().is_err());
        assert!(hub.events.try_recv().is_err());
    });
    assert_eq!(
        result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
        Code::Cancelled
    );
}

#[tokio::test]
async fn forced_shutdown_interrupts_retirement_without_opening_a_third_group() {
    let mut hub = Hub::new().await;
    let session = hub.session(1000);
    let (run, handle) = worker_run();
    let (cancel, signal) = oneshot::channel();
    let worker = session.run_until(
        run,
        hub.factory(3),
        execute,
        immediate,
        std::future::pending(),
        async { signal.await.unwrap() },
    );
    let (result, ()) = tokio::join!(worker, async {
        let (first, _) = hub.opened(0).await;
        first.send(Ok(activity("held"))).unwrap();
        let mut held = hub.ack(1, "held", false).await;
        first.send(Err(Status::unavailable("disconnect"))).unwrap();
        let (second, _) = hub.opened(4).await;
        second.send(Err(Status::unavailable("disconnect"))).unwrap();
        hub.released(4, 4).await;
        cancel.send(()).unwrap();
        assert_eq!(handle.wait().await, WorkerExit::Cancelled);
        hub.released(0, 4).await;
        held.closed().await;
        assert_eq!(hub.sidecar.peers.lock().unwrap().len(), 9);
        assert!(hub.events.try_recv().is_err());
    });
    assert_eq!(
        result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
        Code::Cancelled
    );
}

#[tokio::test]
async fn concurrent_completions_respect_per_socket_http2_stream_limits() {
    for (budget, task_count, expected, force) in [
        (0, 240, 99, false),
        (3, 240, 240, false),
        (3, 450, 300, true),
    ] {
        let mut hub = Hub::new().await;
        let session = hub.session(1000);
        let (run, handle) = worker_run();
        let (cancel, signal) = oneshot::channel();
        let (started, mut starts) = mpsc::unbounded_channel();
        let mut factory = hub.factory(3);
        let worker = session.run_until(
            run,
            async || {
                if budget == 0 {
                    Ok(Connections::Fresh(0))
                } else {
                    factory().await
                }
            },
            move |item| {
                started.send(item.completion_token.clone()).unwrap();
                execute(item)
            },
            immediate,
            std::future::pending(),
            async { signal.await.unwrap() },
        );
        let (result, ()) = tokio::join!(worker, async {
            let (feed, closed) = hub.opened(0).await;
            assert_eq!(*hub.sidecar.limits.lock().unwrap(), [1000]);
            for i in 0..task_count {
                feed.send(Ok(activity(&i.to_string()))).unwrap()
            }
            let mut tokens = std::collections::HashSet::new();
            for _ in 0..task_count {
                assert!(tokens.insert(starts.recv().await.unwrap()));
            }
            let mut counts = [0usize; 4];
            let mut held = vec![];
            for _ in 0..expected {
                let Event::Ack(id, token, false, ack) = hub.event().await else {
                    panic!("expected completion")
                };
                assert!(tokens.remove(&token));
                counts[id] += 1;
                held.push(ack);
            }
            assert_eq!(hub.sidecar.peers.lock().unwrap().len(), budget + 2);
            assert_eq!(
                counts,
                match (budget, force) {
                    (0, _) => [99, 0, 0, 0],
                    (_, false) => [0, 80, 80, 80],
                    (_, true) => [0, 100, 100, 100],
                }
            );
            assert!(hub.events.try_recv().is_err());
            if force {
                cancel.send(()).unwrap();
                assert_eq!(handle.wait().await, WorkerExit::Cancelled);
                for mut ack in held {
                    ack.closed().await;
                }
            } else {
                handle.stop();
                for ack in held {
                    ack.send(Ok(())).unwrap()
                }
                for _ in expected..task_count {
                    let Event::Ack(0, token, false, ack) = hub.event().await else {
                        panic!("unexpected transport")
                    };
                    assert!(tokens.remove(&token));
                    ack.send(Ok(())).unwrap();
                }
                assert!(tokens.is_empty());
                assert_eq!(handle.wait().await, WorkerExit::Drained);
            }
            closed.await.unwrap();
            // A forced stop cancels the queued completions too. On each connection,
            // hyper holds one request that waits for a free stream. The first reset
            // frees a stream, and hyper sends that request without a check of its
            // caller. It drops the later requests, whose callers are gone by then.
            // Each socket can thus deliver one more completion, the first of its item.
            let mut late_sockets = std::collections::HashSet::new();
            let mut late = |event| {
                let Event::Ack(id @ 1..=3, token, false, _) = event else {
                    panic!("unexpected event after shutdown")
                };
                assert!(force && tokens.remove(&token));
                assert!(late_sockets.insert(id), "two late completions on {id}");
            };
            let mut owners = vec![];
            while budget != 0 && owners.len() < 4 {
                match hub.event().await {
                    Event::Closed(id) => owners.push(id),
                    event => late(event),
                }
            }
            owners.sort_unstable();
            assert!(budget == 0 || owners == [0, 1, 2, 3]);
            let mut sockets = vec![];
            for _ in 0..=budget {
                sockets.push(hub.sockets.recv().await.unwrap())
            }
            sockets.sort_unstable();
            assert_eq!(sockets, (0..=budget).collect::<Vec<_>>());
            while let Ok(event) = hub.events.try_recv() {
                late(event);
            }
        });
        if force {
            assert_eq!(
                result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
                Code::Cancelled
            )
        } else {
            result.unwrap()
        }
    }
}

#[tokio::test]
async fn readiness_cancellation_rolls_back_both_reservations_before_registration() {
    let mut hub = Hub::new().await;
    let session = hub.session(1);
    let endpoint = hub.endpoint.clone();
    let events = hub.sidecar.events.clone();
    let (run, handle) = worker_run();
    let (cancel, signal) = oneshot::channel();
    let mut cancelled = Some(signal);
    let mut count = 0;
    let (dialing, mut dial) = mpsc::unbounded_channel();
    let worker = session.run_with(
        run,
        async || {
            let mut signal = cancelled.take().unwrap();
            let group = OwnedChannels::acquire(3, async || {
                let id = count;
                count += 1;
                let reservation: Arc<dyn ChannelOwner> = Arc::new(Owner(id, events.clone()));
                if id == 0 {
                    return ChannelAllocation {
                        channel: WorkerChannel::connect(&endpoint).await.map(Some),
                        owner: Some(reservation),
                    };
                }
                dialing.send(id).unwrap();
                durabletask::session_recovery::ready_channel(
                    reservation,
                    std::future::pending(),
                    async { (&mut signal).await.unwrap() },
                )
                .await
            })
            .await?;
            Ok(Connections::Owned(group))
        },
        execute,
        immediate,
    );
    let (result, ()) = tokio::join!(worker, async {
        assert_eq!(dial.recv().await.unwrap(), 1);
        cancel.send(()).unwrap();
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        hub.released(0, 2).await;
        assert!(hub.events.try_recv().is_err());
    });
    let error = result.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::Cancelled
    );
    assert!(format!("{error:#}").contains("did not become ready"));
    assert_eq!(count, 2);
}

#[tokio::test]
async fn recovery_fences_the_failed_generation_and_preserves_the_slow_lease() {
    for mode in ["drained", "deadline", "shutdown"] {
        let mut hub = Hub::new().await;
        let (tx, mut timers) = mpsc::unbounded_channel();
        let session = hub.session(3).with_recovery_timer(move |duration| {
            assert_eq!(duration, Duration::from_secs(30));
            let (tick, wait) = oneshot::channel();
            tx.send(tick).unwrap();
            async move {
                let _ = wait.await;
            }
        });
        let (run, handle) = worker_run();
        let submitted = Arc::new(tokio::sync::Notify::new());
        let slow = submitted.clone();
        let release = Arc::new(tokio::sync::Notify::new());
        let ready = release.clone();
        let worker = session.run_with(
            run,
            hub.factory(1),
            move |item| {
                let release = ready.clone();
                let slow = slow.clone();
                async move {
                    match item.completion_token.as_str() {
                        "slow" => {
                            slow.notify_one();
                            release.notified().await
                        }
                        "a" | "b" | "new" => {}
                        token => panic!("unexpected execution of {token}"),
                    }
                    execute(item).await
                }
            },
            immediate,
        );
        let (result, ()) = tokio::join!(worker, async {
            let (feed, mut closed) = hub.opened(0).await;
            feed.send(Ok(activity("slow"))).unwrap();
            submitted.notified().await;
            let mut abandons = vec![];
            for id in ["a", "b"] {
                feed.send(Ok(activity(id))).unwrap();
                hub.ack(1, id, false)
                    .await
                    .send(Err(Status::invalid_argument("failed completion")))
                    .unwrap();
                abandons.push(hub.ack(1, id, true).await);
            }
            if mode == "deadline" {
                feed.send(Ok(activity("waiting"))).unwrap()
            }
            for response in abandons {
                response
                    .send(Err(Status::unavailable("cannot abandon")))
                    .unwrap()
            }
            let mut deadline = timers.recv().await.unwrap();
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(hub.events.try_recv().is_err());
            if mode == "shutdown" {
                handle.stop();
                deadline.closed().await;
                assert!(matches!(
                    closed.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
            } else if mode == "drained" {
                feed.send(Ok(activity("racing"))).unwrap();
            } else {
                deadline.send(()).unwrap();
            }
            if mode == "deadline" {
                closed.await.unwrap();
                let (next, _) = hub.opened(2).await;
                release.notify_one();
                hub.ack(1, "slow", false)
                    .await
                    .send(Err(Status::invalid_argument("old completion")))
                    .unwrap();
                hub.ack(1, "slow", true)
                    .await
                    .send(Err(Status::unavailable("old abandonment")))
                    .unwrap();
                hub.released(0, 2).await;
                next.send(Ok(activity("new"))).unwrap();
                hub.ack(3, "new", false).await.send(Ok(())).unwrap();
                assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                hub.released(2, 2).await;
            } else {
                release.notify_one();
                hub.ack(1, "slow", false).await.send(Ok(())).unwrap();
                hub.released(0, 2).await;
                closed.await.unwrap();
                if mode == "drained" {
                    let (_next, _) = hub.opened(2).await;
                    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                    hub.released(2, 2).await;
                } else {
                    assert_eq!(handle.wait().await, WorkerExit::Drained)
                }
            }
            assert!(hub.events.try_recv().is_err());
            assert!(timers.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn acknowledgement_during_drain_resets_only_the_following_reconnect() {
    let mut hub = Hub::new().await;
    let (tx, mut timers) = mpsc::unbounded_channel();
    let session = hub.session(2).with_recovery_timer(move |_| {
        tx.send(()).unwrap();
        std::future::pending()
    });
    let (run, handle) = worker_run();
    let mut delays = vec![];
    let worker = session.run_with(run, hub.factory(1), execute, async |delay| {
        delays.push(delay)
    });
    let (result, ()) = tokio::join!(worker, async {
        for base in [0, 2, 4] {
            let (feed, _) = hub.opened(base).await;
            let slow = if base == 2 {
                feed.send(Ok(activity("slow"))).unwrap();
                Some(hub.ack(base + 1, "slow", false).await)
            } else {
                None
            };
            feed.send(Ok(activity("cannot-abandon"))).unwrap();
            for abandon in [false, true] {
                hub.ack(base + 1, "cannot-abandon", abandon)
                    .await
                    .send(Err(Status::unavailable("unconfirmed")))
                    .unwrap();
            }
            timers.recv().await.unwrap();
            if let Some(held) = slow {
                assert!(hub.events.try_recv().is_err());
                held.send(Ok(())).unwrap();
            }
            hub.released(base, 2).await;
        }
        let (_feed, _) = hub.opened(6).await;
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        hub.released(6, 2).await;
    });
    result.unwrap();
    assert_eq!(delays, [10, 20, 10].map(Duration::from_millis));
}

// Hold the actual decoded frame until the host has observed cancellation.
// No test supplies a replacement frame or status to the worker.
#[derive(Debug, PartialEq, Eq)]
enum Notice {
    Decoded(String),
    Cancelled,
    Returned,
    Settled,
    Unconfirmed(Code),
    Silent(Option<String>),
    Draining,
}
struct Handoff {
    events: mpsc::UnboundedSender<Notice>,
    release: Arc<tokio::sync::Notify>,
}
impl SessionObserver for Handoff {
    fn received(
        &self,
        frame: Result<Option<&wire::WorkItem>, &Status>,
        cancelled: oneshot::Receiver<()>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let label = match frame {
            Ok(Some(item)) if matches!(item.request, Some(Work::HealthPing(_))) => {
                "ping".to_owned()
            }
            Ok(Some(item)) => item.completion_token.clone(),
            Err(status) => format!("{:?}", status.code()),
            Ok(None) => return Box::pin(std::future::ready(())),
        };
        self.events.send(Notice::Decoded(label.clone())).unwrap();
        if !matches!(
            label.as_str(),
            "raced" | "buffered" | "InvalidArgument" | "ping"
        ) {
            return Box::pin(std::future::ready(()));
        }
        let events = self.events.clone();
        let release = self.release.clone();
        Box::pin(async move {
            if cancelled.await.is_ok() {
                events.send(Notice::Cancelled).unwrap();
                release.notified().await;
                events.send(Notice::Returned).unwrap();
            }
        })
    }
    fn recovery(&self, reason: Recovery<'_>) {
        let event = match reason {
            Recovery::SilentDisconnect(buffered) => {
                Notice::Silent(buffered.map(|item| item.completion_token.clone()))
            }
            Recovery::UnconfirmedAbandonment => Notice::Draining,
        };
        self.events.send(event).unwrap();
    }
    fn settlement(&self, outcome: Result<bool, &anyhow::Error>) {
        let notice = match outcome {
            Ok(true) => Notice::Settled,
            Ok(false) => panic!("unexpected lease expiry"),
            Err(error) => Notice::Unconfirmed(error.downcast_ref::<Status>().unwrap().code()),
        };
        self.events.send(notice).unwrap();
    }
}
struct Race {
    ticks: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
    signals: mpsc::UnboundedReceiver<Notice>,
    release: Arc<tokio::sync::Notify>,
}
impl Race {
    fn session(hub: &Hub, slots: i64) -> (Self, Session) {
        let (tx, ticks) = mpsc::unbounded_channel();
        let (events, signals) = mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let observer = Handoff {
            events,
            release: release.clone(),
        };
        let session = hub
            .session(slots)
            .with_observer(observer)
            .with_idle_timer(move |_| {
                let (expire, expired) = oneshot::channel();
                tx.send(expire).unwrap();
                async move {
                    let _ = expired.await;
                }
            })
            .with_recovery_timer(|_| std::future::pending());
        (
            Self {
                ticks,
                signals,
                release,
            },
            session,
        )
    }
    async fn notice(&mut self, expected: Notice) {
        assert_eq!(self.signals.recv().await, Some(expected));
    }
    async fn frame(&mut self, label: &str) -> oneshot::Sender<()> {
        let timer = self.ticks.recv().await.unwrap();
        self.notice(Notice::Decoded(label.into())).await;
        timer
    }
    async fn deliver(&mut self, feed: &Feed, name: &str) {
        feed.send(Ok(activity(name))).unwrap();
        let mut timer = self.frame(name).await;
        timer.closed().await;
    }
    async fn expire(&mut self, timer: oneshot::Sender<()>) {
        timer.send(()).unwrap();
        self.notice(Notice::Cancelled).await;
    }
    async fn finish(&mut self, token: &str) {
        self.release.notify_one();
        self.notice(Notice::Returned).await;
        self.notice(Notice::Silent(Some(token.into()))).await;
    }
}

#[tokio::test]
async fn permanent_trailer_survives_cooperative_deadline_and_stops_the_session() {
    let mut hub = Hub::new().await;
    let (mut race, session) = Race::session(&hub, 1);
    let (run, handle) = worker_run();
    let worker = session.run_with(run, hub.factory(1), execute, async |_| {
        panic!("permanent status must not reconnect")
    });
    let (result, ()) = tokio::join!(worker, async {
        let (feed, _) = hub.opened(0).await;
        feed.send(Err(Status::invalid_argument("invalid worker request")))
            .unwrap();
        let timer = race.frame("InvalidArgument").await;
        race.expire(timer).await;
        race.release.notify_one();
        race.notice(Notice::Returned).await;
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        hub.released(0, 2).await;
        assert!(hub.events.try_recv().is_err());
        assert!(race.signals.try_recv().is_err());
    });
    let error = result.unwrap_err();
    assert!(error.to_string().contains("non-retryable error"));
    assert!(!error.is::<StreamEnd>());
    let status = error.downcast_ref::<Status>().unwrap();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "invalid worker request");
}

#[tokio::test]
async fn cancelled_handoff_never_dispatches_or_abandons_a_raced_delivery() {
    for occupied in 0..=2 {
        let mut hub = Hub::new().await;
        let (mut race, session) = Race::session(&hub, 1);
        let (run, handle) = worker_run();
        let (start, mut started) = mpsc::unbounded_channel();
        let worker = session.run_with(
            run,
            hub.factory(1),
            move |item| {
                start.send(item.completion_token.clone()).unwrap();
                execute(item)
            },
            immediate,
        );
        let (result, ()) = tokio::join!(worker, async {
            let (feed, closed) = hub.opened(0).await;
            let held = if occupied > 0 {
                race.deliver(&feed, "running").await;
                assert_eq!(started.recv().await.as_deref(), Some("running"));
                Some(hub.ack(1, "running", false).await)
            } else {
                None
            };
            if occupied == 2 {
                race.deliver(&feed, "queued").await
            }
            feed.send(Ok(activity("raced"))).unwrap();
            let timer = race.frame("raced").await;
            race.expire(timer).await;
            closed.await.unwrap();
            assert!(started.try_recv().is_err());
            assert!(hub.events.try_recv().is_err());
            if occupied == 2 {
                // Stop with one running activity, a full waiting queue and a
                // cancelled receive still transferring its last frame.
                handle.stop();
            }
            race.finish("raced").await;
            match held {
                None => {
                    hub.released(0, 2).await;
                    let (_next, _) = hub.opened(2).await;
                    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                    hub.released(2, 2).await;
                }
                Some(ack) if occupied == 1 => {
                    let (_next, _) = hub.opened(2).await;
                    ack.send(Ok(())).unwrap();
                    race.notice(Notice::Settled).await;
                    hub.released(0, 2).await;
                    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                    hub.released(2, 2).await;
                }
                Some(ack) => {
                    ack.send(Ok(())).unwrap();
                    assert_eq!(handle.wait().await, WorkerExit::Drained);
                    race.notice(Notice::Settled).await;
                    hub.released(0, 2).await;
                }
            }
            assert!(started.try_recv().is_err());
            assert!(hub.events.try_recv().is_err());
        });
        result.unwrap();
    }
}

#[tokio::test]
async fn expired_queue_is_fenced_while_the_cancelled_read_is_still_returning() {
    let mut hub = Hub::new().await;
    let (mut race, session) = Race::session(&hub, 1);
    let (run, handle) = worker_run();
    let (start, mut started) = mpsc::unbounded_channel();
    let worker = session.run_with(
        run,
        hub.factory(1),
        move |item| {
            start.send(item.completion_token.clone()).unwrap();
            execute(item)
        },
        immediate,
    );
    let (result, ()) = tokio::join!(worker, async {
        let (feed, closed) = hub.opened(0).await;
        race.deliver(&feed, "running").await;
        assert_eq!(started.recv().await.as_deref(), Some("running"));
        let held = hub.ack(1, "running", false).await;
        race.deliver(&feed, "queued").await;
        feed.send(Ok(ping())).unwrap();
        let timer = race.frame("ping").await;
        race.expire(timer).await;
        closed.await.unwrap();
        held.send(Ok(())).unwrap();
        race.notice(Notice::Settled).await;
        assert!(started.try_recv().is_err());
        assert!(hub.events.try_recv().is_err());
        race.finish("").await;
        hub.released(0, 2).await;
        let (next, _) = hub.opened(2).await;
        race.deliver(&next, "fresh").await;
        assert_eq!(started.recv().await.as_deref(), Some("fresh"));
        hub.ack(3, "fresh", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        hub.released(2, 2).await;
        assert!(started.try_recv().is_err());
        assert!(hub.events.try_recv().is_err());
    });
    result.unwrap();
}

#[tokio::test]
async fn heartbeat_and_settlement_recovery_preserve_the_first_disconnect_cause() {
    for heartbeat_first in [true, false] {
        let mut hub = Hub::new().await;
        let (mut race, session) = Race::session(&hub, 2);
        let (run, handle) = worker_run();
        let (start, mut started) = mpsc::unbounded_channel();
        let worker = session.run_with(
            run,
            hub.factory(1),
            move |item| {
                start.send(item.completion_token.clone()).unwrap();
                execute(item)
            },
            immediate,
        );
        let (result, ()) = tokio::join!(worker, async {
            let (feed, mut closed) = hub.opened(0).await;
            race.deliver(&feed, "slow").await;
            let slow = hub.ack(1, "slow", false).await;
            race.deliver(&feed, "failure").await;
            hub.ack(1, "failure", false)
                .await
                .send(Err(Status::invalid_argument("cannot complete")))
                .unwrap();
            let failed = hub.ack(1, "failure", true).await;
            assert_eq!(started.recv().await.as_deref(), Some("slow"));
            assert_eq!(started.recv().await.as_deref(), Some("failure"));
            feed.send(Ok(activity("buffered"))).unwrap();
            let timer = race.frame("buffered").await;
            let fail = || {
                failed
                    .send(Err(Status::unavailable("cannot abandon")))
                    .unwrap()
            };
            if heartbeat_first {
                race.expire(timer).await;
                closed.await.unwrap();
                fail();
                race.notice(Notice::Unconfirmed(Code::Unavailable)).await;
                // A late failure cannot turn idle expiry into a settlement drain.
                race.finish("buffered").await;
                let (_next, _) = hub.opened(2).await;
                assert!(started.try_recv().is_err());
                slow.send(Ok(())).unwrap();
                race.notice(Notice::Settled).await;
                hub.released(0, 2).await;
                assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                hub.released(2, 2).await;
            } else {
                fail();
                race.notice(Notice::Unconfirmed(Code::Unavailable)).await;
                race.notice(Notice::Draining).await;
                // Expiry after the recovery request cannot interrupt the slow lease.
                timer.send(()).unwrap();
                assert!(matches!(
                    closed.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert!(hub.events.try_recv().is_err());
                slow.send(Ok(())).unwrap();
                race.notice(Notice::Settled).await;
                closed.await.unwrap();
                hub.released(0, 2).await;
                let (_next, _) = hub.opened(2).await;
                assert_eq!(handle.shutdown().await, WorkerExit::Drained);
                hub.released(2, 2).await;
            }
            assert!(started.try_recv().is_err());
            assert!(hub.events.try_recv().is_err());
            assert!(race.signals.try_recv().is_err());
        });
        result.unwrap();
    }
}

fn boom() -> Result<Settlement> {
    panic!("client 4711")
}
type Running = Pin<Box<dyn Future<Output = Result<Settlement>> + Send>>;

struct Errors(Arc<Mutex<Vec<String>>>);
impl SessionObserver for Errors {
    fn executor_error(&self, error: &anyhow::Error) {
        self.0.lock().unwrap().push(error.to_string());
        panic!("observer failed");
    }
}

#[tokio::test]
async fn executor_error_reaches_the_observer_and_waits_before_redelivery() {
    let mut hub = Hub::new().await;
    let errors = Arc::new(Mutex::new(Vec::new()));
    let session = hub
        .session(2)
        .with_observer(Errors(errors.clone()))
        .with_idle_timer(|_| std::future::pending());
    let (run, handle) = worker_run();
    let (failed, mut failing) = mpsc::unbounded_channel();
    let run_item = move |item: wire::WorkItem| -> Running {
        let failed = failed.clone();
        Box::pin(async move {
            if item.completion_token == "lease-bad" {
                failed.send(()).unwrap();
                bail!("customer text")
            }
            execute(item).await
        })
    };
    let worker = session.run_with(run, hub.factory(1), run_item, immediate);
    let script = async {
        let (feed, _closed) = hub.opened(0).await;
        // A blocking task stops the paused clock from advancing on its own.
        tokio::time::pause();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let guard = tokio::task::spawn_blocking(move || held.recv());
        for round in ["lease-1", "lease-2"] {
            feed.send(Ok(activity("lease-bad"))).unwrap();
            failing.recv().await.unwrap();
            tokio::time::advance(Duration::from_millis(999)).await;
            // Other work still runs, and its settlement overtakes the paced item.
            feed.send(Ok(activity(round))).unwrap();
            hub.ack(1, round, false).await.send(Ok(())).unwrap();
            tokio::time::advance(Duration::from_millis(2)).await;
            hub.ack(1, "lease-bad", true).await.send(Ok(())).unwrap();
        }
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        release.send(()).unwrap();
        guard.await.unwrap().unwrap();
    };
    let (result, ()) = tokio::join!(worker, script);
    result.unwrap();
    assert_eq!(*errors.lock().unwrap(), ["customer text", "customer text"]);
}

#[test]
fn executor_error_log_has_no_application_data() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "executor_error_reaches_the_observer_and_waits_before_redelivery",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let log = String::from_utf8(output.stderr).unwrap();
    assert_eq!(log.matches("activity executor failed").count(), 2, "{log}");
    for private in ["customer text", "lease-bad", "echo"] {
        assert!(!log.contains(private), "{log}");
    }
}

const ACTIVITY: &str = "activity executor panicked";
const TURN: &str = "orchestration executor panicked";
const ENTITY: &str = "entity executor panicked";

fn lock_request(entities: usize) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_type: Some(wire::history_event::EventType::EntityLockRequested(
            wire::EntityLockRequestedEvent {
                critical_section_id: "section".into(),
                lock_set: (1..=entities).map(|i| format!("@stock@{i}")).collect(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}
fn locked_turn(token: &str, lock: wire::HistoryEvent) -> wire::WorkItem {
    wire::WorkItem {
        completion_token: token.into(),
        request: Some(Work::OrchestratorRequest(wire::OrchestratorRequest {
            instance_id: "instance".into(),
            past_events: vec![lock],
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn a_panic_fails_only_its_own_item() {
    let mut hub = Hub::new().await;
    let errors = Arc::new(Mutex::new(Vec::new()));
    let session = hub.session(2).with_observer(Errors(errors.clone()));
    let (run, handle) = worker_run();
    let (release, held) = oneshot::channel::<()>();
    let held = Mutex::new(Some(held));
    let (started, mut running) = mpsc::unbounded_channel();
    let run_item = move |item: wire::WorkItem| -> Running {
        match item.completion_token.as_str() {
            "slow" => {
                let held = held.lock().unwrap().take().unwrap();
                started.send(()).unwrap();
                Box::pin(async move {
                    held.await?;
                    execute(item).await
                })
            }
            "next" => Box::pin(execute(item)),
            "call" => panic!("client 4711"),
            _ => Box::pin(async {
                tokio::task::yield_now().await;
                boom()
            }),
        }
    };
    let worker = session.run_with(run, hub.factory(1), run_item, async |_| {
        panic!("unexpected reconnect")
    });
    let legacy = wire::HistoryEvent {
        event_type: Some(wire::history_event::EventType::EventSent(
            wire::EventSentEvent {
                instance_id: "@stock@1".into(),
                name: "op".into(),
                input: Some(
                    r#"{"id":"6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b001","lockset":["@stock@1"]}"#
                        .into(),
                ),
            },
        )),
        ..Default::default()
    };
    let script = async {
        let (feed, _closed) = hub.opened(0).await;
        feed.send(Ok(activity("slow"))).unwrap();
        running.recv().await.unwrap();
        for item in [
            activity("call"),
            activity("poll"),
            locked_turn("turn", lock_request(1)),
            locked_turn("legacy", legacy),
            wire::WorkItem {
                completion_token: "entity".into(),
                request: Some(Work::EntityRequestV2(wire::EntityRequest {
                    instance_id: "@stock@1".into(),
                    ..Default::default()
                })),
            },
            activity("next"),
        ] {
            let token = item.completion_token.clone();
            feed.send(Ok(item)).unwrap();
            hub.ack(1, &token, false).await.send(Ok(())).unwrap();
        }
        release.send(()).unwrap();
        hub.ack(1, "slow", false).await.send(Ok(())).unwrap();
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    };
    let (result, script) = tokio::join!(
        worker,
        tokio::time::timeout(Duration::from_secs(10), script)
    );
    result.unwrap();
    script.unwrap();
    let failures = hub.sidecar.failures.lock().unwrap();
    let seen: Vec<_> = failures
        .iter()
        .map(|(token, f)| {
            (
                token.as_str(),
                f.error_type.as_str(),
                f.error_message.as_str(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("call", "TaskActivityPanic", ACTIVITY),
            ("poll", "TaskActivityPanic", ACTIVITY),
            ("turn", "OrchestratorPanic", TURN),
            ("legacy", "OrchestratorPanic", TURN),
            ("entity", "EntityBatchFailure", ENTITY),
        ]
    );
    // The host learns the kind of work. Only its panic hook sees the text.
    assert_eq!(
        *errors.lock().unwrap(),
        [ACTIVITY, ACTIVITY, TURN, TURN, ENTITY]
    );
}

#[tokio::test]
async fn a_panic_returns_a_turn_whose_locks_do_not_fit_the_completion() {
    let mut hub = Hub::new().await;
    let limits = WorkerLimits::default()
        .with_completion_bytes(65_536)
        .unwrap();
    let options = WorkerOptions {
        orchestrations: 1000,
        retry_attempts: 1,
        ..Default::default()
    };
    let admission = Admission::new(options, Registry::default(), None).unwrap();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let session = Session::new(
        hub.client.clone(),
        "one-worker",
        admission.with_limits(limits),
    )
    .unwrap()
    .with_observer(Errors(errors.clone()));
    let (run, handle) = worker_run();
    let run_item = |_| -> Running { Box::pin(async { boom() }) };
    let worker = session.run_with(run, hub.factory(1), run_item, immediate);
    let script = async {
        let (feed, _closed) = hub.opened(0).await;
        let item = locked_turn("turn", lock_request(2000));
        feed.send(Ok(item)).unwrap();
        hub.ack(1, "turn", true).await.send(Ok(())).unwrap();
        assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    };
    let (result, script) = tokio::join!(
        worker,
        tokio::time::timeout(Duration::from_secs(10), script)
    );
    script.unwrap();
    result.unwrap();
    let errors = errors.lock().unwrap();
    let [panicked, kept] = errors.as_slice() else {
        panic!("{errors:?}")
    };
    assert_eq!(panicked, TURN);
    assert!(kept.contains("entity locks"), "{kept}");
}
