//! In-process tonic transport for durabletask-go/durabletasktest/host.go (licenses/go.txt).
//! The generated client and tonic server exchange gRPC frames without a socket.
//! Workers consume the same leases and commit to the same store as [LocalHost].
use super::{LocalHost, status, terminal};
use crate::{
    resilience::WorkerPolicy,
    scheduler_client::RegistryWorker,
    streamed_history::{StreamError, WorkerLimits},
    task_registry::TaskRegistry,
    wire::{
        self, task_hub_sidecar_service_client::TaskHubSidecarServiceClient,
        work_item::Request as Work,
    },
    worker_drain::worker_run,
    worker_filters::{RetryScope, Settlement, WorkerIntake, WorkerIo, transient_worker_error},
    worker_options::WorkerOptions,
};
use anyhow::{Context as _, bail};
use std::{
    convert::Infallible,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http, tokio_stream::Stream},
    server::{Grpc, ServerStreamingService, UnaryService},
};
use tonic_prost::ProstCodec;

const WORK: &str = "/TaskHubSidecarService/GetWorkItems";

/// Points at which an interceptor can observe or interrupt an RPC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Before dispatch. Returning a status prevents the service operation.
    Request,
    /// After successful unary dispatch or stream establishment.
    Response,
    /// After decoding a leased worker message, before passing it to admission.
    Receive,
}
type Hook = Arc<dyn Fn(&str, Phase) -> Result<(), Status> + Send + Sync>;
type Connector = Arc<dyn Fn() -> Result<Endpoint, Status> + Send + Sync>;

/// Options for one role. Each new connection gets the entire interceptor chain.
#[derive(Clone, Default)]
#[must_use]
pub struct DialOptions {
    dialer: Option<Connector>,
    observers: Vec<Arc<dyn Fn() + Send + Sync>>,
    hooks: Vec<Hook>,
}
impl DialOptions {
    /// Set the destination for a standalone connection. LocalHost replaces it.
    pub fn with_dialer(
        mut self,
        dialer: impl Fn() -> Result<Endpoint, Status> + Send + Sync + 'static,
    ) -> Self {
        self.dialer = Some(Arc::new(dialer));
        self
    }
    /// Run on every successful connection, including worker replacements.
    pub fn on_connect(mut self, f: impl Fn() + Send + Sync + 'static) -> Self {
        self.observers.push(Arc::new(f));
        self
    }
    /// Append a hook receiving the full gRPC path. Response hooks unwind in reverse.
    pub fn intercept(
        mut self,
        f: impl Fn(&str, Phase) -> Result<(), Status> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.push(Arc::new(f));
        self
    }
    /// Open a standalone generated sidecar client using the selected endpoint.
    ///
    /// # Errors
    /// Reports an absent or failed dialer.
    pub fn connect(&self) -> Result<Rpc, Status> {
        let dial = self
            .dialer
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("no local dialer"))?;
        let endpoint = dial()?;
        for observer in &self.observers {
            observer();
        }
        Ok(Rpc::new(LocalChannel {
            endpoint,
            hooks: self.hooks.clone(),
        }))
    }
    fn bind(self, target: Endpoint) -> Self {
        self.with_dialer(move || Ok(target.clone()))
    }
}

/// An isolated scheduler shared by connections to the same local service.
#[derive(Clone)]
pub struct Endpoint {
    host: Arc<Mutex<LocalHost>>,
    streams: Arc<AtomicU64>,
}
impl Endpoint {
    /// Take ownership of the host, including existing instances and pending work.
    #[must_use]
    pub fn new(host: LocalHost) -> Self {
        Self {
            host: Arc::new(Mutex::new(host)),
            streams: Arc::new(AtomicU64::new(1)),
        }
    }
    fn lock(&self) -> Result<MutexGuard<'_, LocalHost>, Status> {
        self.host
            .lock()
            .map_err(|_| Status::internal("local host poisoned"))
    }
}

/// Generated sidecar RPCs over a local connection.
pub type Rpc = TaskHubSidecarServiceClient<LocalChannel>;

/// A management connection and a worker connection factory for one host.
pub struct GrpcHost {
    client: Rpc,
    worker: DialOptions,
    limits: WorkerLimits,
}
impl LocalHost {
    /// Bind both roles to this scheduler, overriding caller-supplied dialers.
    ///
    /// # Errors
    /// Propagates errors opening the management connection.
    pub fn grpc(self, client: DialOptions, worker: DialOptions) -> Result<GrpcHost, Status> {
        let limits = self.worker_limits;
        let target = Endpoint::new(self);
        Ok(GrpcHost {
            client: client.bind(target.clone()).connect()?,
            worker: worker.bind(target),
            limits,
        })
    }
}
impl GrpcHost {
    /// Clone the existing management connection without dialing again.
    #[must_use]
    pub fn client(&self) -> Rpc {
        self.client.clone()
    }

    /// Drive registry work concurrently with a client operation, then drain.
    /// Each transient intake failure consumes one of the allowed reconnects.
    /// Client operations and failed settlements are never replayed by this loop.
    ///
    /// # Errors
    /// Propagates application, dispatch, settlement and exhausted intake errors.
    pub async fn run<T>(
        &self,
        tasks: &TaskRegistry,
        mut reconnects: usize,
        operation: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::pin!(operation);
        let id = uuid::Uuid::new_v4().to_string();
        let worker = RegistryWorker::new(tasks).with_limits(self.limits);
        loop {
            let mut link = Worker {
                rpc: self.worker.connect()?,
                hooks: self.worker.hooks.clone(),
            };
            let (run, handle) = worker_run();
            let options = WorkerOptions {
                orchestrations: 1,
                activities: 1,
                entities: 1,
                ..Default::default()
            };
            let drive = worker.run(&mut link, &id, options, run, |_| true);
            tokio::pin!(drive);
            tokio::select! {
                biased;
                result = &mut drive => {
                    let Err(error) = result else {
                        bail!("local work stream ended before client operation")
                    };
                    let transient = error.downcast_ref::<StreamError>()
                        .is_some_and(|e| transient_worker_error(e, RetryScope::Intake));
                    if reconnects == 0 || !transient {
                        return Err(error);
                    }
                    reconnects -= 1;
                }
                result = &mut operation => {
                    handle.stop();
                    drive.await?;
                    return result;
                }
            }
        }
    }
}

/// A tonic service transport. Each call crosses both protobuf codecs.
#[derive(Clone)]
pub struct LocalChannel {
    endpoint: Endpoint,
    hooks: Vec<Hook>,
}
impl Service<http::Request<Body>> for LocalChannel {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let path = request.uri().path().to_owned();
        let hooks = self.hooks.clone();
        let service = Sidecar {
            endpoint: self.endpoint.clone(),
            wait: path == "/TaskHubSidecarService/WaitForInstanceCompletion",
        };
        Box::pin(async move {
            for hook in &hooks {
                if let Err(e) = hook(&path, Phase::Request) {
                    return Ok(e.into_http());
                }
            }
            macro_rules! unary {
                ($input:ty,$output:ty) => {
                    Grpc::new(ProstCodec::<$output, $input>::new())
                        .unary(service, request)
                        .await
                };
            }
            let response = match path.as_str() {
                "/TaskHubSidecarService/Hello" => unary!((), ()),
                "/TaskHubSidecarService/StartInstance" => {
                    unary!(wire::CreateInstanceRequest, wire::CreateInstanceResponse)
                }
                "/TaskHubSidecarService/GetInstance"
                | "/TaskHubSidecarService/WaitForInstanceCompletion" => {
                    unary!(wire::GetInstanceRequest, wire::GetInstanceResponse)
                }
                "/TaskHubSidecarService/StreamInstanceHistory" => {
                    Grpc::new(ProstCodec::<
                        wire::HistoryChunk,
                        wire::StreamInstanceHistoryRequest,
                    >::new())
                    .server_streaming(service, request)
                    .await
                }
                WORK => {
                    Grpc::new(ProstCodec::<wire::WorkItem, wire::GetWorkItemsRequest>::new())
                        .server_streaming(service, request)
                        .await
                }
                "/TaskHubSidecarService/CompleteOrchestratorTask" => {
                    unary!(wire::OrchestratorResponse, wire::CompleteTaskResponse)
                }
                "/TaskHubSidecarService/CompleteActivityTask" => {
                    unary!(wire::ActivityResponse, wire::CompleteTaskResponse)
                }
                "/TaskHubSidecarService/CompleteEntityTask" => {
                    unary!(wire::EntityBatchResult, wire::CompleteTaskResponse)
                }
                "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem" => unary!(
                    wire::AbandonOrchestrationTaskRequest,
                    wire::AbandonOrchestrationTaskResponse
                ),
                "/TaskHubSidecarService/AbandonTaskActivityWorkItem" => unary!(
                    wire::AbandonActivityTaskRequest,
                    wire::AbandonActivityTaskResponse
                ),
                "/TaskHubSidecarService/AbandonTaskEntityWorkItem" => unary!(
                    wire::AbandonEntityTaskRequest,
                    wire::AbandonEntityTaskResponse
                ),
                _ => return Ok(Status::unimplemented("unsupported local RPC").into_http()),
            };
            if !response.headers().contains_key("grpc-status") {
                for hook in hooks.iter().rev() {
                    if let Err(e) = hook(&path, Phase::Response) {
                        return Ok(e.into_http());
                    }
                }
            }
            Ok(response)
        })
    }
}

struct Sidecar {
    endpoint: Endpoint,
    wait: bool,
}
macro_rules! unary_handler {
    ($input:ty,$output:ty,|$host:ident,$body:ident| $action:block) => {
        impl UnaryService<$input> for Sidecar {
            type Response = $output;
            type Future = BoxFuture<Response<$output>, Status>;
            fn call(&mut self, req: Request<$input>) -> Self::Future {
                let endpoint = self.endpoint.clone();
                Box::pin(async move {
                    let $body = req.into_inner();
                    let $host = &mut *endpoint.lock()?;
                    let reply: $output = $action;
                    Ok(Response::new(reply))
                })
            }
        }
    };
}
unary_handler!((), (), |_host, _body| {});
unary_handler!(
    wire::CreateInstanceRequest,
    wire::CreateInstanceResponse,
    |host, body| {
        let instance_id = body.instance_id.clone();
        host.start(body).map_err(status)?;
        wire::CreateInstanceResponse { instance_id }
    }
);
unary_handler!(
    wire::OrchestratorResponse,
    wire::CompleteTaskResponse,
    |host, body| {
        host.complete(body).map_err(status)?;
        Default::default()
    }
);
unary_handler!(
    wire::ActivityResponse,
    wire::CompleteTaskResponse,
    |host, body| {
        host.complete_activity(body).map_err(status)?;
        Default::default()
    }
);
unary_handler!(
    wire::EntityBatchResult,
    wire::CompleteTaskResponse,
    |host, body| {
        host.complete_entity(body).map_err(status)?;
        Default::default()
    }
);
unary_handler!(
    wire::AbandonOrchestrationTaskRequest,
    wire::AbandonOrchestrationTaskResponse,
    |host, body| {
        host.abandon(&body.completion_token).map_err(status)?;
        Default::default()
    }
);
unary_handler!(
    wire::AbandonActivityTaskRequest,
    wire::AbandonActivityTaskResponse,
    |host, body| {
        host.abandon_activity(&body.completion_token)
            .map_err(status)?;
        Default::default()
    }
);
unary_handler!(
    wire::AbandonEntityTaskRequest,
    wire::AbandonEntityTaskResponse,
    |host, body| {
        host.abandon_entity(&body.completion_token)
            .map_err(status)?;
        Default::default()
    }
);

impl UnaryService<wire::GetInstanceRequest> for Sidecar {
    type Response = wire::GetInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, req: Request<wire::GetInstanceRequest>) -> Self::Future {
        let endpoint = self.endpoint.clone();
        let wait = self.wait;
        Box::pin(async move {
            let query = req.into_inner();
            let mut changes = endpoint.lock()?.subscribe_work();
            loop {
                let mut state = match endpoint.lock()?.metadata(&query.instance_id) {
                    Ok(row) => row,
                    Err(tonic::Code::NotFound) if !wait => {
                        return Ok(Response::new(Default::default()));
                    }
                    Err(code) => return Err(status(code)),
                };
                if !wait || terminal(state.orchestration_status()) {
                    if !query.get_inputs_and_outputs {
                        state.input = None;
                        state.output = None;
                    }
                    return Ok(Response::new(wire::GetInstanceResponse {
                        exists: true,
                        orchestration_state: Some(state),
                    }));
                }
                changes
                    .changed()
                    .await
                    .map_err(|_| Status::unavailable("local host closed"))?;
            }
        })
    }
}

struct Leases {
    endpoint: Endpoint,
    id: u64,
    pending: Option<BoxFuture<wire::WorkItem, Status>>,
}
impl Drop for Leases {
    fn drop(&mut self) {
        if let Ok(mut host) = self.endpoint.lock() {
            host.close_stream(self.id);
        }
    }
}
impl Stream for Leases {
    type Item = Result<wire::WorkItem, Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let next = this
            .pending
            .get_or_insert_with(|| Box::pin(next_lease(this.endpoint.clone(), this.id)));
        let result = std::task::ready!(next.as_mut().poll(cx));
        this.pending = None;
        Poll::Ready(Some(result))
    }
}

async fn next_lease(endpoint: Endpoint, stream: u64) -> Result<wire::WorkItem, Status> {
    let mut changes = endpoint.lock()?.subscribe_work();
    loop {
        {
            let mut host = endpoint.lock()?;
            let mut ids: Vec<_> = host.store.instances.keys().cloned().collect();
            ids.sort_unstable();
            let item = ids
                .iter()
                .find_map(|id| host.lease(id, stream))
                .or_else(|| host.lease_activity(stream))
                .or_else(|| host.lease_entity(stream))
                // Entity control messages can make a previously blocked turn runnable.
                .or_else(|| ids.iter().find_map(|id| host.lease(id, stream)));
            if let Some(item) = item {
                return Ok(item);
            }
        }
        changes
            .changed()
            .await
            .map_err(|_| Status::unavailable("local host closed"))?;
    }
}
impl ServerStreamingService<wire::GetWorkItemsRequest> for Sidecar {
    type Response = wire::WorkItem;
    type ResponseStream = BoxStream<wire::WorkItem>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, req: Request<wire::GetWorkItemsRequest>) -> Self::Future {
        let endpoint = self.endpoint.clone();
        Box::pin(async move {
            if req.into_inner().work_item_filters.is_some() {
                return Err(Status::unimplemented(
                    "local streams require unrestricted delivery",
                ));
            }
            let id = endpoint.streams.fetch_add(1, Ordering::Relaxed);
            let stream: Self::ResponseStream = Box::pin(Leases {
                endpoint,
                id,
                pending: None,
            });
            Ok(Response::new(stream))
        })
    }
}

impl ServerStreamingService<wire::StreamInstanceHistoryRequest> for Sidecar {
    type Response = wire::HistoryChunk;
    type ResponseStream = BoxStream<wire::HistoryChunk>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
    fn call(&mut self, request: Request<wire::StreamInstanceHistoryRequest>) -> Self::Future {
        let endpoint = self.endpoint.clone();
        Box::pin(async move {
            let mut chunks = Vec::new();
            endpoint
                .lock()?
                .stream_history(request.get_ref(), |chunk| {
                    chunks.push(Ok(chunk));
                    Ok(())
                })
                .map_err(status)?;
            let stream: Self::ResponseStream = Box::pin(tonic::codegen::tokio_stream::iter(chunks));
            Ok(Response::new(stream))
        })
    }
}

struct Worker {
    rpc: Rpc,
    hooks: Vec<Hook>,
}
struct Intake {
    stream: tonic::Streaming<wire::WorkItem>,
    hooks: Vec<Hook>,
}
impl WorkerIntake for Worker {
    type Stream = Intake;
    async fn open(
        &mut self,
        id: &str,
        request: wire::GetWorkItemsRequest,
        policy: WorkerPolicy,
    ) -> anyhow::Result<Intake> {
        let mut hello = Request::new(());
        hello.set_timeout(policy.hello_timeout());
        self.rpc.hello(hello).await.map_err(StreamError::from)?;
        let mut req = Request::new(request);
        req.metadata_mut().insert("workerid", id.parse()?);
        let stream = self
            .rpc
            .get_work_items(req)
            .await
            .map_err(StreamError::from)?
            .into_inner();
        Ok(Intake {
            stream,
            hooks: self.hooks.clone(),
        })
    }
    async fn receive(
        intake: &mut Intake,
        policy: WorkerPolicy,
    ) -> anyhow::Result<Option<wire::WorkItem>> {
        let read = intake.stream.message();
        let next = match policy.idle_timeout() {
            Some(limit) => tokio::time::timeout(limit, read)
                .await
                .map_err(|_| StreamError::Silent)?,
            None => read.await,
        }
        .map_err(StreamError::from)?;
        if next.is_some() {
            for hook in &intake.hooks {
                hook(WORK, Phase::Receive).map_err(StreamError::from)?;
            }
        }
        Ok(next)
    }
}
impl WorkerIo for Worker {
    async fn history(
        &mut self,
        request: wire::OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> anyhow::Result<wire::OrchestratorRequest> {
        Ok(limits
            .assemble(request, policy, |body| async move {
                Ok(self.rpc.stream_instance_history(body).await?.into_inner())
            })
            .await?)
    }
    async fn settle(&mut self, reply: Settlement) -> anyhow::Result<()> {
        match reply {
            Settlement::Orchestration(body) => {
                self.rpc.complete_orchestrator_task(body).await?;
            }
            Settlement::Activity(body) => {
                self.rpc.complete_activity_task(body).await?;
            }
            Settlement::Entity(body) => {
                self.rpc.complete_entity_task(body).await?;
            }
            Settlement::Abandon(item) => {
                let completion_token = item.completion_token;
                match item.request.context("empty local work item")? {
                    Work::OrchestratorRequest(_) => {
                        self.rpc
                            .abandon_task_orchestrator_work_item(
                                wire::AbandonOrchestrationTaskRequest { completion_token },
                            )
                            .await?;
                    }
                    Work::ActivityRequest(_) => {
                        self.rpc
                            .abandon_task_activity_work_item(wire::AbandonActivityTaskRequest {
                                completion_token,
                            })
                            .await?;
                    }
                    Work::EntityRequest(_) | Work::EntityRequestV2(_) => {
                        self.rpc
                            .abandon_task_entity_work_item(wire::AbandonEntityTaskRequest {
                                completion_token,
                            })
                            .await?;
                    }
                    Work::HealthPing(_) => {}
                }
            }
        }
        Ok(())
    }
}
