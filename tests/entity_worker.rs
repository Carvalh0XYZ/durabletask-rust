//! Exercise subscription, execution and settlement over a loopback DTS service.
use durabletask::{
    Client, EntityId, Workflow,
    entity_dispatch::{EntityBatch, EntityRegistry},
    entity_worker::EntityWorker,
    wire::{
        self, history_event::EventType as Event, operation_result::ResultType as Outcome,
        work_item::Request as Delivery,
    },
    worker_drain::{WorkerExit, WorkerRun, worker_run},
};
use prost::Message;
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http, tokio_stream},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use tonic_prost::ProstCodec;

const MAX: usize = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);
const SIGNAL: &str = "01010101-0101-4010-8010-111111111111";
const CALL: &str = "02020202-0202-4020-8020-222222222222";
const DENY: &str = "\0__durabletask_reject_all__";

#[derive(Debug)]
enum Rpc {
    Hello,
    Open(wire::GetWorkItemsRequest),
    Complete(Box<wire::EntityBatchResult>),
    Abandon(String),
    Activity(String),
    Workflow(String),
}

#[derive(Clone)]
struct Sidecar {
    items: Arc<Vec<wire::WorkItem>>,
    calls: mpsc::Sender<Rpc>,
    reject_settlement: bool,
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
            if request
                .headers()
                .get("taskhub")
                .and_then(|h| h.to_str().ok())
                != Some("entity-test")
            {
                return Ok(Status::invalid_argument("missing hub").into_http());
            }
            macro_rules! unary {
                ($request:ty, $response:ty) => {
                    Grpc::new(ProstCodec::<$response, $request>::new())
                        .unary(service, request)
                        .await
                };
            }
            Ok(match request.uri().path() {
                "/TaskHubSidecarService/Hello" => unary!((), ()),
                "/TaskHubSidecarService/GetWorkItems" => {
                    Grpc::new(ProstCodec::<wire::WorkItem, wire::GetWorkItemsRequest>::new())
                        .server_streaming(service, request)
                        .await
                }
                "/TaskHubSidecarService/CompleteEntityTask" => {
                    unary!(wire::EntityBatchResult, wire::CompleteTaskResponse)
                }
                "/TaskHubSidecarService/AbandonTaskEntityWorkItem" => unary!(
                    wire::AbandonEntityTaskRequest,
                    wire::AbandonEntityTaskResponse
                ),
                "/TaskHubSidecarService/AbandonTaskActivityWorkItem" => unary!(
                    wire::AbandonActivityTaskRequest,
                    wire::AbandonActivityTaskResponse
                ),
                "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem" => unary!(
                    wire::AbandonOrchestrationTaskRequest,
                    wire::AbandonOrchestrationTaskResponse
                ),
                _ => Status::unimplemented("unexpected worker RPC").into_http(),
            })
        })
    }
}

macro_rules! record {
    ($request:ty, $response:ty, $body:ident, $call:expr) => {
        impl UnaryService<$request> for Sidecar {
            type Response = $response;
            type Future = BoxFuture<Response<Self::Response>, Status>;
            fn call(&mut self, request: Request<$request>) -> Self::Future {
                let $body = request.into_inner();
                let call = $call;
                let fail = self.reject_settlement && !matches!(call, Rpc::Hello);
                let sent = self.calls.try_send(call);
                Box::pin(async move {
                    sent.map_err(|_| Status::internal("extra RPC"))?;
                    if fail {
                        return Err(Status::unavailable("unknown acknowledgement"));
                    }
                    Ok(Response::new(Default::default()))
                })
            }
        }
    };
}
record!((), (), _hello, Rpc::Hello);
record!(
    wire::EntityBatchResult,
    wire::CompleteTaskResponse,
    body,
    Rpc::Complete(Box::new(body))
);
record!(
    wire::AbandonEntityTaskRequest,
    wire::AbandonEntityTaskResponse,
    body,
    Rpc::Abandon(body.completion_token)
);
record!(
    wire::AbandonActivityTaskRequest,
    wire::AbandonActivityTaskResponse,
    body,
    Rpc::Activity(body.completion_token)
);
record!(
    wire::AbandonOrchestrationTaskRequest,
    wire::AbandonOrchestrationTaskResponse,
    body,
    Rpc::Workflow(body.completion_token)
);

impl ServerStreamingService<wire::GetWorkItemsRequest> for Sidecar {
    type Response = wire::WorkItem;
    type ResponseStream = BoxStream<wire::WorkItem>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, request: Request<wire::GetWorkItemsRequest>) -> Self::Future {
        let items = self.items.as_ref().clone();
        let calls = self.calls.clone();
        Box::pin(async move {
            if request
                .metadata()
                .get("workerid")
                .and_then(|v| v.to_str().ok())
                != Some("worker")
            {
                return Err(Status::invalid_argument("missing workerid"));
            }
            calls
                .try_send(Rpc::Open(request.into_inner()))
                .map_err(|_| Status::internal("extra subscription"))?;
            let stream: Self::ResponseStream =
                Box::pin(tokio_stream::iter(items.into_iter().map(Ok)));
            Ok(Response::new(stream))
        })
    }
}

struct Fixture {
    client: Client,
    calls: mpsc::Receiver<Rpc>,
    progress: usize,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture(items: Vec<wire::WorkItem>, reject_settlement: bool) -> Fixture {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let (tx, calls) = mpsc::channel(12);
    let service = Sidecar {
        items: Arc::new(items),
        calls: tx,
        reject_settlement,
    };
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    let client = Client::emulator(port, "entity-test").await.unwrap();
    Fixture {
        client,
        calls,
        progress: 0,
        _server: server,
    }
}

fn require_send<T: Send>(value: T) -> T {
    value
}

impl Fixture {
    async fn run(
        &mut self,
        worker: &EntityWorker,
        run: WorkerRun,
        count: usize,
    ) -> anyhow::Result<()> {
        let limits =
            durabletask::streamed_history::WorkerLimits::default().with_completion_bytes(MAX)?;
        let progress = &mut self.progress;
        let work = worker.run(
            &mut self.client,
            "worker",
            Default::default(),
            limits,
            run,
            || {
                *progress += 1;
                *progress < count
            },
        );
        timeout(TIMEOUT, require_send(work)).await.unwrap()
    }

    fn subscription(&mut self) -> wire::GetWorkItemsRequest {
        assert!(matches!(self.calls.try_recv(), Ok(Rpc::Hello)));
        let Rpc::Open(req) = self.calls.try_recv().unwrap() else {
            panic!("missing subscription")
        };
        req
    }

    fn completion(&mut self) -> wire::EntityBatchResult {
        let Rpc::Complete(result) = self.calls.try_recv().unwrap() else {
            panic!("missing completion")
        };
        assert!(result.encoded_len() <= MAX);
        *result
    }

    fn finished(&mut self, count: usize) {
        assert_eq!(self.progress, count);
        assert!(
            self.calls.try_recv().is_err(),
            "unexpected second settlement"
        );
    }
}

fn item(token: &str, request: Delivery) -> wire::WorkItem {
    wire::WorkItem {
        request: Some(request),
        completion_token: token.into(),
    }
}

fn signal(id: &str) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_type: Some(Event::EntityOperationSignaled(
            wire::EntityOperationSignaledEvent {
                operation: "add".into(),
                request_id: id.into(),
                input: Some("1".into()),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn call(id: &str, caller: Option<&str>) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_type: Some(Event::EntityOperationCalled(
            wire::EntityOperationCalledEvent {
                operation: "add".into(),
                request_id: id.into(),
                input: Some("1".into()),
                parent_instance_id: caller.map(str::to_owned),
                parent_execution_id: Some("caller-execution".into()),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn batch(events: Vec<wire::HistoryEvent>) -> wire::EntityRequest {
    wire::EntityRequest {
        instance_id: "@counter@key".into(),
        operation_requests: events,
        ..Default::default()
    }
}

fn v2(req: wire::EntityRequest) -> wire::WorkItem {
    item("entity-token", Delivery::EntityRequestV2(req))
}

fn legacy() -> wire::WorkItem {
    let mut batch = wire::EntityBatchRequest {
        instance_id: "@counter@key".into(),
        entity_state: Some("6".into()),
        operations: vec![wire::OperationRequest {
            operation: "add".into(),
            request_id: SIGNAL.into(),
            input: Some("1".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    batch.properties.insert(
        format!("__durabletask.entity.signal.{SIGNAL}"),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::BoolValue(true)),
        },
    );
    item("legacy-token", Delivery::EntityRequest(batch))
}

fn worker(name: &str, calls: Arc<AtomicUsize>) -> EntityWorker {
    let mut registry = EntityRegistry::default();
    registry
        .register(name, move |ctx| {
            calls.fetch_add(1, Ordering::SeqCst);
            anyhow::ensure!(ctx.id().key() == "key" && ctx.operation() == "add");
            let next = ctx.state::<usize>()?.unwrap_or_default() + ctx.input::<usize>()?;
            ctx.set_state(&next)?;
            Ok(Some((next, ctx.is_signal())))
        })
        .unwrap();
    EntityWorker::new(registry).unwrap()
}

async fn single(worker: EntityWorker, delivery: wire::WorkItem) -> wire::EntityBatchResult {
    let mut f = fixture(vec![delivery], false).await;
    f.run(&worker, worker_run().0, 1).await.unwrap();
    f.subscription();
    let result = f.completion();
    f.finished(1);
    result
}

fn success(result: &wire::EntityBatchResult, index: usize) -> &str {
    let Some(Outcome::Success(op)) = &result.results[index].result_type else {
        panic!("operation failed")
    };
    op.result.as_deref().unwrap()
}

fn failure(result: &wire::EntityBatchResult, index: usize) -> &wire::OperationResultFailure {
    let Some(Outcome::Failure(op)) = &result.results[index].result_type else {
        panic!("unexpected success")
    };
    op
}

#[tokio::test]
async fn v2_routes_and_acknowledges_signals_and_calls() {
    let mut f = fixture(
        vec![
            item("", Delivery::HealthPing(Default::default())),
            item(
                "signal-token",
                Delivery::EntityRequestV2(batch(vec![signal(SIGNAL)])),
            ),
            item(
                "call-token",
                Delivery::EntityRequestV2(batch(vec![call(CALL, Some("caller"))])),
            ),
        ],
        false,
    )
    .await;
    let (run, handle) = worker_run();
    f.run(&worker("Counter", Default::default()), run, 2)
        .await
        .unwrap();
    assert_eq!(handle.wait().await, WorkerExit::Drained);
    f.subscription();
    let first = f.completion();
    assert_eq!(first.completion_token, "signal-token");
    assert_eq!(first.entity_state.as_deref(), Some("1"));
    assert_eq!(success(&first, 0), "[1,true]");
    assert_eq!(first.operation_infos.len(), 1);
    assert_eq!(first.operation_infos[0].request_id, SIGNAL);
    assert!(first.operation_infos[0].response_destination.is_none());
    let second = f.completion();
    assert_eq!(second.completion_token, "call-token");
    assert_eq!(second.entity_state.as_deref(), Some("1"));
    assert_eq!(success(&second, 0), "[1,false]");
    assert_eq!(second.operation_infos.len(), 1);
    assert_eq!(second.operation_infos[0].request_id, CALL);
    let caller = second.operation_infos[0]
        .response_destination
        .as_ref()
        .unwrap();
    assert_eq!(caller.instance_id, "caller");
    assert_eq!(caller.execution_id.as_deref(), Some("caller-execution"));
    f.finished(2);
}

#[tokio::test]
async fn invariant_filter_matches_its_own_delivery() {
    let mut req = batch(vec![signal(SIGNAL)]);
    req.instance_id = "@İstanbul@key".into();
    let mut f = fixture(vec![v2(req)], false).await;
    f.run(&worker("İstanbul", Default::default()), worker_run().0, 1)
        .await
        .unwrap();
    let open = f.subscription();
    assert_eq!(open.max_concurrent_entity_work_items, 1);
    assert_eq!(open.max_concurrent_activity_work_items, 0);
    assert_eq!(open.max_concurrent_orchestration_work_items, 0);
    assert!(open.capabilities.is_empty());
    let filters = open.work_item_filters.unwrap();
    assert_eq!(filters.orchestrations[0].name, DENY);
    assert_eq!(filters.activities[0].name, DENY);
    assert_eq!(filters.entities.len(), 1);
    assert_eq!(filters.entities[0].name, "İstanbul");
    assert_eq!(success(&f.completion(), 0), "[1,true]");
    f.finished(1);
}

#[test]
fn refuses_unrestricted_subscriptions() {
    assert!(EntityWorker::new(EntityRegistry::default()).is_err());
    for name in ["*", "foo*", "x\0y", "  "] {
        let mut registry = EntityRegistry::default();
        registry.register(name, |_| Ok(None::<()>)).unwrap();
        assert!(EntityWorker::new(registry).is_err());
    }
}

#[tokio::test]
async fn legacy_batches_require_opt_in() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut f = fixture(vec![legacy()], false).await;
    f.run(&worker("counter", Arc::clone(&calls)), worker_run().0, 1)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    f.subscription();
    assert!(matches!(f.calls.try_recv(), Ok(Rpc::Abandon(token)) if token == "legacy-token"));
    f.finished(0);
}

#[tokio::test]
async fn legacy_preserves_signal_property_and_state_without_v2_routes() {
    let result = single(
        worker("counter", Default::default()).with_legacy_batches(),
        legacy(),
    )
    .await;
    assert_eq!(result.completion_token, "legacy-token");
    assert!(result.operation_infos.is_empty());
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    assert_eq!(success(&result, 0), "[7,true]");
}

#[tokio::test]
async fn bad_batch_never_starts_even_the_first_operation() {
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker("counter", Arc::clone(&calls));
    for req in [
        batch(vec![signal(SIGNAL), signal("bad-id")]),
        batch(vec![signal(SIGNAL), call(CALL, None)]),
        batch(vec![signal(SIGNAL), Default::default()]),
        wire::EntityRequest {
            instance_id: "@wrong@key".into(),
            ..batch(vec![signal(SIGNAL)])
        },
        wire::EntityRequest {
            instance_id: "bad".into(),
            ..batch(vec![signal(SIGNAL)])
        },
    ] {
        let mut f = fixture(vec![v2(req)], false).await;
        f.run(&worker, worker_run().0, 1).await.unwrap_err();
        f.subscription();
        assert!(matches!(f.calls.try_recv(), Ok(Rpc::Abandon(token)) if token == "entity-token"));
        f.finished(0);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn empty_lease_cannot_execute_or_settle() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut f = fixture(
        vec![item(
            "",
            Delivery::EntityRequestV2(batch(vec![signal(SIGNAL)])),
        )],
        false,
    )
    .await;
    f.run(&worker("counter", Arc::clone(&calls)), worker_run().0, 1)
        .await
        .unwrap_err();
    f.subscription();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    f.finished(0);
}

struct WorkflowOnly;
impl Workflow for WorkflowOnly {
    const NAME: &'static str = "other";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(
        &self,
        _: &mut durabletask::Context<'_>,
        _: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        panic!("unexpected workflow")
    }
    fn activity(
        &self,
        _: &str,
        _: i32,
        _: &str,
        _: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        panic!("unexpected activity")
    }
}

#[tokio::test]
async fn default_worker_still_rejects_both_formats() {
    for delivery in [legacy(), v2(batch(vec![signal(SIGNAL)]))] {
        let token = delivery.completion_token.clone();
        let mut f = fixture(vec![delivery], false).await;
        timeout(
            TIMEOUT,
            f.client
                .work("worker", &WorkflowOnly, |_| panic!("unexpected progress")),
        )
        .await
        .unwrap()
        .unwrap_err();
        let open = f.subscription();
        assert_eq!(open.max_concurrent_entity_work_items, 0);
        assert_eq!(open.work_item_filters.unwrap().entities[0].name, DENY);
        assert!(matches!(f.calls.try_recv(), Ok(Rpc::Abandon(t)) if t == token));
        f.finished(0);
    }
}

#[tokio::test]
async fn foreign_deliveries_return_to_the_correct_queue() {
    for request in [
        Delivery::ActivityRequest(Default::default()),
        Delivery::OrchestratorRequest(Default::default()),
    ] {
        let activity = matches!(request, Delivery::ActivityRequest(_));
        let mut f = fixture(vec![item("foreign", request)], false).await;
        f.run(&worker("counter", Default::default()), worker_run().0, 1)
            .await
            .unwrap_err();
        f.subscription();
        match f.calls.try_recv().unwrap() {
            Rpc::Activity(t) if activity => assert_eq!(t, "foreign"),
            Rpc::Workflow(t) if !activity => assert_eq!(t, "foreign"),
            other => panic!("unexpected settlement {other:?}"),
        }
        f.finished(0);
    }
}

#[tokio::test]
async fn ambiguous_acknowledgements_never_trigger_another_settlement() {
    for complete in [false, true] {
        let delivery = if complete {
            v2(batch(vec![signal(SIGNAL)]))
        } else {
            legacy()
        };
        let mut f = fixture(vec![delivery], true).await;
        let (run, handle) = worker_run();
        let error = f
            .run(&worker("counter", Default::default()), run, 1)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        f.subscription();
        if complete {
            assert_eq!(f.completion().completion_token, "entity-token");
        } else {
            assert!(matches!(f.calls.try_recv(), Ok(Rpc::Abandon(t)) if t == "legacy-token"));
        }
        f.finished(0);
    }
}

#[tokio::test]
async fn stop_during_handler_drains_only_the_admitted_batch() {
    let (run, handle) = worker_run();
    let stop = handle.clone();
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", move |ctx| {
            stop.stop();
            let next = ctx.state::<u32>()?.unwrap_or_default() + 1;
            ctx.set_state(&next)?;
            Ok(Some(ctx.is_signal()))
        })
        .unwrap();
    let mut f = fixture(
        vec![
            v2(batch(vec![signal(SIGNAL), call(SIGNAL, Some("caller"))])),
            legacy(),
        ],
        false,
    )
    .await;
    f.run(&EntityWorker::new(registry).unwrap(), run, 2)
        .await
        .unwrap();
    assert_eq!(handle.wait().await, WorkerExit::Drained);
    f.subscription();
    let result = f.completion();
    assert_eq!(result.entity_state.as_deref(), Some("2"));
    assert_eq!(success(&result, 0), "true");
    assert_eq!(success(&result, 1), "false");
    assert!(result.operation_infos[0].response_destination.is_none());
    assert!(result.operation_infos[1].response_destination.is_some());
    f.finished(1);
}

fn assert_framework_failure(result: &wire::EntityBatchResult, message: &str) {
    assert_eq!(result.completion_token, "entity-token");
    assert!(
        result
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains(message)
    );
    assert!(
        result.results.is_empty() && result.actions.is_empty() && result.operation_infos.is_empty()
    );
    assert!(result.entity_state.is_none());
}

#[tokio::test]
async fn framework_error_discards_all_partial_effects() {
    let mut registry = EntityRegistry::default();
    registry
        .register_factory("counter", |_| {
            Ok(EntityBatch::new(|ctx| {
                ctx.set_state(&42)?;
                ctx.signal(&EntityId::new("other", "key")?, "receive", None, None)?;
                Ok(Some(42))
            })
            .with_close(|| anyhow::bail!("framework failed")))
        })
        .unwrap();
    let result = single(
        EntityWorker::new(registry).unwrap(),
        v2(batch(vec![signal(SIGNAL)])),
    )
    .await;
    assert_framework_failure(&result, "framework failed");
}

#[tokio::test]
async fn factory_panic_is_a_batch_failure() {
    let mut registry = EntityRegistry::default();
    registry
        .register_factory("counter", |_| panic!("executor panic"))
        .unwrap();
    let result = single(EntityWorker::new(registry).unwrap(), v2(batch(vec![]))).await;
    assert_framework_failure(&result, "executor panic");
}

#[tokio::test]
async fn operation_failure_rolls_back_only_its_own_changes() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            let before = ctx.state::<u32>()?.unwrap_or_default();
            ctx.set_state(&(before + 1))?;
            ctx.signal(&EntityId::new("other", "key")?, "record", None, None)?;
            anyhow::ensure!(!ctx.is_signal(), "failed write");
            Ok(Some(before))
        })
        .unwrap();
    let mut req = batch(vec![signal(SIGNAL), call(CALL, Some("caller"))]);
    req.entity_state = Some("7".into());
    let result = single(EntityWorker::new(registry).unwrap(), v2(req)).await;
    assert_eq!(
        failure(&result, 0)
            .failure_details
            .as_ref()
            .unwrap()
            .error_message,
        "failed write"
    );
    assert_eq!(success(&result, 1), "7");
    assert_eq!(result.entity_state.as_deref(), Some("8"));
    assert_eq!(result.actions.len(), 1);
    assert_eq!(result.operation_infos[1].request_id, CALL);
}

async fn oversized(count: usize, bytes: usize, huge_errors: bool) -> wire::EntityBatchResult {
    let ids: Vec<_> = (0..count)
        .map(|i| uuid::Uuid::from_u128(i as u128 + 1).to_string())
        .collect();
    let mut req = batch(ids.iter().map(|id| signal(id)).collect());
    req.entity_state = Some("s".repeat(bytes));
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", move |ctx| {
            if huge_errors {
                anyhow::bail!("{}", "e".repeat(MAX / 2))
            }
            ctx.set_raw_state("n".repeat(MAX));
            ctx.signal(&EntityId::new("other", "key")?, "skip", None, None)?;
            Ok(None::<()>)
        })
        .unwrap();
    let result = single(EntityWorker::new(registry).unwrap(), v2(req)).await;
    assert_eq!(result.completion_token, "entity-token");
    assert_eq!(result.entity_state, Some("s".repeat(bytes)));
    assert!(result.failure_details.is_none());
    assert!(result.actions.is_empty());
    assert_eq!(result.results.len(), count);
    assert_eq!(result.operation_infos.len(), count);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(&result.operation_infos[i].request_id, id);
        assert!(result.operation_infos[i].response_destination.is_none());
        let details = failure(&result, i).failure_details.as_ref().unwrap();
        assert_eq!(details.error_type, "EntityResultTooLarge");
        assert!(details.is_non_retriable);
    }
    result
}

#[tokio::test]
async fn huge_operation_errors_fit_after_compaction() {
    oversized(4, MAX - 4096, true).await;
}

#[tokio::test]
async fn compact_failure_omits_repeated_diagnostics() {
    let result = oversized(100, 48 * 1024, false).await;
    for i in 0..100 {
        let op = failure(&result, i);
        assert!(
            op.failure_details
                .as_ref()
                .unwrap()
                .error_message
                .is_empty()
        );
        assert!(op.start_time_utc.is_some());
    }
}

#[tokio::test]
async fn tight_budget_removes_optional_timestamps() {
    let result = oversized(100, 55 * 1024, false).await;
    for i in 0..100 {
        let op = failure(&result, i);
        assert!(op.start_time_utc.is_none() && op.end_time_utc.is_none());
    }
}

#[tokio::test]
async fn fitting_failure_keeps_its_retryability() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            anyhow::ensure!(ctx.request_id() != SIGNAL, "retry me");
            ctx.set_state(&9)?;
            Ok(Some("x".repeat(MAX)))
        })
        .unwrap();
    let result = single(
        EntityWorker::new(registry).unwrap(),
        v2(batch(vec![signal(SIGNAL), signal(CALL)])),
    )
    .await;
    assert!(result.entity_state.is_none());
    assert_eq!(result.operation_infos[0].request_id, SIGNAL);
    assert_eq!(result.operation_infos[1].request_id, CALL);
    let kept = failure(&result, 0).failure_details.as_ref().unwrap();
    assert_eq!(kept.error_type, "RustError");
    assert_eq!(kept.error_message, "retry me");
    assert!(!kept.is_non_retriable);
    let replaced = failure(&result, 1).failure_details.as_ref().unwrap();
    assert_eq!(replaced.error_type, "EntityResultTooLarge");
    assert!(replaced.is_non_retriable);
}

#[tokio::test]
async fn unrepresentable_rollback_abandons_without_losing_routes() {
    let mut req = batch(vec![call(CALL, Some("caller"))]);
    req.entity_state = Some("s".repeat(MAX));
    let mut registry = EntityRegistry::default();
    registry.register("counter", |_| Ok(None::<()>)).unwrap();
    let mut f = fixture(vec![v2(req)], false).await;
    f.run(&EntityWorker::new(registry).unwrap(), worker_run().0, 1)
        .await
        .unwrap_err();
    f.subscription();
    assert!(matches!(f.calls.try_recv(), Ok(Rpc::Abandon(t)) if t == "entity-token"));
    f.finished(0);
}
