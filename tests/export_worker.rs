//! Drive the export worker over gRPC against a small in-memory scheduler.
use anyhow::{Result, bail};
use durabletask::{
    Client, HistoryQuery, Workflow,
    export_client::{
        storage::{ExportObject, ExportSink, ExportUpload},
        worker::{ExportHistoryWorker, ExportProgress},
    },
    resilience::StreamEnd,
    streamed_history::WorkerLimits,
    wire::{
        self, HistoryEvent, OrchestrationStatus as Status, history_event::EventType as Event,
        operation_action::OperationActionType as Effect, operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, work_item::Request as Delivery,
    },
    worker_drain::{WorkerExit, WorkerHandle, WorkerRun, worker_run},
};
use prost::Message as _;
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinSet,
    time::timeout,
};
use tonic::{
    Request, Response, Status as RpcStatus,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http, tokio_stream},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use tonic_prost::ProstCodec;

const JOB: &str = "@exportjob@job-1";
const DRIVER: &str = "ExportJobOrchestrator";
const OPERATION: &str = "ExecuteExportJobOperationOrchestrator";
const LIST: &str = "ListTerminalInstancesActivity";
const EXPORT: &str = "ExportInstanceHistoryActivity";
const START: i64 = 1_711_972_800;

fn stamp(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos: 0 })
}

fn record(event_id: i32, clock: i64, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        timestamp: stamp(clock),
        event_type: Some(event),
    }
}

/// One orchestration as the scheduler stores it.
#[derive(Default)]
struct Run {
    past: Vec<HistoryEvent>,
    leased: Vec<HistoryEvent>,
    inbox: Vec<HistoryEvent>,
    busy: bool,
    end: Option<wire::CompleteOrchestrationAction>,
}

struct State {
    items: UnboundedSender<wire::WorkItem>,
    stream: Option<UnboundedReceiver<wire::WorkItem>>,
    opens: Vec<wire::GetWorkItemsRequest>,
    next: u32,
    /// Outstanding completion tokens and the instance that each one belongs to.
    leases: BTreeMap<String, String>,
    clock: i64,
    entity: Option<String>,
    entity_busy: bool,
    messages: VecDeque<HistoryEvent>,
    runs: BTreeMap<String, Run>,
    hydrations: usize,
    /// Terminal instances available to management reads, with an event count.
    archive: BTreeMap<String, i32>,
    pages: VecDeque<(Vec<String>, &'static str)>,
    lists: Vec<wire::ListInstanceIdsRequest>,
    reads: Vec<(String, String)>,
    turns: Vec<wire::OrchestratorResponse>,
    activities: Vec<wire::ActivityResponse>,
    abandoned: Vec<(&'static str, String)>,
    lose_acknowledgement: bool,
}

impl State {
    fn lease(&mut self, instance: &str, request: Delivery) -> String {
        self.next += 1;
        let token = format!("lease-{}", self.next);
        self.leases.insert(token.clone(), instance.into());
        self.items
            .send(wire::WorkItem {
                request: Some(request),
                completion_token: token.clone(),
            })
            .unwrap();
        token
    }

    fn settle(&mut self, token: &str, instance: Option<&str>) -> Result<(), RpcStatus> {
        match self.leases.remove(token) {
            Some(owner) if instance.is_none_or(|id| id == owner) => Ok(()),
            _ => Err(RpcStatus::not_found("unknown or already settled lease")),
        }
    }

    fn acknowledge(&self) -> Result<wire::CompleteTaskResponse, RpcStatus> {
        if self.lose_acknowledgement {
            return Err(RpcStatus::unavailable("unknown acknowledgement"));
        }
        Ok(Default::default())
    }

    fn start(&mut self, id: &str, name: &str, input: String) {
        let started = Event::ExecutionStarted(wire::ExecutionStartedEvent {
            name: name.into(),
            version: Some(String::new()),
            input: Some(input),
            ..Default::default()
        });
        self.runs.insert(id.into(), Run::default());
        self.post(id, started);
    }

    /// Buffer an event. Only one turn per instance can be outstanding.
    fn post(&mut self, id: &str, event: Event) {
        let clock = self.clock;
        if let Some(run) = self.runs.get_mut(id) {
            run.inbox.push(record(-1, clock, event));
            self.dispatch(id);
        }
    }

    fn dispatch(&mut self, id: &str) {
        let started = record(
            -1,
            self.clock,
            Event::OrchestratorStarted(Default::default()),
        );
        let Some(run) = self.runs.get_mut(id) else {
            return;
        };
        if run.busy || run.end.is_some() || run.inbox.is_empty() {
            return;
        }
        run.busy = true;
        run.leased = vec![started];
        run.leased.append(&mut run.inbox);
        let mut request = turn(id, run.leased.clone());
        // Withhold the past. The worker has to read it before replay.
        request.requires_history_streaming = !run.past.is_empty();
        self.lease(id, Delivery::OrchestratorRequest(request));
    }

    fn remember(&mut self, id: &str, action: i32, event: Event) {
        let entry = record(action, self.clock, event);
        self.runs.get_mut(id).unwrap().past.push(entry);
    }

    fn pump_entity(&mut self) {
        if self.entity_busy {
            return;
        }
        if let Some(message) = self.messages.pop_front() {
            self.entity_busy = true;
            let request = wire::EntityRequest {
                instance_id: JOB.into(),
                entity_state: self.entity.clone(),
                operation_requests: vec![message],
                ..Default::default()
            };
            self.lease(JOB, Delivery::EntityRequestV2(request));
        }
    }

    fn finish_turn(
        &mut self,
        response: wire::OrchestratorResponse,
    ) -> Result<wire::CompleteTaskResponse, RpcStatus> {
        let id = response.instance_id.clone();
        self.settle(&response.completion_token, Some(&id))?;
        self.turns.push(response.clone());
        let Some(run) = self.runs.get_mut(&id) else {
            return self.acknowledge();
        };
        run.busy = false;
        let leased = std::mem::take(&mut run.leased);
        run.past.extend(leased);
        for action in response.actions {
            match action.orchestrator_action_type.unwrap() {
                Action::SendEntityMessage(send) => {
                    let Some(Message::EntityOperationCalled(call)) = send.entity_message_type
                    else {
                        return Err(RpcStatus::unimplemented("unexpected entity message"));
                    };
                    let mut marker = call.clone();
                    marker.parent_instance_id = None;
                    marker.parent_execution_id = None;
                    self.remember(&id, action.id, Event::EntityOperationCalled(marker));
                    let message = record(-1, self.clock, Event::EntityOperationCalled(call));
                    self.messages.push_back(message);
                    self.pump_entity();
                }
                Action::ScheduleTask(task) => {
                    self.remember(
                        &id,
                        action.id,
                        Event::TaskScheduled(wire::TaskScheduledEvent {
                            name: task.name.clone(),
                            version: task.version.clone(),
                            input: task.input.clone(),
                            ..Default::default()
                        }),
                    );
                    let mut request = activity(&task.name, &id, action.id, Value::Null);
                    request.version = task.version;
                    request.input = task.input;
                    self.lease(&id, Delivery::ActivityRequest(request));
                }
                Action::CreateTimer(timer) => {
                    let fire_at = timer.fire_at;
                    self.remember(
                        &id,
                        action.id,
                        Event::TimerCreated(wire::TimerCreatedEvent { fire_at }),
                    );
                    // Durable time only. No test waits for a wall clock.
                    self.clock = self.clock.max(fire_at.unwrap().seconds);
                    let fired = wire::TimerFiredEvent {
                        fire_at,
                        timer_id: action.id,
                    };
                    self.post(&id, Event::TimerFired(fired));
                }
                Action::CompleteOrchestration(end) => {
                    self.runs.get_mut(&id).unwrap().end = Some(end);
                }
                _ => return Err(RpcStatus::unimplemented("unexpected action")),
            }
        }
        self.dispatch(&id);
        self.acknowledge()
    }

    fn finish_entity(
        &mut self,
        result: wire::EntityBatchResult,
    ) -> Result<wire::CompleteTaskResponse, RpcStatus> {
        self.settle(&result.completion_token, Some(JOB))?;
        assert!(result.failure_details.is_none());
        assert_eq!(result.results.len(), result.operation_infos.len());
        self.entity = result.entity_state;
        self.entity_busy = false;
        for effect in result.actions {
            match effect.operation_action_type.unwrap() {
                Effect::SendSignal(signal) => {
                    self.next += 1;
                    let request_id = uuid::Uuid::from_u128(self.next.into()).to_string();
                    let event =
                        Event::EntityOperationSignaled(wire::EntityOperationSignaledEvent {
                            request_id,
                            operation: signal.name,
                            input: signal.input,
                            ..Default::default()
                        });
                    self.messages.push_back(record(-1, self.clock, event));
                }
                Effect::StartNewOrchestration(new) => {
                    assert_eq!(new.version.as_deref(), Some(""));
                    self.start(&new.instance_id, &new.name, new.input.unwrap());
                }
            }
        }
        for (reply, info) in result.results.into_iter().zip(result.operation_infos) {
            let Some(caller) = info.response_destination else {
                continue;
            };
            let request_id = info.request_id;
            let event = match reply.result_type.unwrap() {
                Outcome::Success(done) => {
                    Event::EntityOperationCompleted(wire::EntityOperationCompletedEvent {
                        request_id,
                        output: done.result,
                    })
                }
                Outcome::Failure(failed) => {
                    Event::EntityOperationFailed(wire::EntityOperationFailedEvent {
                        request_id,
                        failure_details: failed.failure_details,
                    })
                }
            };
            self.post(&caller.instance_id, event);
        }
        self.pump_entity();
        self.acknowledge()
    }

    fn finish_activity(
        &mut self,
        response: wire::ActivityResponse,
    ) -> Result<wire::CompleteTaskResponse, RpcStatus> {
        let id = response.instance_id.clone();
        self.settle(&response.completion_token, Some(&id))?;
        self.activities.push(response.clone());
        let event = match response.failure_details {
            Some(details) => Event::TaskFailed(wire::TaskFailedEvent {
                task_scheduled_id: response.task_id,
                failure_details: Some(details),
            }),
            None => Event::TaskCompleted(wire::TaskCompletedEvent {
                task_scheduled_id: response.task_id,
                result: response.result,
            }),
        };
        self.post(&id, event);
        self.acknowledge()
    }

    fn abandon(&mut self, kind: &'static str, token: String) -> Result<(), RpcStatus> {
        self.settle(&token, None)?;
        self.abandoned.push((kind, token));
        Ok(())
    }

    fn instance(&self, id: &str) -> wire::GetInstanceResponse {
        let state = self
            .archive
            .contains_key(id)
            .then(|| wire::OrchestrationState {
                instance_id: id.into(),
                execution_id: Some(format!("{id}-execution")),
                orchestration_status: Status::Completed.into(),
                completed_timestamp: stamp(START),
                ..Default::default()
            });
        wire::GetInstanceResponse {
            exists: state.is_some(),
            orchestration_state: state,
        }
    }

    fn history(
        &mut self,
        request: wire::StreamInstanceHistoryRequest,
    ) -> Result<Vec<HistoryEvent>, RpcStatus> {
        let id = request.instance_id;
        let execution = request.execution_id.unwrap_or_default();
        if request.for_work_item_processing {
            self.hydrations += 1;
            let run = self.runs.get(&id);
            return Ok(run
                .ok_or_else(|| RpcStatus::not_found("no such run"))?
                .past
                .clone());
        }
        let count = *self
            .archive
            .get(&id)
            .ok_or_else(|| RpcStatus::not_found("no such archive"))?;
        self.reads.push((id.clone(), execution.clone()));
        let started = Event::ExecutionStarted(wire::ExecutionStartedEvent {
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: id,
                execution_id: Some(execution),
            }),
            ..Default::default()
        });
        let mut events = vec![record(0, START, started)];
        events.extend(
            (1..count).map(|n| record(n, START, Event::OrchestratorStarted(Default::default()))),
        );
        Ok(events)
    }
}

#[derive(Clone)]
struct Hub(Arc<Mutex<State>>);

impl Hub {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}

impl NamedService for Hub {
    const NAME: &'static str = "TaskHubSidecarService";
}

impl Service<http::Request<Body>> for Hub {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let hub = self.clone();
        Box::pin(async move {
            macro_rules! unary {
                ($request:ident, $response:ident) => {
                    Grpc::new(ProstCodec::<wire::$response, wire::$request>::new())
                        .unary(hub, request)
                        .await
                };
            }
            macro_rules! streaming {
                ($request:ident, $response:ident) => {
                    Grpc::new(ProstCodec::<wire::$response, wire::$request>::new())
                        .server_streaming(hub, request)
                        .await
                };
            }
            let method = request.uri().path().rsplit('/').next().unwrap_or_default();
            Ok(match method {
                "Hello" => {
                    Grpc::new(ProstCodec::<(), ()>::new())
                        .unary(hub, request)
                        .await
                }
                "GetWorkItems" => streaming!(GetWorkItemsRequest, WorkItem),
                "StreamInstanceHistory" => {
                    streaming!(StreamInstanceHistoryRequest, HistoryChunk)
                }
                "GetInstance" => unary!(GetInstanceRequest, GetInstanceResponse),
                "ListInstanceIds" => unary!(ListInstanceIdsRequest, ListInstanceIdsResponse),
                "CompleteOrchestratorTask" => unary!(OrchestratorResponse, CompleteTaskResponse),
                "CompleteEntityTask" => unary!(EntityBatchResult, CompleteTaskResponse),
                "CompleteActivityTask" => unary!(ActivityResponse, CompleteTaskResponse),
                "AbandonTaskOrchestratorWorkItem" => unary!(
                    AbandonOrchestrationTaskRequest,
                    AbandonOrchestrationTaskResponse
                ),
                "AbandonTaskEntityWorkItem" => {
                    unary!(AbandonEntityTaskRequest, AbandonEntityTaskResponse)
                }
                "AbandonTaskActivityWorkItem" => {
                    unary!(AbandonActivityTaskRequest, AbandonActivityTaskResponse)
                }
                _ => RpcStatus::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}

macro_rules! answer {
    ($request:ty, $response:ty, |$state:ident, $body:ident| $reply:expr) => {
        impl UnaryService<$request> for Hub {
            type Response = $response;
            type Future = BoxFuture<Response<Self::Response>, RpcStatus>;
            fn call(&mut self, request: Request<$request>) -> Self::Future {
                let $body = request.into_inner();
                let reply: Result<$response, RpcStatus> = {
                    let mut guard = self.lock();
                    let $state = &mut *guard;
                    $reply
                };
                Box::pin(async move { reply.map(Response::new) })
            }
        }
    };
}
answer!((), (), |_state, _hello| Ok(()));
answer!(
    wire::GetInstanceRequest,
    wire::GetInstanceResponse,
    |state, body| Ok(state.instance(&body.instance_id))
);
answer!(
    wire::ListInstanceIdsRequest,
    wire::ListInstanceIdsResponse,
    |state, body| {
        state.lists.push(body);
        let (instance_ids, key) = state.pages.pop_front().unwrap_or_default();
        Ok(wire::ListInstanceIdsResponse {
            instance_ids,
            last_instance_key: (!key.is_empty()).then(|| key.into()),
        })
    }
);
answer!(
    wire::OrchestratorResponse,
    wire::CompleteTaskResponse,
    |state, body| state.finish_turn(body)
);
answer!(
    wire::EntityBatchResult,
    wire::CompleteTaskResponse,
    |state, body| state.finish_entity(body)
);
answer!(
    wire::ActivityResponse,
    wire::CompleteTaskResponse,
    |state, body| state.finish_activity(body)
);
answer!(
    wire::AbandonOrchestrationTaskRequest,
    wire::AbandonOrchestrationTaskResponse,
    |state, body| state
        .abandon("turn", body.completion_token)
        .map(|()| Default::default())
);
answer!(
    wire::AbandonEntityTaskRequest,
    wire::AbandonEntityTaskResponse,
    |state, body| state
        .abandon("entity", body.completion_token)
        .map(|()| Default::default())
);
answer!(
    wire::AbandonActivityTaskRequest,
    wire::AbandonActivityTaskResponse,
    |state, body| state
        .abandon("activity", body.completion_token)
        .map(|()| Default::default())
);

/// The live delivery queue. A hub without one closes the stream at once.
struct Items(Option<UnboundedReceiver<wire::WorkItem>>);

impl tokio_stream::Stream for Items {
    type Item = Result<wire::WorkItem, RpcStatus>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.0 {
            Some(queue) => queue.poll_recv(cx).map(|item| item.map(Ok)),
            None => Poll::Ready(None),
        }
    }
}

impl ServerStreamingService<wire::GetWorkItemsRequest> for Hub {
    type Response = wire::WorkItem;
    type ResponseStream = BoxStream<wire::WorkItem>;
    type Future = BoxFuture<Response<Self::ResponseStream>, RpcStatus>;

    fn call(&mut self, request: Request<wire::GetWorkItemsRequest>) -> Self::Future {
        let queue = {
            let mut state = self.lock();
            state.opens.push(request.into_inner());
            state.stream.take()
        };
        Box::pin(async move {
            let stream: Self::ResponseStream = Box::pin(Items(queue));
            Ok(Response::new(stream))
        })
    }
}

impl ServerStreamingService<wire::StreamInstanceHistoryRequest> for Hub {
    type Response = wire::HistoryChunk;
    type ResponseStream = BoxStream<wire::HistoryChunk>;
    type Future = BoxFuture<Response<Self::ResponseStream>, RpcStatus>;

    fn call(&mut self, request: Request<wire::StreamInstanceHistoryRequest>) -> Self::Future {
        let events = self.lock().history(request.into_inner());
        Box::pin(async move {
            // One event per chunk, so assembly crosses chunk boundaries.
            let chunks = events?.into_iter().map(|event| {
                Ok(wire::HistoryChunk {
                    events: vec![event],
                })
            });
            let stream: Self::ResponseStream = Box::pin(tokio_stream::iter(chunks));
            Ok(Response::new(stream))
        })
    }
}

#[derive(Default)]
struct Blobs {
    visible: BTreeMap<String, (ExportObject, Vec<u8>)>,
    begun: usize,
    /// Number of uploads of the instance "flaky" to reject.
    rejections: usize,
    stop: Option<WorkerHandle>,
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<Blobs>>);

impl Store {
    fn lock(&self) -> MutexGuard<'_, Blobs> {
        self.0.lock().unwrap()
    }

    fn instances(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .lock()
            .visible
            .values()
            .map(|(object, _)| object.instance_id.clone())
            .collect();
        ids.sort();
        ids
    }
}

struct Stage {
    store: Store,
    object: ExportObject,
    bytes: Vec<u8>,
}

impl ExportSink for Store {
    type Upload<'a> = Stage;

    async fn begin(&mut self, object: ExportObject) -> Result<Stage> {
        let mut blobs = self.lock();
        blobs.begun += 1;
        if let Some(handle) = &blobs.stop {
            handle.stop();
        }
        Ok(Stage {
            store: self.clone(),
            object,
            bytes: Vec::new(),
        })
    }
}

impl ExportUpload for Stage {
    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        let mut blobs = self.store.lock();
        if self.object.instance_id == "flaky" && blobs.rejections > 0 {
            blobs.rejections -= 1;
            bail!("upload rejected");
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    async fn commit(self) -> Result<()> {
        let key = format!("{}/{}", self.object.container, self.object.name);
        let mut blobs = self.store.lock();
        blobs.visible.insert(key, (self.object, self.bytes));
        Ok(())
    }
}

struct Fixture {
    hub: Hub,
    client: Client,
    store: Store,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture(archive: &[(&str, i32)]) -> Fixture {
    let (items, stream) = unbounded_channel();
    let hub = Hub(Arc::new(Mutex::new(State {
        items,
        stream: Some(stream),
        opens: Vec::new(),
        next: 0,
        leases: BTreeMap::new(),
        clock: START,
        entity: None,
        entity_busy: false,
        messages: VecDeque::new(),
        runs: BTreeMap::new(),
        hydrations: 0,
        archive: archive
            .iter()
            .map(|&(id, count)| (id.into(), count))
            .collect(),
        pages: VecDeque::new(),
        lists: Vec::new(),
        reads: Vec::new(),
        turns: Vec::new(),
        activities: Vec::new(),
        abandoned: Vec::new(),
        lose_acknowledgement: false,
    })));
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(hub.clone())
            .serve_with_incoming(incoming),
    );
    Fixture {
        client: Client::emulator(port, "export-test").await.unwrap(),
        hub,
        store: Store::default(),
        _server: server,
    }
}

fn require_send<T: Send>(value: T) -> T {
    value
}

fn unlimited() -> HistoryQuery {
    HistoryQuery::new("", 0, 0).unwrap()
}

impl Fixture {
    async fn run(
        &mut self,
        history: HistoryQuery,
        limits: WorkerLimits,
        run: WorkerRun,
        keep_running: impl FnMut(ExportProgress) -> bool + Send,
    ) -> Result<()> {
        let mut worker = ExportHistoryWorker::new(self.store.clone(), history)?;
        let work = worker.run(
            &mut self.client,
            "worker",
            Default::default(),
            limits,
            run,
            keep_running,
        );
        timeout(Duration::from_secs(10), require_send(work))
            .await
            .expect("the export worker stalled")
    }

    /// Settle exactly this number of scripted deliveries.
    async fn settle(&mut self, history: HistoryQuery, count: usize) -> Result<()> {
        let mut seen = 0;
        self.run(history, WorkerLimits::default(), worker_run().0, |_| {
            seen += 1;
            seen < count
        })
        .await
    }
}

fn turn(id: &str, new_events: Vec<HistoryEvent>) -> wire::OrchestratorRequest {
    wire::OrchestratorRequest {
        instance_id: id.into(),
        execution_id: Some(format!("{id}-execution")),
        new_events,
        entity_parameters: Some(wire::OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        ..Default::default()
    }
}

fn started(name: &str, version: &str, then: Option<Event>) -> Delivery {
    let start = Event::ExecutionStarted(wire::ExecutionStartedEvent {
        name: name.into(),
        version: (!version.is_empty()).then(|| version.into()),
        input: Some(json!({"JobEntityId":JOB,"RunToken":"run-a"}).to_string()),
        ..Default::default()
    });
    let events = [Event::OrchestratorStarted(Default::default()), start]
        .into_iter()
        .chain(then)
        .map(|event| record(-1, START, event))
        .collect();
    Delivery::OrchestratorRequest(turn("run", events))
}

fn terminated() -> Option<Event> {
    Some(Event::ExecutionTerminated(wire::ExecutionTerminatedEvent {
        input: Some("\"Export job deleted\"".into()),
        recurse: true,
    }))
}

fn activity(name: &str, owner: &str, task_id: i32, input: Value) -> wire::ActivityRequest {
    wire::ActivityRequest {
        name: name.into(),
        input: Some(input.to_string()),
        orchestration_instance: Some(wire::OrchestrationInstance {
            instance_id: owner.into(),
            execution_id: None,
        }),
        task_id,
        ..Default::default()
    }
}

fn export(id: &str) -> Delivery {
    Delivery::ActivityRequest(activity(
        EXPORT,
        "driver",
        7,
        json!({
            "InstanceId":id,
            "Destination":{"Container":"exports","Prefix":"run/"},
            "Format":{"Kind":"Json","SchemaVersion":"1.0"}
        }),
    ))
}

#[tokio::test]
async fn a_created_job_retries_a_failed_write_and_completes_across_pages() {
    let mut f = fixture(&[("done", 2), ("flaky", 3)]).await;
    f.store.lock().rejections = 1;
    {
        let mut state = f.hub.lock();
        // "purged" was listed, then removed before its export.
        state.pages = [
            (vec!["done".to_owned(), "flaky".to_owned()], "cursor-1"),
            (vec!["purged".to_owned()], ""),
        ]
        .into();
        let create = json!({
            "EntityId":JOB,"OperationName":"Create","Input":{
                "JobId":"job-1","Mode":1,
                "CompletedTimeFrom":"2024-01-01T00:00:00Z",
                "CompletedTimeTo":"2024-05-01T00:00:00Z",
                "MaxInstancesPerBatch":2,
                "Destination":{"Container":"exports","Prefix":"run/"},
                "Format":{"Kind":"Json","SchemaVersion":"1.0"}
            }
        });
        state.start("operation", OPERATION, create.to_string());
    }
    let hub = f.hub.clone();
    let mut kinds = Vec::new();
    f.run(
        unlimited(),
        WorkerLimits::default(),
        worker_run().0,
        |progress| {
            if !kinds.contains(&progress) {
                kinds.push(progress);
            }
            let state = hub.lock();
            // Both workflows ended and nothing is in flight.
            state.runs.len() < 2 || !state.leases.is_empty()
        },
    )
    .await
    .unwrap();
    assert_eq!(kinds.len(), 3, "entity, workflow and activity work all ran");

    let state = f.hub.lock();
    assert!(state.abandoned.is_empty());
    assert_eq!(state.opens.len(), 1, "one stream serves the whole job");
    for (id, run) in &state.runs {
        assert!(id == "operation" || id.starts_with("ExportJob-job-1-"));
        let end = run.end.as_ref().unwrap();
        assert_eq!(end.orchestration_status, i32::from(Status::Completed));
    }
    let job: Value = serde_json::from_str(state.entity.as_deref().unwrap()).unwrap();
    assert_eq!(job["Status"], 3);
    assert_eq!(job["ScannedInstances"], 3);
    assert_eq!(job["ExportedInstances"], 2);
    assert_eq!(job["Checkpoint"]["LastInstanceKey"], "cursor-1");
    let cursors: Vec<_> = state
        .lists
        .iter()
        .map(|q| (q.page_size, q.last_instance_key.as_deref()))
        .collect();
    assert_eq!(cursors, [(2, None), (2, Some("cursor-1"))]);
    let failures: Vec<_> = state
        .activities
        .iter()
        .filter_map(|a| a.failure_details.as_ref())
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(state.clock, START + 15, "one durable activity retry");
    let reads: Vec<_> = state.reads.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(reads, ["done", "flaky", "flaky"]);
    assert!(state.hydrations > 0, "withheld history must be streamed");

    assert_eq!(f.store.instances(), ["done", "flaky"]);
    for (object, bytes) in f.store.lock().visible.values() {
        let events: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        assert_eq!(
            events.len(),
            if object.instance_id == "done" { 2 } else { 3 }
        );
        assert_eq!(
            object.execution_id,
            format!("{}-execution", object.instance_id)
        );
    }
}

struct Application;
impl Workflow for Application {
    const NAME: &'static str = "Application";
    const VERSION: &'static str = "2.0";
    const ACTIVITIES: &'static [&'static str] = &["ApplicationActivity"];
    fn run(&self, _: &mut durabletask::Context<'_>, _: Value) -> Result<Value> {
        bail!("no application work was scheduled")
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("no application work was scheduled")
    }
}

#[tokio::test]
async fn system_tasks_stay_unversioned_beside_a_strict_application_worker() {
    let mut f = fixture(&[]).await;
    f.hub.lock().stream = None;
    let ended = f.settle(unlimited(), 1).await.unwrap_err();
    assert!(ended.downcast_ref::<StreamEnd>().is_some());
    f.client
        .work("application", &Application, |_| true)
        .await
        .unwrap_err();

    let state = f.hub.lock();
    let [export, application] = state.opens.as_slice() else {
        panic!("expected one stream per worker")
    };
    let versions = |request: &wire::GetWorkItemsRequest| {
        let filters = request.work_item_filters.as_ref().unwrap();
        let mut names = BTreeMap::new();
        for filter in &filters.orchestrations {
            names.insert(filter.name.clone(), filter.versions.clone());
        }
        for filter in &filters.activities {
            names.insert(filter.name.clone(), filter.versions.clone());
        }
        names
    };
    let expected: BTreeMap<_, _> = [DRIVER, OPERATION, LIST, EXPORT]
        .map(|name| (name.to_owned(), vec![String::new()]))
        .into();
    assert_eq!(versions(export), expected);
    let entities = &export.work_item_filters.as_ref().unwrap().entities;
    assert_eq!(entities.len(), 1);
    assert_eq!(entities[0].name, "exportjob");
    let strict: BTreeMap<_, _> = ["Application", "ApplicationActivity"]
        .map(|name| (name.to_owned(), vec!["2.0".to_owned()]))
        .into();
    assert_eq!(versions(application), strict);
}

#[tokio::test]
async fn unrelated_or_inconsistent_deliveries_return_to_their_queue_without_effects() {
    let mut versioned = activity(LIST, "driver", 1, json!({}));
    versioned.version = Some("2.0".into());
    let mut orphan = activity(LIST, "driver", 1, json!({}));
    orphan.orchestration_instance = None;
    let message = record(
        -1,
        START,
        Event::EntityOperationSignaled(wire::EntityOperationSignaledEvent {
            request_id: uuid::Uuid::from_u128(1).to_string(),
            operation: "Delete".into(),
            ..Default::default()
        }),
    );
    let unscheduled = Event::TaskCompleted(wire::TaskCompletedEvent {
        task_scheduled_id: 4,
        result: Some("{}".into()),
    });
    for (kind, delivery) in [
        ("activity", Delivery::ActivityRequest(versioned)),
        ("activity", Delivery::ActivityRequest(orphan)),
        (
            "activity",
            Delivery::ActivityRequest(activity("SendPayment", "driver", 1, json!({}))),
        ),
        (
            "activity",
            Delivery::ActivityRequest(activity(&LIST.to_lowercase(), "driver", 1, json!({}))),
        ),
        ("turn", started("Application", "", None)),
        ("turn", started("Application", "", terminated())),
        ("turn", started(DRIVER, "2.0", None)),
        ("turn", started(DRIVER, "2.0", terminated())),
        ("turn", started(DRIVER, "", Some(unscheduled))),
        (
            "entity",
            Delivery::EntityRequestV2(wire::EntityRequest {
                instance_id: "@counter@key".into(),
                operation_requests: vec![message],
                ..Default::default()
            }),
        ),
        (
            "entity",
            Delivery::EntityRequest(wire::EntityBatchRequest {
                instance_id: JOB.into(),
                ..Default::default()
            }),
        ),
    ] {
        let mut f = fixture(&[]).await;
        let token = f.hub.lock().lease("foreign", delivery);
        let (run, handle) = worker_run();
        f.run(unlimited(), WorkerLimits::default(), run, |_| {
            panic!("a rejected delivery is not progress")
        })
        .await
        .unwrap_err();
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        let state = f.hub.lock();
        assert_eq!(state.abandoned, [(kind, token)]);
        assert!(state.turns.is_empty() && state.activities.is_empty());
        assert!(state.lists.is_empty() && state.reads.is_empty());
        assert_eq!(f.store.lock().begun, 0);
    }
}

#[tokio::test]
async fn a_delivery_without_a_lease_never_runs() {
    let mut f = fixture(&[("done", 1)]).await;
    f.hub
        .lock()
        .items
        .send(wire::WorkItem {
            request: Some(export("done")),
            completion_token: String::new(),
        })
        .unwrap();
    f.settle(unlimited(), 1).await.unwrap_err();
    let state = f.hub.lock();
    assert!(state.activities.is_empty() && state.abandoned.is_empty());
    assert_eq!(f.store.lock().begun, 0);
}

#[tokio::test]
async fn terminating_a_deleted_jobs_driver_settles_instead_of_redelivering() {
    let mut f = fixture(&[]).await;
    f.hub.lock().lease("run", started(DRIVER, "", terminated()));
    f.settle(unlimited(), 1).await.unwrap();
    let state = f.hub.lock();
    assert!(state.abandoned.is_empty());
    // Go keeps the first read of the job and numbers termination after it.
    let [read, action] = state.turns[0].actions.as_slice() else {
        panic!("expected the uncommitted read and one terminal decision")
    };
    assert!(matches!(
        read.orchestrator_action_type,
        Some(Action::SendEntityMessage(_))
    ));
    assert_eq!((read.id, action.id), (0, 1));
    let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
        panic!("expected a terminal decision")
    };
    assert_eq!(end.orchestration_status, i32::from(Status::Terminated));
    assert_eq!(end.result.as_deref(), Some("\"Export job deleted\""));
}

#[tokio::test]
async fn every_export_uses_the_configured_limits_with_its_own_execution() {
    let ids = ["instance-1", "long", "instance-2"];
    let event = |id: &str| {
        let start = Event::ExecutionStarted(wire::ExecutionStartedEvent {
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: id.into(),
                execution_id: Some(format!("{id}-execution")),
            }),
            ..Default::default()
        });
        i64::try_from(record(0, START, start).encoded_len()).unwrap()
    };
    // The byte limit admits each single event exactly and never a longer history.
    for (events, bytes) in [(2, 0), (0, event("instance-1"))] {
        let mut f = fixture(&[("instance-1", 1), ("long", 3), ("instance-2", 1)]).await;
        for id in ids {
            f.hub.lock().lease("driver", export(id));
        }
        let shared = HistoryQuery::new("shared-default", events, bytes).unwrap();
        f.settle(shared, 3).await.unwrap();
        let state = f.hub.lock();
        let expected = ids.map(|id| (id.to_owned(), format!("{id}-execution")));
        assert_eq!(state.reads, expected);
        assert_eq!(f.store.instances(), ["instance-1", "instance-2"]);
        assert!(state.activities[0].failure_details.is_none());
        assert!(state.activities[2].failure_details.is_none());
        let details = state.activities[1].failure_details.as_ref().unwrap();
        assert!(
            details
                .error_message
                .contains("history exceeds configured limits")
        );
    }
}

#[tokio::test]
async fn a_failed_upload_reports_its_cause_and_a_retry_reopens_the_history() {
    let mut f = fixture(&[("flaky", 1)]).await;
    f.store.lock().rejections = 1;
    for _ in 0..2 {
        f.hub.lock().lease("driver", export("flaky"));
    }
    f.settle(unlimited(), 2).await.unwrap();
    let state = f.hub.lock();
    let [failed, retried] = state.activities.as_slice() else {
        panic!("a failed export must not stop the worker")
    };
    assert!(failed.result.is_none());
    assert_eq!((failed.instance_id.as_str(), failed.task_id), ("driver", 7));
    let details = failed.failure_details.as_ref().unwrap();
    assert!(details.error_message.contains("instance flaky"));
    assert!(details.error_message.contains("upload rejected"));
    assert!(!details.is_non_retriable, "the durable policy must retry");

    let result: Value = serde_json::from_str(retried.result.as_deref().unwrap()).unwrap();
    assert_eq!(result["Success"], true);
    assert_eq!(result["EventCount"], 1);
    assert_eq!(state.reads.len(), 2, "each attempt opens its own stream");
    assert_eq!(f.store.instances(), ["flaky"]);
}

#[tokio::test]
async fn an_unsendable_page_fails_permanently_inside_the_completion_limit() {
    let mut f = fixture(&[]).await;
    {
        let mut state = f.hub.lock();
        state.pages = [(
            (0..100).map(|n| format!("{n:01024}")).collect::<Vec<_>>(),
            "",
        )]
        .into();
        // The first request is malformed and must not reach the query.
        for input in [json!({"RuntimeStatus":[0]}), json!({})] {
            state.lease(
                "driver",
                Delivery::ActivityRequest(activity(LIST, "driver", 1, input)),
            );
        }
    }
    let limits = WorkerLimits::default()
        .with_completion_bytes(65_536)
        .unwrap();
    let mut settled = 0;
    f.run(unlimited(), limits, worker_run().0, |_| {
        settled += 1;
        settled < 2
    })
    .await
    .unwrap();
    let state = f.hub.lock();
    assert_eq!(state.lists.len(), 1);
    let failures: Vec<_> = state
        .activities
        .iter()
        .map(|a| a.failure_details.as_ref().unwrap())
        .collect();
    assert!(!failures[0].is_non_retriable);
    assert_eq!(failures[1].error_type, "ActivityResponseTooLarge");
    assert!(failures[1].is_non_retriable);
    assert!(state.activities[1].result.is_none());
}

#[tokio::test]
async fn an_unknown_acknowledgement_is_never_settled_twice() {
    for delivery in [export("done"), started(DRIVER, "", None)] {
        let mut f = fixture(&[("done", 1)]).await;
        {
            let mut state = f.hub.lock();
            state.lose_acknowledgement = true;
            let owner = match &delivery {
                Delivery::ActivityRequest(_) => "driver",
                _ => "run",
            };
            state.lease(owner, delivery);
        }
        let (run, handle) = worker_run();
        let error = f
            .run(unlimited(), WorkerLimits::default(), run, |_| {
                panic!("an unknown acknowledgement is not progress")
            })
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<RpcStatus>().unwrap().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        let state = f.hub.lock();
        assert_eq!(state.turns.len() + state.activities.len(), 1);
        assert!(state.abandoned.is_empty());
    }
}

#[tokio::test]
async fn a_stop_during_an_upload_commits_it_and_admits_nothing_else() {
    let mut f = fixture(&[("done", 1), ("later", 1)]).await;
    for id in ["done", "later"] {
        f.hub.lock().lease("driver", export(id));
    }
    let (run, handle) = worker_run();
    f.store.lock().stop = Some(handle.clone());
    f.run(unlimited(), WorkerLimits::default(), run, |_| true)
        .await
        .unwrap();
    assert_eq!(handle.wait().await, WorkerExit::Drained);
    let state = f.hub.lock();
    assert_eq!(state.activities.len(), 1);
    assert!(state.activities[0].failure_details.is_none());
    assert!(state.abandoned.is_empty());
    assert_eq!(f.store.instances(), ["done"]);
}
