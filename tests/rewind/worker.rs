// Worker transport checks adapted from Microsoft's task/rewind_test.go and
// client/grpc_worker_rewind_test.go. The scheduler is scripted on loopback.
use super::*;
use durabletask::{
    Client, Context as WorkflowContext, Progress, Retry, Workflow, activity_context::ActivityCall,
    streamed_history::WorkerLimits, task_cancel::Scopes, worker_drain::worker_run,
};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http, tokio_stream},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use tonic_prost::ProstCodec;

#[derive(Default)]
struct Flow(AtomicUsize);
impl Workflow for Flow {
    const NAME: &'static str = "repair";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["good", "bad"];
    fn run(&self, ctx: &mut WorkflowContext<'_>, input: Value) -> anyhow::Result<Value> {
        self.0.fetch_add(1, Relaxed);
        let retry = || Retry {
            attempts: 1,
            delay: Duration::ZERO,
        };
        if input == "parallel" {
            let s = &mut Scopes::new(ctx)?;
            let tasks = [
                s.start_activity(&s.root(), "bad", &ActivityCall::default())?,
                s.start_activity(&s.root(), "good", &ActivityCall::default())?,
            ];
            return Ok(json!([s.wait(&tasks[0])?, s.wait(&tasks[1])?]));
        }
        let good = ctx.activity("good", Value::Null, retry())?;
        let bad = ctx.activity("bad", good.clone(), retry())?;
        Ok(json!(format!(
            "{}:{}",
            good.as_str().unwrap(),
            bad.as_str().unwrap()
        )))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> anyhow::Result<Value> {
        panic!("unexpected effect")
    }
}

enum Settlement {
    Complete(Box<OrchestratorResponse>),
    Abandon(String),
}
#[derive(Default)]
struct Script {
    delivery: Option<WorkItem>,
    history: Vec<Result<HistoryChunk, Status>>,
    reads: Vec<StreamInstanceHistoryRequest>,
    settlements: Vec<Settlement>,
    reject_ack: bool,
    rewind: Option<RewindInstanceRequest>,
}
#[derive(Clone, Default)]
struct Sidecar(Arc<Mutex<Script>>);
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
        let service = self.clone();
        Box::pin(async move {
            macro_rules! route {
                ($kind:ident,$input:ty,$output:ty) => {
                    Grpc::new(ProstCodec::<$output, $input>::new())
                        .$kind(service, req)
                        .await
                };
            }
            Ok(match req.uri().path() {
                "/TaskHubSidecarService/Hello" => route!(unary, (), ()),
                "/TaskHubSidecarService/RewindInstance" => {
                    route!(unary, RewindInstanceRequest, RewindInstanceResponse)
                }
                "/TaskHubSidecarService/GetWorkItems" => {
                    route!(server_streaming, GetWorkItemsRequest, WorkItem)
                }
                "/TaskHubSidecarService/StreamInstanceHistory" => {
                    route!(server_streaming, StreamInstanceHistoryRequest, HistoryChunk)
                }
                "/TaskHubSidecarService/CompleteOrchestratorTask" => {
                    route!(unary, OrchestratorResponse, CompleteTaskResponse)
                }
                "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem" => route!(
                    unary,
                    AbandonOrchestrationTaskRequest,
                    AbandonOrchestrationTaskResponse
                ),
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}
macro_rules! unary {
    ($input:ty, $output:ty, |$script:ident, $req:pat_param| $body:block) => {
        impl UnaryService<$input> for Sidecar {
            type Response = $output;
            type Future = BoxFuture<Response<$output>, Status>;

            fn call(&mut self, message: Request<$input>) -> Self::Future {
                let sidecar = self.clone();
                Box::pin(async move {
                    let $script = &mut *sidecar.0.lock().unwrap();
                    let $req = message.into_inner();
                    $body
                    Ok(Response::new(Default::default()))
                })
            }
        }
    };
}
unary!((), (), |_script, ()| {});
unary!(
    RewindInstanceRequest,
    RewindInstanceResponse,
    |script, req| {
        assert!(script.rewind.replace(req).is_none());
    }
);
unary!(OrchestratorResponse, CompleteTaskResponse, |script, req| {
    script.settlements.push(Settlement::Complete(Box::new(req)));
    if script.reject_ack {
        return Err(Status::unavailable("lost acknowledgement"));
    }
});
unary!(
    AbandonOrchestrationTaskRequest,
    AbandonOrchestrationTaskResponse,
    |script, req| {
        script
            .settlements
            .push(Settlement::Abandon(req.completion_token));
    }
);
macro_rules! stream {
    ($input:ty,$output:ty,|$script:ident,$req:ident| $body:block) => {
        impl ServerStreamingService<$input> for Sidecar {
            type Response = $output;
            type ResponseStream = tokio_stream::Iter<std::vec::IntoIter<Result<$output, Status>>>;
            type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
            fn call(&mut self, message: Request<$input>) -> Self::Future {
                let sidecar = self.clone();
                Box::pin(async move {
                    let $script = &mut *sidecar.0.lock().unwrap();
                    let $req = message.into_inner();
                    Ok(Response::new(tokio_stream::iter($body)))
                })
            }
        }
    };
}
stream!(GetWorkItemsRequest, WorkItem, |script, _req| {
    vec![Ok(script.delivery.take().unwrap())]
});
stream!(StreamInstanceHistoryRequest, HistoryChunk, |script, req| {
    script.reads.push(req);
    std::mem::take(&mut script.history)
});

struct Fixture {
    script: Sidecar,
    client: Client,
    flow: Flow,
    _listener: JoinSet<Result<(), tonic::transport::Error>>,
}
impl Fixture {
    async fn new() -> Self {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let port = incoming.local_addr().unwrap().port();
        let script = Sidecar::default();
        let mut listener = JoinSet::new();
        listener.spawn(
            Server::builder()
                .add_service(script.clone())
                .serve_with_incoming(incoming),
        );
        Self {
            script,
            client: Client::emulator(port, "rewindproof").await.unwrap(),
            flow: Flow::default(),
            _listener: listener,
        }
    }
    async fn deliver(
        &mut self,
        req: OrchestratorRequest,
        limits: Option<WorkerLimits>,
        token: &str,
    ) -> (anyhow::Result<()>, Settlement) {
        self.script.0.lock().unwrap().delivery = Some(WorkItem {
            request: Some(work_item::Request::OrchestratorRequest(req)),
            completion_token: token.into(),
        });
        let mut progress = vec![];
        let result = timeout(
            Duration::from_secs(5),
            self.client.work_with_control(
                "worker",
                &self.flow,
                Default::default(),
                limits,
                worker_run().0,
                |p| {
                    progress.push(p);
                    false
                },
            ),
        )
        .await
        .unwrap();
        let mut script = self.script.0.lock().unwrap();
        assert_eq!(script.settlements.len(), 1);
        let settlement = script.settlements.pop().unwrap();
        let expected = match &settlement {
            Settlement::Abandon(t) => {
                assert_eq!(t, token);
                assert!(result.is_err());
                None
            }
            Settlement::Complete(r) => {
                assert_eq!(r.completion_token, token);
                assert_eq!(r.instance_id, INSTANCE);
                assert_eq!(r.actions.len(), 1);
                result.is_ok().then_some(
                    if matches!(
                        r.actions[0].orchestrator_action_type,
                        Some(Action::CompleteOrchestration(_))
                    ) {
                        Progress::Completed
                    } else {
                        Progress::Scheduled
                    },
                )
            }
        };
        assert_eq!(progress, expected.into_iter().collect::<Vec<_>>());
        (result, settlement)
    }
    async fn complete(
        &mut self,
        req: OrchestratorRequest,
        limits: Option<WorkerLimits>,
        token: &str,
    ) -> OrchestratorAction {
        let (result, settlement) = self.deliver(req, limits, token).await;
        result.unwrap();
        let Settlement::Complete(mut r) = settlement else {
            panic!("abandoned")
        };
        r.actions.pop().unwrap()
    }
}
fn registered_start() -> HistoryEvent {
    let mut event = start(Flow::NAME, OLD, None);
    let Some(Event::ExecutionStarted(s)) = &mut event.event_type else {
        unreachable!()
    };
    s.version = Some(Flow::VERSION.into());
    event
}
fn scheduled(id: i32, name: &str) -> HistoryEvent {
    let mut e = schedule(id, name);
    let Some(Event::TaskScheduled(t)) = &mut e.event_type else {
        unreachable!()
    };
    t.version = Some(Flow::VERSION.into());
    if id == 1 {
        t.input = Some(json!("kept").to_string())
    }
    e
}
fn terminal() -> OrchestratorRequest {
    let mut req = request(
        vec![
            begin(),
            registered_start(),
            scheduled(0, "good"),
            success(0, "\"kept\""),
            scheduled(1, "bad"),
            failed(1, "offline"),
            completed("offline"),
        ],
        "repaired",
        None,
    );
    req.execution_id = Some(OLD.into());
    req
}
fn replacement(action: OrchestratorAction) -> (String, Vec<HistoryEvent>) {
    assert_eq!(action.id, -1);
    let Some(Action::RewindOrchestration(rewrite)) = action.orchestrator_action_type else {
        panic!("missing rewrite")
    };
    let Some(Event::ExecutionStarted(s)) = &rewrite.new_history[1].event_type else {
        panic!("missing start")
    };
    let id = s
        .orchestration_instance
        .as_ref()
        .unwrap()
        .execution_id
        .clone()
        .unwrap();
    assert_eq!(id.len(), 32);
    assert_eq!(uuid::Uuid::parse_str(&id).unwrap().get_version_num(), 4);
    assert_ne!(id, OLD);
    (id, rewrite.new_history)
}

#[tokio::test]
async fn replacement_replays_successful_prefix() {
    let mut f = Fixture::new().await;
    f.client
        .rewind(INSTANCE, Some("repaired".into()))
        .await
        .unwrap();
    let submitted = f.script.0.lock().unwrap().rewind.take().unwrap();
    assert_eq!(submitted.instance_id, INSTANCE);
    assert_eq!(submitted.reason.as_deref(), Some("repaired"));
    let req = terminal();
    let (first, _) = replacement(f.complete(req.clone(), None, "first").await);
    let mut streamed = req.clone();
    streamed.requires_history_streaming = true;
    let events = std::mem::take(&mut streamed.past_events);
    f.script.0.lock().unwrap().history = events
        .chunks(3)
        .map(|chunk| {
            Ok(HistoryChunk {
                events: chunk.into(),
            })
        })
        .collect();
    let (second, mut past) = replacement(
        f.complete(streamed, Some(Default::default()), "redelivery")
            .await,
    );
    assert_ne!(first, second);
    let read = f.script.0.lock().unwrap().reads.pop().unwrap();
    assert_eq!(read.execution_id.as_deref(), Some(OLD));
    assert_eq!(read.instance_id, INSTANCE);
    assert!(read.for_work_item_processing);
    assert_eq!(f.flow.0.load(Relaxed), 0);
    let mut expected = req.past_events[..4].to_vec();
    if let Some(Event::ExecutionStarted(s)) = &mut expected[1].event_type {
        s.orchestration_instance.as_mut().unwrap().execution_id = Some(second);
    }
    expected.extend(req.new_events.clone());
    assert_eq!(past, expected);
    let wake = request(past.clone(), "wake", None);
    let action = f.complete(wake.clone(), None, "wake").await;
    assert_eq!(action.id, 1);
    let Some(Action::ScheduleTask(task)) = action.orchestrator_action_type else {
        panic!("missing retry")
    };
    assert_eq!(task.name, "bad");
    assert_eq!(task.input.as_deref(), Some("\"kept\""));
    past.extend(wake.new_events);
    past.push(scheduled(1, "bad"));
    let done = OrchestratorRequest {
        instance_id: INSTANCE.into(),
        past_events: past,
        new_events: vec![begin(), success(1, "\"recovered\"")],
        ..Default::default()
    };
    let action = f.complete(done, None, "finish").await;
    let Some(Action::CompleteOrchestration(end)) = action.orchestrator_action_type else {
        panic!("missing result")
    };
    assert_eq!(end.result.as_deref(), Some("\"kept:recovered\""));
}

#[tokio::test]
async fn abandon_incomplete_history_and_never_resettle_a_failed_ack() {
    let mut f = Fixture::new().await;
    let mut req = terminal();
    req.requires_history_streaming = true;
    let (error, result) = f.deliver(req.clone(), None, "unsupported").await;
    assert!(matches!(result, Settlement::Abandon(_)));
    assert!(error.is_err());
    assert!(f.script.0.lock().unwrap().reads.is_empty());
    f.script.0.lock().unwrap().history = vec![
        Ok(HistoryChunk {
            events: req.past_events.clone(),
        }),
        Err(Status::unavailable("interrupted")),
    ];
    let (error, result) = f
        .deliver(req, Some(Default::default()), "interrupted")
        .await;
    assert!(matches!(result, Settlement::Abandon(_)));
    assert!(error.is_err());
    f.script.0.lock().unwrap().reject_ack = true;
    let (error, result) = f.deliver(terminal(), None, "uncertain").await;
    assert!(matches!(result, Settlement::Complete(_)));
    assert_eq!(
        error.unwrap_err().downcast_ref::<Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(f.flow.0.load(Relaxed), 0);
}

#[tokio::test]
async fn invalid_history_is_abandoned_before_dispatch() {
    let mut f = Fixture::new().await;
    let marker = terminal().new_events.pop().unwrap();
    for batch in [
        vec![marker.clone()],
        vec![marker.clone(), begin()],
        vec![Default::default(), marker.clone()],
        vec![success(0, "null"), marker.clone()],
        vec![begin(), marker, begin()],
    ] {
        let mut req = terminal();
        req.new_events = batch;
        let (_, result) = f.deliver(req, None, "invalid").await;
        assert!(matches!(result, Settlement::Abandon(_)));
    }
    for index in 0..10 {
        let mut req = terminal();
        match index {
            0 => req.execution_id = Some("other".into()),
            1 => req.past_events[1] = start("foreign", OLD, None),
            2 => req.past_events[1] = begin(),
            3 => req.past_events.insert(2, registered_start()),
            4 => req.past_events[5] = failed(0, "already completed"),
            5 => req.past_events[5] = failed(7, "missing"),
            6 => req.past_events[5] = child_failed(1, "activity"),
            7 => req.past_events[4] = child(0, "child", "other"),
            8 => {
                req.past_events[4] = child(1, "child", "other");
                req.past_events[5] = child_failed(1, "duplicate");
                req.past_events.insert(5, child_success(1, "null"));
            }
            _ => req.past_events[4] = HistoryEvent::default(),
        }
        let (_, result) = f.deliver(req, None, "malformed").await;
        assert!(matches!(result, Settlement::Abandon(_)));
    }
    assert_eq!(f.flow.0.load(Relaxed), 0);
}
fn terminal_failure(action: OrchestratorAction) -> TaskFailureDetails {
    let Some(Action::CompleteOrchestration(end)) = action.orchestrator_action_type else {
        panic!("expected terminal failure")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    end.failure_details.unwrap()
}

#[tokio::test]
async fn handled_failure_or_released_locks_cannot_be_rewritten() {
    let mut f = Fixture::new().await;
    let mut req = terminal();
    req.past_events = vec![
        registered_start(),
        scheduled(0, "good"),
        failed(0, "handled"),
        scheduled(1, "bad"),
        success(1, "\"kept\""),
        completed("failed"),
    ];
    let failure = terminal_failure(f.complete(req, None, "handled").await);
    assert!(failure.error_message.contains("cannot safely rewind"));
    assert!(
        !failure
            .error_message
            .contains("not supported by Durable Task Scheduler")
    );
    let mut req = terminal();
    req.past_events.insert(
        2,
        record(
            -1,
            Event::EntityUnlockSent(EntityUnlockSentEvent {
                critical_section_id: "section".into(),
                target_instance_id: Some("@e@a".into()),
                ..Default::default()
            }),
        ),
    );
    let failure = terminal_failure(f.complete(req, None, "released").await);
    assert!(failure.error_message.contains("released entity locks"));
    assert_eq!(f.flow.0.load(Relaxed), 0);
}

#[tokio::test]
async fn oversized_replacement_fails_without_unlocks() {
    let mut f = Fixture::new().await;
    let req = request(
        vec![
            registered_start(),
            record(
                0,
                Event::EntityLockRequested(EntityLockRequestedEvent {
                    critical_section_id: "section".into(),
                    lock_set: vec!["@e@a".into()],
                    ..Default::default()
                }),
            ),
            record(
                -1,
                Event::GenericEvent(GenericEvent {
                    data: Some("x".repeat(131072)),
                }),
            ),
            completed("failed"),
        ],
        "repair",
        None,
    );
    let limits = WorkerLimits::default()
        .with_completion_bytes(65536)
        .unwrap();
    let failure = terminal_failure(f.complete(req, Some(limits), "oversize").await);
    assert_eq!(failure.error_type, "OrchestratorResponseTooLarge");
    assert!(failure.is_non_retriable);
    assert_eq!(f.flow.0.load(Relaxed), 0);
}

fn parallel_start() -> HistoryEvent {
    let mut event = registered_start();
    if let Some(Event::ExecutionStarted(s)) = &mut event.event_type {
        s.input = Some(json!("parallel").to_string());
    }
    event
}
fn parallel(id: i32, name: &str) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        ..scheduled(0, name)
    }
}

#[tokio::test]
async fn rewind_reissues_only_the_failed_parallel_activity() {
    let mut f = Fixture::new().await;
    let mut req = terminal();
    req.past_events = vec![
        begin(),
        parallel_start(),
        parallel(0, "bad"),
        parallel(1, "good"),
        begin(),
        success(1, "\"kept\""),
        failed(0, "offline"),
        completed("offline"),
    ];
    let (_, mut past) = replacement(f.complete(req, None, "rewind").await);
    let wake = request(past.clone(), "wake", None);
    let action = f.complete(wake.clone(), None, "wake").await;
    assert_eq!(action.id, 0);
    let Some(Action::ScheduleTask(task)) = action.orchestrator_action_type else {
        panic!("missing retry")
    };
    assert_eq!(task.name, "bad");
    past.extend(wake.new_events);
    past.push(parallel(0, "bad"));
    let done = OrchestratorRequest {
        instance_id: INSTANCE.into(),
        past_events: past,
        new_events: vec![begin(), success(0, "\"recovered\"")],
        ..Default::default()
    };
    let action = f.complete(done, None, "finish").await;
    let Some(Action::CompleteOrchestration(end)) = action.orchestrator_action_type else {
        panic!("missing result")
    };
    assert_eq!(end.result.as_deref(), Some(r#"["recovered","kept"]"#));
}

fn turn(past: Vec<HistoryEvent>, new: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: INSTANCE.into(),
        past_events: [vec![begin(), registered_start()], past].concat(),
        new_events: [vec![begin()], new].concat(),
        ..Default::default()
    }
}

// Go accepts a schedule from before version inheritance, and another case.
#[tokio::test]
async fn go_versions_and_names_match_recorded_schedules() {
    let mut f = Fixture::new().await;
    let kept = || success(0, "\"kept\"");
    let named = |name: &str, version: Option<&str>| {
        let mut event = scheduled(0, name);
        if let Some(Event::TaskScheduled(task)) = &mut event.event_type {
            task.version = version.map(Into::into);
        }
        event
    };
    for event in [named("good", None), named("GOOD", Some("1"))] {
        let action = f
            .complete(turn(vec![event], vec![kept()]), None, "legacy")
            .await;
        assert_eq!(action.id, 1);
        assert!(matches!(
            action.orchestrator_action_type,
            Some(Action::ScheduleTask(_))
        ));
    }
    for version in ["", "2"] {
        let req = turn(vec![named("good", Some(version))], vec![kept()]);
        let details = terminal_failure(f.complete(req, None, "version").await);
        assert!(details.error_message.contains("non-deterministic"));
    }
}

#[tokio::test]
async fn only_a_proven_code_change_fails_the_instance() {
    let mut f = Fixture::new().await;
    let marker = record(-1, Event::GenericEvent(Default::default()));
    let healthy = turn(
        vec![marker.clone(), scheduled(0, "good"), marker.clone()],
        vec![success(0, "\"kept\"")],
    );
    let action = f.complete(healthy, None, "marker").await;
    assert!(matches!(
        action.orchestrator_action_type,
        Some(Action::ScheduleTask(_))
    ));
    let changed = || scheduled(0, "bad");
    let kept = || success(0, "\"kept\"");
    let details = terminal_failure(
        f.complete(turn(vec![changed()], vec![kept()]), None, "changed")
            .await,
    );
    assert!(details.error_message.contains("non-deterministic"));
    let rewound = terminal().new_events.remove(1);
    let mut settled = vec![];
    for (case, req) in [
        ("rewound", turn(vec![changed(), kept(), rewound], vec![])),
        ("marked", turn(vec![changed(), marker], vec![kept()])),
        (
            "unreadable",
            turn(vec![scheduled(0, "good")], vec![HistoryEvent::default()]),
        ),
        (
            "unreadable after a change",
            turn(vec![changed()], vec![HistoryEvent::default()]),
        ),
        (
            "failure without details",
            turn(
                vec![scheduled(0, "good")],
                vec![record(
                    -1,
                    Event::TaskFailed(TaskFailedEvent {
                        task_scheduled_id: 0,
                        failure_details: None,
                    }),
                )],
            ),
        ),
        (
            "unknown result",
            turn(vec![scheduled(0, "good")], vec![success(7, "null")]),
        ),
        (
            "duplicate result",
            turn(vec![scheduled(0, "good"), kept()], vec![kept()]),
        ),
    ] {
        if let (_, Settlement::Complete(_)) = f.deliver(req, None, "doubtful").await {
            settled.push(case);
        }
    }
    assert_eq!(settled, [""; 0], "these cases must be abandoned");
}
