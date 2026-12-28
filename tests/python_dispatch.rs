//! Check state conversion at the entity operation boundary.

use anyhow::Result;
use durabletask::{
    EntityId,
    entity_dispatch::{EntityContext, EntityRegistry},
    python_dispatch::EntityStateDecoder,
    wire::{
        EntityBatchRequest, EntityBatchResult, OperationRequest,
        operation_result::ResultType as Outcome,
    },
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{any::type_name, cell::Cell, collections::BTreeMap};

fn execute(
    state: Option<&str>,
    operations: &[&str],
    handler: impl Fn(&mut EntityContext<'_>) -> Result<Option<Value>> + Send + Sync + 'static,
) -> EntityBatchResult {
    let mut registry = EntityRegistry::default();
    registry.register("counter", handler).unwrap();
    let batch = EntityBatchRequest {
        instance_id: "@counter@key".into(),
        entity_state: state.map(str::to_owned),
        operations: operations
            .iter()
            .map(|name| OperationRequest {
                operation: (*name).into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    registry.execute(batch, "lease".into()).unwrap()
}

fn output(batch: &EntityBatchResult, index: usize) -> Value {
    let Some(Outcome::Success(success)) = &batch.results[index].result_type else {
        panic!("operation {index} failed: {:?}", batch.results[index]);
    };
    serde_json::from_str(success.result.as_deref().unwrap()).unwrap()
}

#[test]
fn absent_state_supplies_the_requested_default_without_persisting_it() {
    let batch = execute(None, &["read"], |ctx| {
        Ok(Some(json!([ctx.state_or(0_i32)?, ctx.state_or(17_i32)?])))
    });
    assert_eq!(output(&batch, 0), json!([0, 17]));
    assert!(batch.entity_state.is_none());
}

#[test]
fn matching_state_keeps_its_value_instead_of_using_the_fallback() {
    let batch = execute(Some("5"), &["read"], |ctx| {
        Ok(Some(json!(ctx.state_or(42_i32)?)))
    });
    assert_eq!(output(&batch, 0), 5);
    assert_eq!(batch.entity_state.as_deref(), Some("5"));
}

#[test]
fn quoted_integer_uses_the_destination_parser_without_changing_state() {
    let batch = execute(Some(r#""5""#), &["read"], |ctx| {
        Ok(Some(json!(ctx.parsed_state::<i32>()?)))
    });
    assert_eq!(output(&batch, 0), 5);
    assert_eq!(batch.entity_state.as_deref(), Some(r#""5""#));
}

#[test]
fn a_live_map_reconstructs_the_requested_record() {
    #[derive(Deserialize)]
    struct Counter {
        value: i32,
    }
    let batch = execute(None, &["write"], |ctx| {
        ctx.set_state(&json!({"value": 7}))?;
        let counter = ctx.state_or(Counter { value: -1 })?;
        Ok(Some(json!(counter.value)))
    });
    assert_eq!(output(&batch, 0), 7);
    assert_eq!(batch.entity_state.as_deref(), Some(r#"{"value":7}"#));
}

#[test]
fn custom_record_reconstruction_runs_on_the_live_map() {
    #[derive(Deserialize)]
    #[serde(try_from = "BTreeMap<String, i32>")]
    struct Wrapped(i32);
    impl TryFrom<BTreeMap<String, i32>> for Wrapped {
        type Error = &'static str;

        fn try_from(mut fields: BTreeMap<String, i32>) -> Result<Self, Self::Error> {
            fields.remove("n").map(Self).ok_or("missing n")
        }
    }
    let batch = execute(None, &["write"], |ctx| {
        ctx.set_state(&json!({"n": 3}))?;
        let wrapped = ctx.state_or(Wrapped(-1))?;
        Ok(Some(json!(wrapped.0)))
    });
    assert_eq!(output(&batch, 0), 3);
    assert_eq!(batch.entity_state.as_deref(), Some(r#"{"n":3}"#));
}

#[test]
fn converter_receives_verbatim_payload_and_the_requested_type_once() {
    #[derive(Default)]
    struct Recording {
        seen: Cell<Option<(String, &'static str)>>,
    }

    impl EntityStateDecoder for Recording {
        fn decode<T: DeserializeOwned>(&self, raw: &str) -> Result<T> {
            assert!(
                self.seen
                    .replace(Some((raw.to_owned(), type_name::<T>())))
                    .is_none()
            );
            Ok(serde_json::from_str(r#"{"parsed":true}"#)?)
        }
    }

    let batch = execute(Some(r#"{"x": 1}"#), &["read"], |ctx| {
        let decoder = Recording::default();
        let parsed = ctx.state_with::<BTreeMap<String, bool>>(&decoder)?;
        let (raw, target) = decoder.seen.take().unwrap();
        Ok(Some(json!([parsed, raw, target])))
    });
    assert_eq!(
        output(&batch, 0),
        json!([{"parsed": true}, r#"{"x": 1}"#, type_name::<BTreeMap<String, bool>>()])
    );
    assert_eq!(batch.entity_state.as_deref(), Some(r#"{"x": 1}"#));
}

#[test]
fn malformed_state_rejects_the_operation_and_restores_its_checkpoint() {
    for raw in [
        "null",
        "1.5",
        r#""not an integer""#,
        r#""128""#,
        "128",
        "not json",
    ] {
        let batch = execute(Some("5"), &["invalid", "read"], move |ctx| {
            if ctx.operation() == "invalid" {
                ctx.set_raw_state(raw);
                ctx.signal(&EntityId::new("audit", "key")?, "changed", None, None)?;
            }
            Ok(Some(json!(ctx.parsed_state::<i8>()?)))
        });
        assert!(matches!(
            batch.results[0].result_type,
            Some(Outcome::Failure(_))
        ));
        assert_eq!(output(&batch, 1), 5);
        assert!(batch.actions.is_empty());
        assert_eq!(batch.entity_state.as_deref(), Some("5"));
    }
}

#[test]
fn defaults_only_cover_absence_and_deletion() {
    let batch = execute(Some("0"), &["null", "zero", "delete"], |ctx| {
        match ctx.operation() {
            "null" => ctx.set_state(&Value::Null)?,
            "delete" => ctx.delete_state(),
            _ => {}
        }
        Ok(Some(json!(ctx.state_or(17_i32)?)))
    });
    assert!(matches!(
        batch.results[0].result_type,
        Some(Outcome::Failure(_))
    ));
    assert_eq!(output(&batch, 1), 0);
    assert_eq!(output(&batch, 2), 17);
    assert!(batch.entity_state.is_none());
}

// Recovery uses the real Workflow contract and the worker's gRPC stream.
use durabletask::{
    Client, Context, Progress, Retry, Workflow,
    rollover::{ContinueAsNew, RolloverProtocol},
    streamed_history::WorkerLimits,
    wire::{
        self, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action, work_item::Request as Delivery,
    },
    worker_drain::worker_run,
};
use std::{
    convert::Infallible,
    sync::Arc,
    task::{Context as PollContext, Poll},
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

#[derive(Clone, Copy)]
enum Output {
    Original,
    BadValue,
    BadType,
    Panic,
    Teardown,
    Suspend,
}

impl serde::Serialize for Output {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Original => serializer.serialize_str("original"),
            Self::BadValue => serializer.serialize_u128(u128::MAX),
            Self::BadType => {
                serde::Serialize::serialize(&BTreeMap::from([((1, 2), 3)]), serializer)
            }
            Self::Panic => panic!("output serialization exited"),
            _ => unreachable!(),
        }
    }
}

struct Flow {
    output: Output,
    wait: bool,
    reenter: bool,
}

impl Workflow for Flow {
    const NAME: &'static str = "orchestrator";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &["work"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        if input == "healthy" {
            return Ok(input);
        }
        if self.wait {
            ctx.wait_event("ready")?;
        }
        if matches!(self.output, Output::Teardown | Output::Suspend) {
            struct Cleanup(bool);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    if self.0 {
                        panic!("teardown failed");
                    }
                }
            }
            return ctx.guarded(|ctx| {
                let _cleanup = Cleanup(matches!(self.output, Output::Teardown));
                ctx.set_status(json!("waiting"));
                ctx.activity(
                    "work",
                    Value::Null,
                    Retry {
                        attempts: 1,
                        delay: Duration::ZERO,
                    },
                )
            });
        }
        ctx.complete_with(|ctx| {
            if self.reenter {
                ctx.continue_as_new(ContinueAsNew {
                    input: Some(json!("replacement")),
                    ..Default::default()
                })?;
                anyhow::ensure!(ctx.wait_event("unexpected").is_err());
                anyhow::ensure!(ctx.complete_with(|_| Ok("nested")).is_err());
            }
            Ok(self.output)
        })
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("an uncommitted activity cannot run")
    }
}

fn turn(instance: &str, input: &str, ready: bool) -> wire::OrchestratorRequest {
    let event = |event_type| wire::HistoryEvent {
        event_id: -1,
        event_type: Some(event_type),
        ..Default::default()
    };
    let mut new_events = vec![
        event(Event::OrchestratorStarted(Default::default())),
        event(Event::ExecutionStarted(wire::ExecutionStartedEvent {
            name: Flow::NAME.into(),
            version: Some(Flow::VERSION.into()),
            input: Some(json!(input).to_string()),
            ..Default::default()
        })),
    ];
    if ready {
        new_events.push(event(Event::EventRaised(wire::EventRaisedEvent {
            name: "ready".into(),
            input: None,
        })));
    }
    wire::OrchestratorRequest {
        instance_id: instance.into(),
        new_events,
        ..Default::default()
    }
}

fn terminal(response: &wire::OrchestratorResponse) -> &wire::CompleteOrchestrationAction {
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("expected one terminal action");
    };
    end
}

fn failed(response: &wire::OrchestratorResponse) -> &wire::TaskFailureDetails {
    let end = terminal(response);
    assert_eq!(
        end.orchestration_status,
        i32::from(wire::OrchestrationStatus::Failed)
    );
    assert!(end.result.is_none());
    end.failure_details.as_ref().unwrap()
}

fn reentrant(output: Output) -> wire::OrchestratorResponse {
    RolloverProtocol::Python
        .replay_turn(
            &Flow {
                output,
                wait: false,
                reenter: true,
            },
            turn("dispatch-recovery", "first", false),
        )
        .unwrap()
}

#[test]
fn encoding_keeps_original_output_when_conversion_requests_rollover() {
    let response = reentrant(Output::Original);
    let end = terminal(&response);
    assert_eq!(
        end.orchestration_status,
        i32::from(wire::OrchestrationStatus::Completed)
    );
    assert_eq!(end.result.as_deref(), Some(r#""original""#));
}

#[test]
fn encoding_range_error_overrides_reentrant_rollover() {
    let response = reentrant(Output::BadValue);
    let details = failed(&response);
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("out of range"));
}

#[test]
fn encoding_key_type_error_overrides_reentrant_rollover() {
    let response = reentrant(Output::BadType);
    let details = failed(&response);
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("key"));
}

#[test]
fn encoding_panic_overrides_reentrant_rollover() {
    let response = reentrant(Output::Panic);
    assert_eq!(
        failed(&response).error_message,
        "output serialization exited"
    );
}

#[test]
fn normal_suspension_survives_guarded_dispatch() {
    let flow = Flow {
        output: Output::Suspend,
        wait: false,
        reenter: false,
    };
    let response =
        durabletask::replay_turn(&flow, turn("dispatch-recovery", "first", false)).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert!(
        matches!(&response.actions[0].orchestrator_action_type, Some(Action::ScheduleTask(a)) if a.name == "work")
    );
    assert_eq!(response.custom_status.as_deref(), Some(r#""waiting""#));
}

#[test]
fn teardown_panic_does_not_erase_a_history_mismatch() {
    let mut req = turn("dispatch-recovery", "first", false);
    req.new_events.push(wire::HistoryEvent {
        event_id: 0,
        event_type: Some(Event::TaskScheduled(wire::TaskScheduledEvent {
            name: "wrong".into(),
            version: Some(Flow::VERSION.into()),
            ..Default::default()
        })),
        ..Default::default()
    });
    let flow = Flow {
        output: Output::Teardown,
        wait: false,
        reenter: false,
    };
    let error = durabletask::replay_turn(&flow, req).unwrap_err();
    assert!(error.to_string().contains("non-deterministic"));
    assert!(!error.to_string().contains("teardown failed"));
}

#[derive(Debug)]
enum Settlement {
    Complete(Box<wire::OrchestratorResponse>),
    Abandon(String),
}

#[derive(Clone)]
struct Scheduler {
    items: Arc<Vec<wire::WorkItem>>,
    calls: mpsc::Sender<Settlement>,
    reject: bool,
}

impl NamedService for Scheduler {
    const NAME: &'static str = "TaskHubSidecarService";
}

impl Service<http::Request<Body>> for Scheduler {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut PollContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/TaskHubSidecarService/Hello" => {
                    Grpc::new(ProstCodec::<(), ()>::new())
                        .unary(service, request)
                        .await
                }
                "/TaskHubSidecarService/GetWorkItems" => {
                    Grpc::new(ProstCodec::<wire::WorkItem, wire::GetWorkItemsRequest>::new())
                        .server_streaming(service, request)
                        .await
                }
                "/TaskHubSidecarService/CompleteOrchestratorTask" => {
                    Grpc::new(ProstCodec::<
                        wire::CompleteTaskResponse,
                        wire::OrchestratorResponse,
                    >::new())
                    .unary(service, request)
                    .await
                }
                "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem" => {
                    Grpc::new(ProstCodec::<
                        wire::AbandonOrchestrationTaskResponse,
                        wire::AbandonOrchestrationTaskRequest,
                    >::new())
                    .unary(service, request)
                    .await
                }
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}

impl UnaryService<()> for Scheduler {
    type Response = ();
    type Future = BoxFuture<Response<()>, Status>;

    fn call(&mut self, _: Request<()>) -> Self::Future {
        Box::pin(async { Ok(Response::new(())) })
    }
}

impl ServerStreamingService<wire::GetWorkItemsRequest> for Scheduler {
    type Response = wire::WorkItem;
    type ResponseStream = BoxStream<wire::WorkItem>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _: Request<wire::GetWorkItemsRequest>) -> Self::Future {
        let items = self.items.as_ref().clone();
        Box::pin(async move {
            let stream: Self::ResponseStream =
                Box::pin(tokio_stream::iter(items.into_iter().map(Ok)));
            Ok(Response::new(stream))
        })
    }
}

impl UnaryService<wire::OrchestratorResponse> for Scheduler {
    type Response = wire::CompleteTaskResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<wire::OrchestratorResponse>) -> Self::Future {
        let sent = self
            .calls
            .try_send(Settlement::Complete(Box::new(request.into_inner())));
        let reject = self.reject;
        Box::pin(async move {
            sent.map_err(|_| Status::internal("extra completion"))?;
            if reject {
                return Err(Status::unavailable("uncertain outcome"));
            }
            Ok(Response::new(Default::default()))
        })
    }
}

impl UnaryService<wire::AbandonOrchestrationTaskRequest> for Scheduler {
    type Response = wire::AbandonOrchestrationTaskResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<wire::AbandonOrchestrationTaskRequest>) -> Self::Future {
        let sent = self
            .calls
            .try_send(Settlement::Abandon(request.into_inner().completion_token));
        Box::pin(async move {
            sent.map_err(|_| Status::internal("extra abandonment"))?;
            Ok(Response::new(Default::default()))
        })
    }
}

async fn dispatch(
    output: Output,
    wait: bool,
    first: wire::OrchestratorRequest,
    reject: bool,
) -> (Result<()>, Vec<Progress>, Vec<Settlement>) {
    dispatch_with(output, wait, first, reject, None).await
}

async fn dispatch_with(
    output: Output,
    wait: bool,
    first: wire::OrchestratorRequest,
    reject: bool,
    limits: Option<WorkerLimits>,
) -> (Result<()>, Vec<Progress>, Vec<Settlement>) {
    let delivery = |token: &str, req| wire::WorkItem {
        completion_token: token.into(),
        request: Some(Delivery::OrchestratorRequest(req)),
    };
    let items = vec![
        delivery("original-token", first),
        delivery("next-token", turn("second", "healthy", false)),
    ];
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let (tx, mut calls) = mpsc::channel(6);
    let mut listener = JoinSet::new();
    listener.spawn(
        Server::builder()
            .add_service(Scheduler {
                items: Arc::new(items),
                calls: tx,
                reject,
            })
            .serve_with_incoming(incoming),
    );
    let mut client = Client::emulator(port, "dispatch-hub").await.unwrap();
    let flow = Flow {
        output,
        wait,
        reenter: false,
    };
    let mut acknowledged = Vec::new();
    let result = timeout(
        Duration::from_secs(5),
        client.work_with_control(
            "worker",
            &flow,
            Default::default(),
            limits,
            worker_run().0,
            |progress| {
                acknowledged.push(progress);
                acknowledged.len() < 2
            },
        ),
    )
    .await
    .unwrap();
    let mut settlements = Vec::new();
    while let Ok(call) = calls.try_recv() {
        settlements.push(call);
    }
    (result, acknowledged, settlements)
}

async fn failed_then_healthy(output: Output, wait: bool) -> wire::TaskFailureDetails {
    let (result, progress, calls) = dispatch(
        output,
        wait,
        turn("dispatch-recovery", "first", true),
        false,
    )
    .await;
    result.unwrap();
    assert_eq!(progress, [Progress::Completed, Progress::Completed]);
    let [Settlement::Complete(first), Settlement::Complete(second)] = calls.as_slice() else {
        panic!("expected two completions without abandonment: {calls:?}");
    };
    assert_eq!(first.instance_id, "dispatch-recovery");
    assert_eq!(first.completion_token, "original-token");
    assert!(first.custom_status.is_none());
    assert_eq!(second.instance_id, "second");
    assert_eq!(second.completion_token, "next-token");
    let end = terminal(second);
    assert_eq!(
        end.orchestration_status,
        i32::from(wire::OrchestrationStatus::Completed)
    );
    assert_eq!(end.result.as_deref(), Some(r#""healthy""#));
    failed(first).clone()
}

#[tokio::test]
async fn immediate_value_error_is_settled_once() {
    let details = failed_then_healthy(Output::BadValue, false).await;
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("out of range"));
}

#[tokio::test]
async fn resumed_value_error_is_settled_once() {
    let details = failed_then_healthy(Output::BadValue, true).await;
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("out of range"));
}

#[tokio::test]
async fn immediate_key_type_error_is_settled_once() {
    let details = failed_then_healthy(Output::BadType, false).await;
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("key"));
}

#[tokio::test]
async fn resumed_key_type_error_is_settled_once() {
    let details = failed_then_healthy(Output::BadType, true).await;
    assert!(details.error_type.ends_with(".JsonEncodeOutputException"));
    assert!(details.error_message.contains("key"));
}

#[tokio::test]
async fn serializer_unwind_does_not_poison_the_next_delivery() {
    let details = failed_then_healthy(Output::Panic, false).await;
    assert_eq!(details.error_message, "output serialization exited");
}

#[tokio::test]
async fn unwind_after_suspension_discards_status_and_uncommitted_work() {
    let details = failed_then_healthy(Output::Teardown, false).await;
    assert_eq!(details.error_message, "teardown failed");
}

#[tokio::test]
async fn uncertain_completion_stops_intake_without_abandoning_the_same_lease() {
    let (result, progress, calls) = dispatch(
        Output::BadType,
        false,
        turn("dispatch-recovery", "first", true),
        true,
    )
    .await;
    assert_eq!(
        result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    assert!(progress.is_empty());
    assert!(
        matches!(calls.as_slice(), [Settlement::Complete(first)] if first.completion_token == "original-token")
    );
}

#[tokio::test]
async fn rejected_registration_abandons_the_original_token_once() {
    let mut req = turn("dispatch-recovery", "first", false);
    let Some(Event::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
        panic!("missing start");
    };
    start.name = "wrong".into();
    let (result, progress, calls) = dispatch(Output::Panic, false, req, false).await;
    assert!(result.is_err());
    assert!(progress.is_empty());
    assert!(matches!(calls.as_slice(), [Settlement::Abandon(token)] if token == "original-token"));
}

#[tokio::test]
async fn incompatible_history_fails_the_instance_and_the_worker_continues() {
    let record = |event_id, event_type| wire::HistoryEvent {
        event_id,
        event_type: Some(event_type),
        ..Default::default()
    };
    let history = |name: &str, result_for| {
        let mut req = turn("changed", "first", false);
        req.past_events = std::mem::take(&mut req.new_events);
        req.past_events.extend([
            record(
                0,
                Event::TaskScheduled(wire::TaskScheduledEvent {
                    name: name.into(),
                    version: Some(Flow::VERSION.into()),
                    ..Default::default()
                }),
            ),
            record(
                1,
                Event::EntityLockRequested(wire::EntityLockRequestedEvent {
                    critical_section_id: "section".into(),
                    lock_set: vec!["@stock@1".into()],
                    ..Default::default()
                }),
            ),
        ]);
        req.new_events = vec![record(
            -1,
            Event::TaskCompleted(wire::TaskCompletedEvent {
                task_scheduled_id: result_for,
                result: Some("1".into()),
            }),
        )];
        req.orchestration_trace_context = Some(wire::OrchestrationTraceContext {
            span_id: Some("0123456789abcdef".into()),
            ..Default::default()
        });
        req
    };
    for limits in [None, Some(WorkerLimits::default())] {
        // The code calls another activity, or no activity at all.
        for (output, name) in [(Output::Suspend, "renamed"), (Output::Original, "work")] {
            let (result, progress, calls) =
                dispatch_with(output, false, history(name, 0), false, limits).await;
            result.unwrap();
            assert_eq!(progress, [Progress::Completed, Progress::Completed]);
            let [Settlement::Complete(first), Settlement::Complete(second)] = calls.as_slice()
            else {
                panic!("expected two completions: {calls:?}");
            };
            assert_eq!(first.completion_token, "original-token");
            assert_eq!(first.instance_id, "changed");
            assert_eq!(
                first
                    .orchestration_trace_context
                    .as_ref()
                    .and_then(|t| t.span_id.as_deref()),
                Some("0123456789abcdef")
            );
            let [unlock, end] = first.actions.as_slice() else {
                panic!("expected an unlock and a terminal action: {first:?}");
            };
            assert!(matches!(
                &unlock.orchestrator_action_type,
                Some(Action::SendEntityMessage(_))
            ));
            let Some(Action::CompleteOrchestration(end)) = &end.orchestrator_action_type else {
                panic!("expected a terminal action");
            };
            assert_eq!(
                end.orchestration_status,
                i32::from(wire::OrchestrationStatus::Failed)
            );
            assert!(end.failure_details.is_some());
            assert_eq!(second.completion_token, "next-token");
        }
        // Go ignores a result without an open task. Do not fail that instance.
        let mut unknown = history("work", 7);
        unknown.past_events.pop();
        let (result, progress, calls) =
            dispatch_with(Output::Suspend, false, unknown, false, limits).await;
        assert!(result.is_err() && progress.is_empty());
        assert!(
            matches!(calls.as_slice(), [Settlement::Abandon(token)] if token == "original-token")
        );
    }
}
