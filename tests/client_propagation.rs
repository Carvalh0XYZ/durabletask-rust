//! Behavioral ports from durabletask-go/client/{client_grpc_tracing,grpc_worker}_test.go (Apache-2.0).
use durabletask::{
    Client, EntityId, SignalEntityOptions,
    client_propagation::{ClientTracerProvider, populate_action_trace_contexts},
    start_request,
    tracing::{Span, SpanContext, SpanKind, SpanStatus, Tracer},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::{sync::mpsc, task::JoinSet};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::{Server, server::TcpIncoming},
};

type ScopedSpan = (&'static str, Span);
#[derive(Default, Clone)]
struct Recorder(Arc<Mutex<Vec<ScopedSpan>>>);
impl ClientTracerProvider for Recorder {
    fn tracer(&self, scope: &'static str) -> Tracer {
        let log = self.clone();
        Tracer::new(move |span: &Span| log.0.lock().unwrap().push((scope, span.clone())))
    }
}

fn caller(sampled: bool) -> TraceContext {
    TraceContext {
        trace_parent: format!(
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-0{}",
            u8::from(sampled)
        ),
        trace_state: Some("vendor=value".into()),
        ..Default::default()
    }
}

enum Call {
    Start(CreateInstanceRequest),
    Event(RaiseEventRequest),
    Signal(SignalEntityRequest),
}
#[derive(Clone)]
struct Sidecar(mpsc::Sender<Call>);
impl NamedService for Sidecar {
    const NAME: &'static str = "TaskHubSidecarService";
}

macro_rules! unary {
    ($request:ty, $variant:ident, $response:ty, $reply:expr) => {
        impl UnaryService<$request> for Sidecar {
            type Response = $response;
            type Future = BoxFuture<Response<Self::Response>, Status>;
            fn call(&mut self, request: Request<$request>) -> Self::Future {
                if self.0.is_closed() {
                    return Box::pin(async { Err(Status::unavailable("unavailable")) });
                }
                let sent = self.0.try_send(Call::$variant(request.into_inner()));
                Box::pin(async move {
                    sent.map_err(|_| Status::internal("unexpected RPC"))?;
                    Ok(Response::new($reply))
                })
            }
        }
    };
}
unary!(
    CreateInstanceRequest,
    Start,
    CreateInstanceResponse,
    CreateInstanceResponse {
        instance_id: "accepted".into()
    }
);
unary!(
    RaiseEventRequest,
    Event,
    RaiseEventResponse,
    RaiseEventResponse {}
);
unary!(
    SignalEntityRequest,
    Signal,
    SignalEntityResponse,
    SignalEntityResponse {}
);

impl Service<http::Request<Body>> for Sidecar {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            macro_rules! serve {
                ($response:ty, $request:ty) => {
                    Grpc::new(tonic_prost::ProstCodec::<$response, $request>::new())
                        .unary(service, req)
                        .await
                };
            }
            Ok(match req.uri().path() {
                "/TaskHubSidecarService/StartInstance" => {
                    serve!(CreateInstanceResponse, CreateInstanceRequest)
                }
                "/TaskHubSidecarService/RaiseEvent" => {
                    serve!(RaiseEventResponse, RaiseEventRequest)
                }
                "/TaskHubSidecarService/SignalEntity" => {
                    serve!(SignalEntityResponse, SignalEntityRequest)
                }
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}

struct Fixture {
    client: Client,
    calls: mpsc::Receiver<Call>,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
        let port = incoming.local_addr()?.port();
        let (tx, calls) = mpsc::channel(8);
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(Sidecar(tx))
                .serve_with_incoming(incoming),
        );
        Ok(Self {
            client: Client::emulator(port, "trace-hub").await?,
            calls,
            _server: server,
        })
    }
    fn start_parent(&mut self) -> TraceContext {
        let Call::Start(body) = self.calls.try_recv().unwrap() else {
            panic!("expected start")
        };
        body.parent_trace_context.unwrap()
    }
    fn signal_parent(&mut self) -> Option<TraceContext> {
        let Call::Signal(body) = self.calls.try_recv().unwrap() else {
            panic!("expected signal")
        };
        assert_eq!(body.name, "add");
        body.parent_trace_context
    }
}

#[tokio::test]
async fn start_and_event_export_sibling_producers() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let log = Recorder::default();
    f.client.set_go_tracer_provider(Some(&log));
    let parent = SpanContext::try_from(&caller(true))?;
    let start = start_request("instance-1", "Orch", Some("1.0"), None)?;
    let id = parent.clone().scope_async(f.client.schedule(start)).await?;
    parent
        .clone()
        .scope_async(f.client.raise_event(&id, "Approved", None))
        .await?;
    let propagated = SpanContext::try_from(&f.start_parent())?;
    let Call::Event(body) = f.calls.try_recv()? else {
        panic!("expected event")
    };
    assert_eq!(body.instance_id, "accepted");
    assert_eq!(body.name, "Approved");
    let spans = log.0.lock().unwrap();
    assert_eq!(spans.len(), 2);
    for (scope, span) in spans.iter() {
        assert_eq!(*scope, "Microsoft.DurableTask");
        assert_eq!(span.kind, SpanKind::Producer);
        assert_eq!(span.parent.as_ref(), Some(&parent));
        assert_eq!(span.context.trace_id(), parent.trace_id());
        assert_eq!(span.status, SpanStatus::Unset);
    }
    let create = &spans[0].1;
    let event = &spans[1].1;
    assert_eq!(create.name, "create_orchestration:Orch@(1.0)");
    assert_eq!(create.attributes["durabletask.type"], "orchestration");
    assert_eq!(create.attributes["durabletask.task.name"], "Orch");
    assert_eq!(create.attributes["durabletask.task.version"], "1.0");
    assert_eq!(
        create.attributes["durabletask.task.instance_id"],
        "instance-1"
    );
    assert_eq!(propagated, create.context);
    assert_eq!(propagated.trace_state(), Some("vendor=value"));
    assert_ne!(propagated.span_id(), parent.span_id());
    assert_ne!(propagated.span_id(), event.context.span_id());
    assert_eq!(event.name, "orchestration_event:Approved");
    assert_eq!(event.attributes["durabletask.type"], "event");
    assert_eq!(event.attributes["durabletask.task.name"], body.name);
    assert_eq!(
        event.attributes["durabletask.event.target_instance_id"],
        body.instance_id
    );
    Ok(())
}

#[tokio::test]
async fn standard_tracer_propagates_unsampled_child() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let spans = Arc::new(Mutex::new(Vec::new()));
    let sink = spans.clone();
    f.client.set_tracer(Tracer::new(move |span: &Span| {
        sink.lock().unwrap().push(span.clone())
    }));
    let parent = SpanContext::try_from(&caller(false))?;
    parent
        .clone()
        .scope_async(f.client.schedule(start_request("one", "Orch", None, None)?))
        .await?;
    let child = SpanContext::try_from(&f.start_parent())?;
    assert_eq!(child.trace_id(), parent.trace_id());
    assert_ne!(child.span_id(), parent.span_id());
    assert!(!child.is_sampled());
    assert_eq!(child.trace_state(), parent.trace_state());
    assert!(spans.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn clearing_provider_restores_direct_propagation() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let log = Recorder::default();
    f.client.set_go_tracer_provider(Some(&log));
    f.client.set_go_tracer_provider(None);
    for sampled in [true, false] {
        let wire = caller(sampled);
        SpanContext::try_from(&wire)?
            .scope_async(f.client.schedule(start_request(
                &format!("instance-{sampled}"),
                "Orch",
                None,
                None,
            )?))
            .await?;
        let sent = f.start_parent();
        assert_eq!(sent.trace_parent, wire.trace_parent);
        assert_eq!(sent.trace_state, wire.trace_state);
    }
    assert!(log.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn signal_forwards_caller_without_producer() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let id = EntityId::new("Counter", "c1")?;
    let log = Recorder::default();
    for enabled in [false, true] {
        if enabled {
            f.client.set_go_tracer_provider(Some(&log));
        }
        for sampled in [false, true] {
            let wire = caller(sampled);
            SpanContext::try_from(&wire)?
                .scope_async(f.client.go_signal_entity(&id, "add", Default::default()))
                .await?;
            let sent = f.signal_parent().unwrap();
            assert_eq!(sent.trace_parent, wire.trace_parent);
            assert_eq!(sent.trace_state, wire.trace_state);
        }
    }
    f.client
        .go_signal_entity(&id, "add", Default::default())
        .await?;
    assert!(f.signal_parent().is_none());
    assert!(log.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn explicit_signal_context_survives_with_or_without_caller() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let log = Recorder::default();
    f.client.set_go_tracer_provider(Some(&log));
    let id = EntityId::new("Counter", "c1")?;
    let explicit = caller(true);
    let options = SignalEntityOptions {
        parent_trace_context: Some(explicit.clone()),
        ..Default::default()
    };
    f.client
        .go_signal_entity(&id, "add", options.clone())
        .await?;
    assert_eq!(f.signal_parent().as_ref(), Some(&explicit));
    SpanContext::try_from(&caller(false))?
        .scope_async(f.client.go_signal_entity(&id, "add", options))
        .await?;
    assert_eq!(f.signal_parent(), Some(explicit));
    assert!(log.0.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn action_parents_are_distinct_and_stable() -> anyhow::Result<()> {
    let wire = caller(true);
    let started = |parent| HistoryEvent {
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            parent_trace_context: Some(parent),
            ..Default::default()
        })),
        ..Default::default()
    };
    let action = |id, kind| OrchestratorAction {
        id,
        orchestrator_action_type: Some(kind),
    };
    let mut actions = [
        action(
            1,
            Action::ScheduleTask(ScheduleTaskAction {
                name: "activity".into(),
                ..Default::default()
            }),
        ),
        action(
            2,
            Action::CreateSubOrchestration(CreateSubOrchestrationAction {
                name: "child".into(),
                instance_id: "child-id".into(),
                ..Default::default()
            }),
        ),
        action(
            3,
            Action::ScheduleTask(ScheduleTaskAction {
                name: "existing".into(),
                parent_trace_context: Some(wire.clone()),
                ..Default::default()
            }),
        ),
    ];
    let original = actions.clone();
    populate_action_trace_contexts(&mut actions, &[], &[])?;
    assert_eq!(actions, original);
    let invalid = TraceContext {
        trace_parent: "malformed".into(),
        ..Default::default()
    };
    assert!(populate_action_trace_contexts(&mut actions, &[], &[started(invalid)]).is_err());
    let history = [started(wire.clone())];
    populate_action_trace_contexts(&mut actions, &history, &[])?;
    let Some(Action::ScheduleTask(task)) = &actions[0].orchestrator_action_type else {
        panic!("missing task")
    };
    let Some(Action::CreateSubOrchestration(child)) = &actions[1].orchestrator_action_type else {
        panic!("missing child")
    };
    let parent = SpanContext::try_from(&wire)?;
    let task = SpanContext::try_from(task.parent_trace_context.as_ref().unwrap())?;
    let child = SpanContext::try_from(child.parent_trace_context.as_ref().unwrap())?;
    for context in [&task, &child] {
        assert_eq!(context.trace_id(), parent.trace_id());
        assert_eq!(context.trace_state(), Some("vendor=value"));
        assert_eq!(context.flags(), parent.flags());
        assert_ne!(context.span_id(), parent.span_id());
    }
    assert_ne!(task.span_id(), child.span_id());
    assert_eq!(actions[2], original[2]);
    let populated = actions.clone();
    populate_action_trace_contexts(&mut actions, &[], &history)?;
    assert_eq!(actions, populated);
    Ok(())
}

#[tokio::test]
async fn traced_client_boundaries_include_upload_and_rpc_failures() -> anyhow::Result<()> {
    use durabletask::payload::{AsyncPayloadStore, PayloadCodec, PayloadError, PayloadPolicy};
    struct Offline;
    impl PayloadPolicy for Offline {}
    impl AsyncPayloadStore for Offline {
        async fn upload_async(&self, _: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
            Err(PayloadError::Store(Arc::new(std::io::Error::other(
                "store unavailable",
            ))))
        }
        async fn download_async(&self, _: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
            unreachable!()
        }
    }
    for upload in [true, false] {
        let mut f = Fixture::new().await?;
        let log = Recorder::default();
        f.client.set_go_tracer_provider(Some(&log));
        if !upload {
            f.calls.close();
        }
        let host = SpanContext::try_from(&caller(true))?;
        let start = start_request("instance-1", "Orch", None, Some(serde_json::json!("input")))?;
        let event = RaiseEventRequest {
            instance_id: "instance-1".into(),
            name: "Approved".into(),
            input: Some("data".into()),
        };
        let (a, b) = host
            .clone()
            .scope_async(async {
                if upload {
                    let mut payload = PayloadCodec::new(Some(&Offline), 1, 1024)
                        .unwrap()
                        .client(&mut f.client);
                    (
                        payload.schedule(start).await.unwrap_err(),
                        payload.raise_event(event).await.unwrap_err(),
                    )
                } else {
                    (
                        f.client.schedule(start).await.unwrap_err(),
                        f.client
                            .raise_event("instance-1", "Approved", None)
                            .await
                            .unwrap_err(),
                    )
                }
            })
            .await;
        let spans = log.0.lock().unwrap();
        assert_eq!(spans.len(), 2);
        for (i, error) in [a, b].iter().enumerate() {
            let span = &spans[i].1;
            assert_eq!(span.kind, SpanKind::Producer);
            assert_eq!(
                span.name,
                ["create_orchestration:Orch", "orchestration_event:Approved"][i]
            );
            assert_eq!(span.parent.as_ref(), Some(&host));
            assert_eq!(span.events.len(), 1);
            assert_eq!(span.events[0].name, "exception");
            assert_eq!(
                span.status,
                SpanStatus::Error(span.events[0].message.clone())
            );
            if upload {
                assert!(format!("{error:#}").contains("store unavailable"));
                assert_eq!(span.events[0].message, "payload storage failed");
            } else {
                assert_eq!(
                    error.downcast_ref::<tonic::Status>().unwrap().code(),
                    tonic::Code::Unavailable
                );
                assert!(span.events[0].message.contains("unavailable"));
            }
        }
        assert!(
            !spans[0]
                .1
                .attributes
                .contains_key("durabletask.task.version")
        );
        assert!(f.calls.try_recv().is_err());
    }
    Ok(())
}

#[tokio::test]
async fn ambient_host_survives_start_and_event_without_client_lifecycle() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let log = Recorder::default();
    let host = log
        .tracer("host")
        .start(durabletask::tracing::SpanOptions::new("host-request"))
        .unwrap();
    f.client.set_tracer(Tracer::propagate_only());
    host.context()
        .clone()
        .scope_async(async {
            f.client
                .schedule(start_request("instance", "Work", None, None)?)
                .await?;
            f.client.raise_event("instance", "event", None).await?;
            Ok::<(), anyhow::Error>(())
        })
        .await?;
    assert_eq!(f.start_parent(), TraceContext::from(host.context()));
    assert!(matches!(f.calls.try_recv(),Ok(Call::Event(e)) if e.name=="event"));
    drop(host);
    let spans = log.0.lock().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].1.name, "host-request");
    Ok(())
}
