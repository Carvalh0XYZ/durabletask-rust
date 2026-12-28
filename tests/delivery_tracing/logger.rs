//! Component logging and wire-level client trace policy.
use super::Log;
use anyhow::{Context as _, Result};
use durabletask::{
    Client, ReplayLogLevel as Level,
    client_lifecycle::ChannelOptions,
    connection_options::ConnectionOptions,
    delivery_tracing::logger::{Diagnostics, Handler, Logger},
    resource_id::AsyncCredential,
    start_request,
    tracing::{OrchestrationSpan, SpanKind, SpanOptions, TimerSpan, Tracer},
    wire::*,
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

// A Tokio blocking worker still has a runtime handle. Use an ordinary caller
// while this test's executor continues to serve the loopback RPCs.
async fn sync_caller<T: Send + 'static>(
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let (send, receive) = tokio::sync::oneshot::channel();
    let caller = std::thread::spawn(move || drop(send.send(run())));
    let answer = receive.await;
    if let Err(payload) = caller.join() {
        std::panic::resume_unwind(payload);
    }
    answer?
}

type Lines = Arc<Mutex<Vec<String>>>;
fn capture() -> (Lines, Handler) {
    let lines = Lines::default();
    let output = lines.clone();
    (
        lines,
        Arc::new(move |line| output.lock().unwrap().push(line.to_owned())),
    )
}
fn managed(port: u16) -> Result<ConnectionOptions<AsyncCredential>> {
    ConnectionOptions::parse(
        &format!("Endpoint=http://127.0.0.1:{port};TaskHub=default;Authentication=None"),
        None,
    )
}

#[tokio::test]
async fn application_logger_survives_core_and_managed_construction() -> Result<()> {
    let server = Fixture::new()?;
    let port = server.port;
    let (lines, handler) = capture();
    let logger = Arc::new(Logger::new("app", Level::Error, handler.clone()));
    let config = Diagnostics {
        logger: Some(logger.clone()),
        ..Default::default()
    };
    let mut client = config.client(|| Client::emulator(port, "default")).await?;
    let worker = config.worker(
        ChannelOptions::new(Some(&format!("127.0.0.1:{port}")), false)?,
        Default::default(),
    )?;
    let managed_client = config
        .managed_client(managed(port)?, |_| panic!("anonymous"), Arc::new(|| 0))
        .await?;
    let managed_worker = config.managed_worker(managed(port)?, Default::default())?;
    for component in [
        client.logger(),
        worker.logger(),
        managed_client.logger(),
        managed_worker.logger(),
    ] {
        assert!(Arc::ptr_eq(component, &logger));
        component.log(Level::Info, "filtered");
        component.log(Level::Error, "reported");
    }
    assert!(
        client
            .schedule(CreateInstanceRequest::default())
            .await
            .is_err()
    );
    let options = config.clone();
    sync_caller(move || -> Result<()> {
        let blocking = options.blocking(|| Client::emulator(port, "default"))?;
        let azure =
            options.managed_blocking(managed(port)?, |_| panic!("anonymous"), Arc::new(|| 0))?;
        for component in [blocking.logger(), azure.logger()] {
            assert!(Arc::ptr_eq(component, options.logger.as_ref().unwrap()));
            component.log(Level::Error, "reported");
        }
        Ok(())
    })
    .await?;
    assert_eq!(logger.level, Level::Error);
    assert!(logger.parent.is_none());
    assert!(Arc::ptr_eq(&logger.handler, &handler));
    let messages = lines.lock().unwrap();
    assert_eq!(messages.len(), 7);
    assert_eq!(
        messages.iter().filter(|s| s.ends_with("reported")).count(),
        6
    );
    assert!(messages.iter().any(|s| s.ends_with("schedule failed")));
    Ok(())
}

#[test]
fn conflicts_precede_both_connection_factories() -> Result<()> {
    let (_, handler) = capture();
    let logger = Arc::new(Logger::new("app", Level::Info, handler.clone()));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    for formatter in [false, true] {
        let mut options = Diagnostics {
            logger: Some(logger.clone()),
            ..Default::default()
        };
        if formatter {
            options.log_formatter = Some(Arc::new(|_, _, text| text.into()));
        } else {
            options.log_handler = Some(handler.clone());
        }
        let forbidden = || -> std::future::Ready<Result<Client>> {
            panic!("created channel before validation")
        };
        let sync = options
            .blocking(forbidden)
            .err()
            .context("accepted sync conflict")?;
        let asynchronous = runtime
            .block_on(options.client(forbidden))
            .err()
            .context("accepted async conflict")?;
        for e in [sync, asynchronous] {
            assert!(e.to_string().contains("cannot be combined"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn legacy_options_report_application_location_and_keep_handler() -> Result<()> {
    let server = Fixture::new()?;
    let port = server.port;
    let (lines, handler) = capture();
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let output = warnings.clone();
    let mut options = Diagnostics {
        log_handler: Some(handler.clone()),
        warning: Arc::new(move |warning| output.lock().unwrap().push(warning)),
        ..Default::default()
    };
    let (line1, line2, line3) = sync_caller(move || -> Result<_> {
        let first = line!() + 1;
        let client = options.blocking(|| Client::emulator(port, "default"))?;
        assert!(Arc::ptr_eq(&handler, &client.logger().handler));
        client.logger().log(Level::Warning, "record");
        let settings = managed(port)?;
        let anonymous = |_| -> Result<AsyncCredential> { panic!("anonymous") };
        let second = line!() + 1;
        let azure = options.managed_blocking(settings, anonymous, Arc::new(|| 0))?;
        assert!(Arc::ptr_eq(&handler, &azure.logger().handler));
        options.log_handler = None;
        options.log_formatter = Some(Arc::new(|_, _, text| format!("custom {text}")));
        let third = line!() + 1;
        let formatted = options.blocking(|| Client::emulator(port, "default"))?;
        assert_eq!(
            formatted.logger().format(Level::Info, "event"),
            "custom event"
        );
        Ok((first, second, third))
    })
    .await?;
    assert!(lines.lock().unwrap().iter().any(|s| s.ends_with("record")));
    let warnings = warnings.lock().unwrap();
    assert_eq!(warnings.len(), 3);
    for (warning, expected) in warnings.iter().zip([line1, line2, line3]) {
        assert!(warning.message.contains("log_handler"));
        assert_eq!(warning.caller.file(), file!());
        assert_eq!(warning.caller.line(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn blocking_opt_out_preserves_the_host_wire_context() -> Result<()> {
    let mut server = Fixture::new()?;
    let port = server.port;
    let log = Log::default();
    let host = Tracer::new(log.sink())
        .start(SpanOptions::new("host-request"))
        .unwrap();
    let context = host.context().clone();
    let mut options = Diagnostics::default().with_sink(log.sink());
    options.emit_trace_spans = false;
    sync_caller(move || -> Result<()> {
        let mut client = options.blocking(|| Client::emulator(port, "default"))?;
        context.scope(|| {
            let id = client.schedule(start_request("inst-1", "orchestrator", None, None)?)?;
            client.raise_event(&id, "event", None)
        })
    })
    .await?;
    let parent = server.pair()?;
    assert_eq!(parent, TraceContext::from(host.context()));
    #[expect(
        deprecated,
        reason = "Python client compatibility requires the legacy spanID field"
    )]
    let legacy = parent.span_id;
    assert_eq!(legacy, format!("{:016x}", host.context().span_id()));
    drop(host);
    let spans = log.read();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "host-request");
    Ok(())
}

#[tokio::test]
async fn default_clients_export_wire_producers_and_lifecycle_schema() -> Result<()> {
    let mut server = Fixture::new()?;
    let port = server.port;
    let log = Log::default();
    let config = Diagnostics::default().with_sink(log.sink());
    let mut client = config.client(|| Client::emulator(port, "default")).await?;
    let id = client
        .schedule(start_request("inst-1", "orchestrator", Some("2"), None)?)
        .await?;
    client.raise_event(&id, "event", None).await?;
    sync_caller(move || -> Result<()> {
        let mut client = config.blocking(|| Client::emulator(port, "default"))?;
        let id = client.schedule(start_request("inst-1", "orchestrator", Some("2"), None)?)?;
        client.raise_event(&id, "event", None)
    })
    .await?;
    let spans = log.read();
    assert_eq!(spans.len(), 4);
    for pair in spans.as_chunks::<2>().0 {
        assert_eq!(server.pair()?, TraceContext::from(&pair[0].context));
        assert!(pair.iter().all(|span| span.kind == SpanKind::Producer));
        let attrs = &pair[0].attributes;
        assert_eq!(attrs["durabletask.type"], "orchestration");
        assert_eq!(attrs["durabletask.task.name"], "orchestrator");
        assert_eq!(attrs["durabletask.task.version"], "2");
        assert_eq!(attrs["durabletask.task.instance_id"], "inst-1");
        assert_eq!(
            pair[1].attributes["durabletask.event.target_instance_id"],
            "inst-1"
        );
    }
    let tracer = Tracer::new(log.sink());
    let parent = &spans[0].context;
    tracer.record_timer(&TimerSpan {
        orchestration: "orchestrator",
        instance_id: "inst-1",
        timer_id: 7,
        fire_at: prost_types::Timestamp {
            seconds: 60,
            nanos: 0,
        },
        start_unix_nanos: None,
        parent: Some(parent),
    });
    tracer.record_orchestration(&OrchestrationSpan {
        name: "orchestrator",
        instance_id: "inst-1",
        parent: Some(parent),
        ..Default::default()
    });
    let exported = log.read();
    assert_eq!(exported[4].attributes["durabletask.task.task_id"], "7");
    assert_eq!(
        exported[4].attributes["durabletask.fire_at"],
        "1970-01-01T00:01:00+00:00"
    );
    assert_eq!(
        exported[5].attributes["durabletask.task.status"],
        "Completed"
    );
    Ok(())
}

enum Call {
    Start(Box<CreateInstanceRequest>),
    Event(RaiseEventRequest),
}
#[derive(Clone)]
struct Sidecar(mpsc::Sender<Call>);
impl NamedService for Sidecar {
    const NAME: &'static str = "TaskHubSidecarService";
}
impl UnaryService<()> for Sidecar {
    type Response = ();
    type Future = BoxFuture<Response<()>, Status>;
    fn call(&mut self, _: Request<()>) -> Self::Future {
        Box::pin(async { Ok(Response::new(())) })
    }
}
impl UnaryService<CreateInstanceRequest> for Sidecar {
    type Response = CreateInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, r: Request<CreateInstanceRequest>) -> Self::Future {
        let id = r.get_ref().instance_id.clone();
        let sent = self.0.try_send(Call::Start(Box::new(r.into_inner())));
        Box::pin(async move {
            sent.map_err(|_| Status::internal("extra start"))?;
            Ok(Response::new(CreateInstanceResponse { instance_id: id }))
        })
    }
}
impl UnaryService<RaiseEventRequest> for Sidecar {
    type Response = RaiseEventResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, r: Request<RaiseEventRequest>) -> Self::Future {
        let sent = self.0.try_send(Call::Event(r.into_inner()));
        Box::pin(async move {
            sent.map_err(|_| Status::internal("extra event"))?;
            Ok(Response::new(RaiseEventResponse {}))
        })
    }
}
impl Service<http::Request<Body>> for Sidecar {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, r: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            macro_rules! rpc {
                ($input:ty,$output:ty) => {
                    Grpc::new(tonic_prost::ProstCodec::<$output, $input>::new())
                        .unary(service, r)
                        .await
                };
            }
            Ok(match r.uri().path() {
                "/TaskHubSidecarService/Hello" => rpc!((), ()),
                "/TaskHubSidecarService/StartInstance" => {
                    rpc!(CreateInstanceRequest, CreateInstanceResponse)
                }
                "/TaskHubSidecarService/RaiseEvent" => rpc!(RaiseEventRequest, RaiseEventResponse),
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}
struct Fixture {
    port: u16,
    calls: mpsc::Receiver<Call>,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}
impl Fixture {
    fn new() -> Result<Self> {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
        let port = incoming.local_addr()?.port();
        let (tx, calls) = mpsc::channel(4);
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(Sidecar(tx))
                .serve_with_incoming(incoming),
        );
        Ok(Self {
            port,
            calls,
            _server: server,
        })
    }
    fn pair(&mut self) -> Result<TraceContext> {
        let Call::Start(start) = self.calls.try_recv()? else {
            anyhow::bail!("missing start")
        };
        let Call::Event(event) = self.calls.try_recv()? else {
            anyhow::bail!("missing event")
        };
        assert_eq!(start.instance_id, "inst-1");
        assert_eq!(start.name, "orchestrator");
        assert_eq!(event.instance_id, start.instance_id);
        assert_eq!(event.name, "event");
        start.parent_trace_context.context("missing parent")
    }
}
