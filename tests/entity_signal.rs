//! Client signal options through the DTS protobuf and unary gRPC boundary.

use chrono::{DateTime, NaiveDate};
use durabletask::{
    Client, EntityId, SignalEntityOptions,
    failure_details::InvalidArgument,
    scheduled_models::ScheduleTime,
    wire::{SignalEntityRequest, SignalEntityResponse, TraceContext},
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use uuid::Uuid;

fn scheduled(time: ScheduleTime) -> SignalEntityOptions {
    SignalEntityOptions {
        scheduled_time: Some(time),
        ..Default::default()
    }
}

#[test]
fn naive_and_aware_client_signals_share_the_utc_instant() {
    let id = EntityId::python("Recorder", "k").unwrap();
    let mut ids = Vec::new();
    for text in [
        "2030-01-01T12:00:00",
        "2030-01-01T12:00:00Z",
        "2030-01-02T01:00:00+13:00",
    ] {
        let req = scheduled(text.parse().unwrap())
            .into_request(&id, "ping")
            .unwrap();
        assert_eq!(
            req.scheduled_time,
            Some(Timestamp {
                seconds: 1_893_499_200,
                nanos: 0
            })
        );
        assert_eq!(req.instance_id, "@recorder@k");
        assert!(req.input.is_none());
        assert!(req.request_time.is_some());
        let request_id = Uuid::parse_str(&req.request_id).unwrap();
        assert_eq!(request_id.get_version_num(), 4);
        assert!(!ids.contains(&request_id));
        ids.push(request_id);
    }
}

#[test]
fn direct_datetimes_keep_nanoseconds_before_the_epoch() {
    let time = DateTime::parse_from_rfc3339("1970-01-01T00:59:59.123456789+01:00").unwrap();
    let id = EntityId::new("Counter", "Case@Sensitive").unwrap();
    let req = scheduled(ScheduleTime::Aware(time))
        .into_request(&id, "add")
        .unwrap();
    assert_eq!(
        req.scheduled_time,
        Some(Timestamp {
            seconds: -1,
            nanos: 123_456_789
        })
    );
    assert_ne!(req.request_time, req.scheduled_time);
}

#[test]
fn typed_input_distinguishes_absence_null_and_serialization_failure() {
    let id = EntityId::new("counter", "a").unwrap();
    let options = || SignalEntityOptions {
        input: Some("old".into()),
        ..Default::default()
    };
    let absent = options()
        .with_input(None::<i32>)
        .unwrap()
        .into_request(&id, "add")
        .unwrap();
    assert!(absent.input.is_none());
    let null = options()
        .with_input(Some(Value::Null))
        .unwrap()
        .into_request(&id, "add")
        .unwrap();
    assert_eq!(null.input.as_deref(), Some("null"));
    let invalid = BTreeMap::from([((1, 2), "invalid JSON key")]);
    assert!(options().with_input(Some(invalid)).is_err());
}

#[derive(Clone)]
struct Sidecar {
    calls: mpsc::Sender<Request<SignalEntityRequest>>,
    reject: bool,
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
            if request.uri().path() != "/TaskHubSidecarService/SignalEntity" {
                return Ok(Status::unimplemented("unexpected RPC").into_http());
            }
            let codec = tonic_prost::ProstCodec::<SignalEntityResponse, SignalEntityRequest>::new();
            Ok(Grpc::new(codec).unary(service, request).await)
        })
    }
}

impl UnaryService<SignalEntityRequest> for Sidecar {
    type Response = SignalEntityResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<SignalEntityRequest>) -> Self::Future {
        let sent = self.calls.try_send(request);
        let reject = self.reject;
        Box::pin(async move {
            sent.map_err(|_| Status::internal("extra signal"))?;
            if reject {
                return Err(Status::unavailable("acknowledgement lost"));
            }
            Ok(Response::new(SignalEntityResponse {}))
        })
    }
}

struct Fixture {
    client: Client,
    calls: mpsc::Receiver<Request<SignalEntityRequest>>,
    _listener: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture(reject: bool) -> Fixture {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let (tx, calls) = mpsc::channel(8);
    let mut listener = JoinSet::new();
    listener.spawn(
        Server::builder()
            .add_service(Sidecar { calls: tx, reject })
            .serve_with_incoming(incoming),
    );
    let client = Client::emulator(port, "signal-hub").await.unwrap();
    Fixture {
        client,
        calls,
        _listener: listener,
    }
}

async fn enqueue(call: impl Future<Output = anyhow::Result<()>> + Send) -> anyhow::Result<()> {
    timeout(Duration::from_secs(5), call).await.unwrap()
}

#[tokio::test]
async fn scheduled_signal_carries_its_identity_input_timestamp_and_trace() {
    let mut f = fixture(false).await;
    let id = EntityId::new("Counter", "Case@Key").unwrap();
    let trace = TraceContext {
        trace_parent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        trace_state: Some("vendor=sample".into()),
        ..Default::default()
    };
    let options = SignalEntityOptions {
        scheduled_time: Some("2030-01-01T13:00:00.123456+01:00".parse().unwrap()),
        request_id: Some("explicit-id".into()),
        parent_trace_context: Some(trace.clone()),
        ..Default::default()
    }
    .with_input(Some(json!({"amount": 5})))
    .unwrap();
    enqueue(f.client.signal_entity_with_options(&id, "Add", options))
        .await
        .unwrap();
    let request = f.calls.try_recv().unwrap();
    assert_eq!(request.metadata().get("taskhub").unwrap(), "signal-hub");
    let body = request.into_inner();
    assert_eq!(body.instance_id, "@counter@Case@Key");
    assert_eq!(body.name, "Add");
    assert_eq!(body.request_id, "explicit-id");
    assert_eq!(body.input.as_deref(), Some(r#"{"amount":5}"#));
    assert_eq!(
        body.scheduled_time,
        Some(Timestamp {
            seconds: 1_893_499_200,
            nanos: 123_456_000
        })
    );
    assert!(body.request_time.is_some());
    assert_eq!(body.parent_trace_context, Some(trace));
    assert!(f.calls.is_empty());
}

#[tokio::test]
async fn immediate_signal_compatibility_and_raw_inputs_survive_the_wire() {
    let mut f = fixture(false).await;
    let id = EntityId::new("counter", "k").unwrap();
    for (input, expected) in [
        (None, None),
        (Some(Value::Null), Some("null")),
        (Some(json!("<&>")), Some(r#""<&>""#)),
    ] {
        enqueue(f.client.signal_entity(&id, "add", "caller-id", input))
            .await
            .unwrap();
        let req = f.calls.try_recv().unwrap().into_inner();
        assert_eq!(req.request_id, "caller-id");
        assert_eq!(req.input.as_deref(), expected);
        assert!(req.scheduled_time.is_none() && req.parent_trace_context.is_none());
    }
    for raw in ["", r#"{ "preserve": 1 }"#] {
        let options = SignalEntityOptions {
            input: Some(raw.into()),
            ..Default::default()
        };
        enqueue(f.client.signal_entity_with_options(&id, "add", options))
            .await
            .unwrap();
        let req = f.calls.try_recv().unwrap().into_inner();
        assert_eq!(req.input.as_deref(), Some(raw));
        assert!(req.scheduled_time.is_none());
    }
    assert!(f.calls.is_empty());
}

#[tokio::test]
async fn invalid_times_and_empty_identifiers_fail_before_transport() {
    let mut f = fixture(false).await;
    let id = EntityId::new("counter", "k").unwrap();
    let leap = NaiveDate::from_ymd_opt(2016, 12, 31)
        .unwrap()
        .and_hms_nano_opt(23, 59, 59, 1_000_000_000)
        .unwrap();
    for time in [
        ScheduleTime::Naive(leap),
        "0001-01-01T00:00:00+01:00".parse().unwrap(),
        "9999-12-31T23:59:59-01:00".parse().unwrap(),
    ] {
        let error = enqueue(
            f.client
                .signal_entity_with_options(&id, "add", scheduled(time)),
        )
        .await
        .unwrap_err();
        assert!(error.is::<InvalidArgument>());
    }
    enqueue(f.client.signal_entity(&id, "add", "", None))
        .await
        .unwrap_err();
    enqueue(
        f.client
            .signal_entity_with_options(&id, "", Default::default()),
    )
    .await
    .unwrap_err();
    assert!(f.calls.is_empty());
}

#[tokio::test]
async fn ambiguous_acknowledgement_retains_status_without_a_second_send() {
    let mut f = fixture(true).await;
    let id = EntityId::new("counter", "k").unwrap();
    let options = scheduled("2030-01-01T12:00:00Z".parse().unwrap());
    let error = enqueue(f.client.signal_entity_with_options(&id, "add", options))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::Unavailable
    );
    assert_eq!(
        f.calls.try_recv().unwrap().into_inner().instance_id,
        "@counter@k"
    );
    assert!(f.calls.is_empty());
}
