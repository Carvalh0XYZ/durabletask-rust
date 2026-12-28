//! Go client/client_grpc_test.go cases through the SDK's StartInstance transport.

use anyhow::Result;
use durabletask::{
    Client, start_request,
    wire::{
        CreateInstanceRequest, CreateInstanceResponse, OrchestrationStatus as Status, TraceContext,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::Value;
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tokio::{sync::mpsc, task::JoinSet};
use tonic::{
    Code, Request, Response,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::{Server, server::TcpIncoming},
};
use uuid::Uuid;

// Same loopback boundary as tests/rewind_client.rs. Capture what the peer decodes.
#[derive(Clone)]
struct Sidecar(mpsc::Sender<Request<CreateInstanceRequest>>);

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
            if request.uri().path() != "/TaskHubSidecarService/StartInstance" {
                return Ok(tonic::Status::unimplemented("unexpected RPC").into_http());
            }
            let codec =
                tonic_prost::ProstCodec::<CreateInstanceResponse, CreateInstanceRequest>::new();
            Ok(Grpc::new(codec).unary(service, request).await)
        })
    }
}

impl UnaryService<CreateInstanceRequest> for Sidecar {
    type Response = CreateInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, tonic::Status>;

    fn call(&mut self, request: Request<CreateInstanceRequest>) -> Self::Future {
        let reject = request.get_ref().instance_id == "duplicate";
        let captured = self.0.try_send(request);
        Box::pin(async move {
            captured.map_err(|_| tonic::Status::internal("unexpected additional start"))?;
            if reject {
                return Err(tonic::Status::already_exists("duplicate instance"));
            }
            Ok(Response::new(CreateInstanceResponse {
                instance_id: "service-id".into(),
            }))
        })
    }
}

struct Fixture {
    client: Client,
    calls: mpsc::Receiver<Request<CreateInstanceRequest>>,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture() -> Result<Fixture> {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
    let port = incoming.local_addr()?.port();
    let (tx, calls) = mpsc::channel(4);
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(Sidecar(tx))
            .serve_with_incoming(incoming),
    );
    Ok(Fixture {
        client: Client::emulator(port, "start-test").await?,
        calls,
        _server: server,
    })
}

fn request(version: Option<&str>) -> CreateInstanceRequest {
    CreateInstanceRequest {
        name: "orchestration".into(),
        version: version.map(str::to_owned),
        ..Default::default()
    }
}

#[tokio::test]
async fn default_version_and_explicit_unversioned_override_reach_start_instance() -> Result<()> {
    let mut f = fixture().await?;
    let mut starts = f.client.with_default_version("v2");
    let mut ids = std::collections::HashSet::new();
    for (version, expected) in [
        (None, "v2"),
        (Some(""), ""),
        (Some("v3"), "v3"),
        (None, "v2"),
    ] {
        assert_eq!(starts.schedule(request(version)).await?, "service-id");
        let call = f.calls.try_recv()?;
        assert_eq!(call.metadata().get("taskhub").unwrap(), "start-test");
        let received = call.into_inner();
        assert_eq!(received.name, "orchestration");
        assert_eq!(received.version.as_deref(), Some(expected));
        assert!(received.input.is_none());
        let id = Uuid::parse_str(&received.instance_id)?;
        assert_eq!(id.get_version_num(), 7);
        assert_eq!(id.to_string(), received.instance_id);
        assert!(ids.insert(id));
    }
    assert!(f.calls.is_empty());
    Ok(())
}

#[test]
fn nil_dedupe_restores_the_service_default() -> Result<()> {
    let mut req = CreateInstanceRequest::default();
    req.set_dedupe_statuses(Some(&[Status::Running as i32]))?;
    assert!(req.orchestration_id_reuse_policy.is_some());
    req.set_dedupe_statuses(None)?;
    assert!(req.orchestration_id_reuse_policy.is_none());
    let decoded = CreateInstanceRequest::decode(req.encode_to_vec().as_slice())?;
    assert!(decoded.orchestration_id_reuse_policy.is_none());
    Ok(())
}

#[test]
fn empty_dedupe_allows_every_stable_status_in_wire_order() -> Result<()> {
    let mut req = CreateInstanceRequest::default();
    req.set_dedupe_statuses(Some(&[]))?;
    let decoded = CreateInstanceRequest::decode(req.encode_to_vec().as_slice())?;
    assert_eq!(
        decoded
            .orchestration_id_reuse_policy
            .unwrap()
            .replaceable_status,
        [0, 1, 3, 4, 5, 6, 7],
    );
    Ok(())
}

#[test]
fn running_and_pending_are_removed_and_invalid_updates_are_atomic() -> Result<()> {
    let mut req = CreateInstanceRequest::default();
    let running = i32::from(Status::Running);
    let pending = i32::from(Status::Pending);
    req.set_dedupe_statuses(Some(&[running, pending]))?;
    assert_eq!(
        req.orchestration_id_reuse_policy
            .as_ref()
            .unwrap()
            .replaceable_status,
        [1, 3, 4, 5, 7],
    );
    let previous = req.clone();
    req.set_dedupe_statuses(Some(&[pending, running, pending]))?;
    assert_eq!(req, previous);
    for invalid in [i32::from(Status::ContinuedAsNew), -1, 99] {
        assert!(req.set_dedupe_statuses(Some(&[running, invalid])).is_err());
        assert_eq!(req, previous);
    }
    Ok(())
}

#[tokio::test]
async fn full_dedupe_preserves_an_empty_policy_and_unrelated_start_fields() -> Result<()> {
    let mut f = fixture().await?;
    let mut req = start_request("explicit", "orchestration", None, Some(Value::Null))?;
    req.scheduled_start_timestamp = Some(Timestamp {
        seconds: 1_800_000_000,
        nanos: 123_000_000,
    });
    req.execution_id = Some("execution-1".into());
    req.parent_trace_context = Some(TraceContext {
        trace_parent: "synthetic-parent".into(),
        ..Default::default()
    });
    req.add_tags(&[("region".into(), "west".into())].into())?;
    req.add_context_fields(&[("correlation".into(), "example".into())].into())?;
    req.set_dedupe_statuses(Some(&[0, 1, 3, 4, 5, 6, 7]))?;
    let mut expected = req.clone();
    expected.version = Some("v2".into());
    f.client.with_default_version("v2").schedule(req).await?;
    let received = f.calls.try_recv()?.into_inner();
    assert_eq!(received, expected);
    assert_eq!(received.input.as_deref(), Some("null"));
    assert!(
        received
            .orchestration_id_reuse_policy
            .unwrap()
            .replaceable_status
            .is_empty()
    );

    let plain = start_request("plain", "orchestration", None, None)?;
    f.client.schedule(plain.clone()).await?;
    assert_eq!(f.calls.try_recv()?.into_inner(), plain);
    f.client
        .with_default_version("")
        .schedule(plain.clone())
        .await?;
    assert_eq!(f.calls.try_recv()?.into_inner(), plain);
    Ok(())
}

#[tokio::test]
async fn invalid_identity_stays_local_and_duplicate_start_is_never_retried() -> Result<()> {
    let mut f = fixture().await?;
    let mut starts = f.client.with_default_version("v2");
    assert!(
        starts
            .schedule(CreateInstanceRequest::default())
            .await
            .is_err()
    );
    let mut reserved = request(None);
    reserved.instance_id = "@counter@key".into();
    assert!(starts.schedule(reserved).await.is_err());
    assert!(f.calls.is_empty());

    let duplicate = start_request("duplicate", "orchestration", None, None)?;
    let error = starts.schedule(duplicate).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        Code::AlreadyExists
    );
    assert_eq!(f.calls.try_recv()?.get_ref().instance_id, "duplicate");
    assert!(f.calls.is_empty());
    Ok(())
}
