//! Drive the SDK client through the same unary gRPC boundary as the Go rewind tests.

use durabletask::{
    Client, RewindError,
    failure_details::InvalidArgument,
    wire::{RewindInstanceRequest, RewindInstanceResponse},
};
use prost::Message;
use std::{
    convert::Infallible,
    future::{pending, ready},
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

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone)]
enum Reply {
    Accept,
    Reject(Status),
    Hold,
}

#[derive(Clone)]
struct Sidecar {
    calls: mpsc::Sender<Request<RewindInstanceRequest>>,
    reply: Reply,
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
            if request.uri().path() != "/TaskHubSidecarService/RewindInstance" {
                return Ok(Status::unimplemented("unexpected management RPC").into_http());
            }
            let codec =
                tonic_prost::ProstCodec::<RewindInstanceResponse, RewindInstanceRequest>::new();
            Ok(Grpc::new(codec).unary(service, request).await)
        })
    }
}

impl UnaryService<RewindInstanceRequest> for Sidecar {
    type Response = RewindInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<RewindInstanceRequest>) -> Self::Future {
        let reply = self.reply.clone();
        let sent = self.calls.try_send(request);
        Box::pin(async move {
            sent.map_err(|_| Status::internal("unexpected extra rewind"))?;
            match reply {
                Reply::Accept => Ok(Response::new(RewindInstanceResponse {})),
                Reply::Reject(error) => Err(error),
                Reply::Hold => pending().await,
            }
        })
    }
}

struct Fixture {
    client: Client,
    calls: mpsc::Receiver<Request<RewindInstanceRequest>>,
    // Dropping the set aborts the listener even on assertion failure.
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture(reply: Reply) -> Fixture {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let (tx, calls) = mpsc::channel(4);
    let service = Sidecar { calls: tx, reply };
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    let client = Client::emulator(port, "rewind-test").await.unwrap();
    Fixture {
        client,
        calls,
        _server: server,
    }
}

fn require_send<T: Send>(value: T) -> T {
    value
}

#[tokio::test]
async fn enqueue_only_preserves_omitted_empty_and_recorded_reasons() {
    let mut f = fixture(Reply::Accept).await;
    for reason in [None, Some(""), Some("dependency repaired")] {
        let call = f
            .client
            .rewind("failed-instance", reason.map(str::to_owned));
        timeout(LIMIT, require_send(call)).await.unwrap().unwrap();
        let received = f.calls.try_recv().unwrap();
        assert_eq!(received.metadata().get("taskhub").unwrap(), "rewind-test");
        let message = received.into_inner();
        assert_eq!(message.instance_id, "failed-instance");
        assert_eq!(message.reason.as_deref(), reason);
        assert!(f.calls.is_empty());
    }
}

#[derive(Debug)]
struct InvalidOption;

impl std::fmt::Display for InvalidOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid rewind option")
    }
}

impl std::error::Error for InvalidOption {}

#[tokio::test]
async fn invalid_ids_and_configuration_fail_before_transport_with_their_causes() {
    let mut f = fixture(Reply::Accept).await;
    for id in ["", "@counter@key", "@", "@not-an-orchestration"] {
        let err = f.client.rewind(id, None).await.unwrap_err();
        assert!(err.is::<InvalidArgument>());
        assert_eq!(
            err.downcast_ref::<RewindError>(),
            Some(&RewindError::InvalidArgument)
        );
    }
    let err = f
        .client
        .rewind_with("instance", |_| Err(InvalidOption.into()), pending())
        .await
        .unwrap_err();
    assert!(err.is::<InvalidArgument>());
    assert!(err.chain().any(|cause| cause.is::<InvalidOption>()));

    let err = f
        .client
        .rewind_with(
            "instance",
            |request| {
                request.instance_id = "different".into();
                Ok(())
            },
            pending(),
        )
        .await
        .unwrap_err();
    assert!(err.is::<InvalidArgument>());
    assert!(f.calls.is_empty());
}

#[tokio::test]
async fn rpc_failures_keep_the_durable_category_and_original_grpc_status() {
    for (code, kind) in [
        (Code::InvalidArgument, RewindError::InvalidArgument),
        (Code::NotFound, RewindError::InstanceNotFound),
        (Code::FailedPrecondition, RewindError::InvalidState),
        (Code::Unimplemented, RewindError::FeatureNotSupported),
        (Code::Cancelled, RewindError::Cancelled),
        (Code::DeadlineExceeded, RewindError::DeadlineExceeded),
        (Code::AlreadyExists, RewindError::DuplicateInstance),
        (Code::Unavailable, RewindError::Rpc),
    ] {
        let mut f = fixture(Reply::Reject(Status::new(code, "rewind rejected"))).await;
        let err = f.client.rewind("instance", None).await.unwrap_err();
        assert_eq!(err.downcast_ref::<RewindError>(), Some(&kind));
        let status = err.downcast_ref::<Status>().unwrap();
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), "rewind rejected");
        assert_eq!(
            f.calls.try_recv().unwrap().into_inner().instance_id,
            "instance"
        );
        assert!(f.calls.is_empty());
    }
}

#[tokio::test]
async fn durable_error_info_takes_precedence_over_a_generic_not_found() {
    // google.rpc.Status code 5, details[0] = ErrorInfo { reason: "TASK_HUB_NOT_FOUND" }.
    let info = prost_types::Any {
        type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
        value: b"\x0a\x12TASK_HUB_NOT_FOUND".to_vec(),
    };
    let mut bytes = vec![0x08, 5, 0x1a];
    info.encode_length_delimited(&mut bytes).unwrap();
    let status = Status::with_details(Code::NotFound, "hub missing", bytes.clone().into());
    let mut f = fixture(Reply::Reject(status)).await;
    let err = f.client.rewind("failed", None).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<RewindError>(),
        Some(&RewindError::TaskHubNotFound)
    );
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().details(),
        bytes.as_slice()
    );
}

#[tokio::test]
async fn cancellation_during_enqueue_returns_cancelled_after_server_receipt() {
    let mut f = fixture(Reply::Hold).await;
    let cancel = async {
        let received = f.calls.recv().await.unwrap();
        assert_eq!(received.into_inner().instance_id, "instance");
    };
    let call = f.client.rewind_with("instance", |_| Ok(()), cancel);
    let err = timeout(LIMIT, call).await.unwrap().unwrap_err();
    assert_eq!(
        err.downcast_ref::<RewindError>(),
        Some(&RewindError::Cancelled)
    );
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::Cancelled
    );
    assert!(f.calls.is_empty());
}

#[tokio::test]
async fn already_cancelled_never_reaches_the_service() {
    let mut f = fixture(Reply::Reject(Status::unimplemented(
        "rewind is not implemented",
    )))
    .await;
    let err = f
        .client
        .rewind_with("instance", |_| Ok(()), ready(()))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<RewindError>(),
        Some(&RewindError::Cancelled)
    );
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::Cancelled
    );
    assert!(f.calls.is_empty());
}
