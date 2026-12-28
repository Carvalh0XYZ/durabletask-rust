//! Management RPCs through a loopback tonic sidecar.
use durabletask::{
    Client, ClientError, InstanceIdQuery, OrchestrationQuery, failure_details::InvalidArgument,
    retryable_wait_rpc_error, wire::*,
};
use prost::Message;
use std::{
    convert::Infallible,
    sync::Arc,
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

fn assert_error(error: &anyhow::Error, category: ClientError, code: Code) {
    assert_eq!(error.downcast_ref::<ClientError>(), Some(&category));
    assert_eq!(error.downcast_ref::<Status>().unwrap().code(), code);
}

#[test]
fn categories_preserve_grpc_codes_without_repeating_the_service_message() {
    for (code, category, message) in [
        (
            Code::AlreadyExists,
            ClientError::DuplicateInstance,
            "orchestration instance already exists",
        ),
        (
            Code::InvalidArgument,
            ClientError::InvalidArgument,
            "invalid argument",
        ),
        (
            Code::NotFound,
            ClientError::InstanceNotFound,
            "no such instance exists",
        ),
        (
            Code::FailedPrecondition,
            ClientError::InvalidState,
            "orchestration is not in a valid state for this operation",
        ),
        (
            Code::Unimplemented,
            ClientError::FeatureNotSupported,
            "feature is not supported",
        ),
        (Code::Cancelled, ClientError::Cancelled, "context canceled"),
        (
            Code::DeadlineExceeded,
            ClientError::DeadlineExceeded,
            "context deadline exceeded",
        ),
    ] {
        let error = ClientError::rpc("operation", Status::new(code, message), None);
        assert_error(&error, category, code);
        assert_eq!(error.to_string().matches(message).count(), 1);
    }
}

#[test]
fn unsupported_query_retains_the_service_explanation() {
    let reason = "server does not expose QueryInstances";
    let error = ClientError::rpc("query instances", Status::unimplemented(reason), None);
    assert_error(
        &error,
        ClientError::FeatureNotSupported,
        Code::Unimplemented,
    );
    assert!(error.to_string().contains(reason));
    assert!(
        !error
            .to_string()
            .contains("not supported by Durable Task Scheduler")
    );
}

#[test]
fn caller_cancellation_takes_precedence_without_replacing_the_wire_status() {
    for code in [Code::Cancelled, Code::Unknown, Code::DeadlineExceeded] {
        let error = ClientError::rpc(
            "operation",
            Status::new(code, "canceled"),
            Some(Code::Cancelled),
        );
        assert_error(&error, ClientError::Cancelled, code);
    }
}

// Encode google.rpc.Status.details with a google.rpc.ErrorInfo reason.
fn detailed(code: Code, message: &str, reason: &str) -> Status {
    let mut value = vec![0x0a];
    prost::encoding::encode_varint(reason.len() as u64, &mut value);
    value.extend_from_slice(reason.as_bytes());
    let info = prost_types::Any {
        type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
        value,
    };
    let mut bytes = vec![0x08, code as u8, 0x1a];
    info.encode_length_delimited(&mut bytes).unwrap();
    Status::with_details(code, message, bytes.into())
}

fn missing_hub() -> Status {
    detailed(Code::NotFound, "task hub not found", "TASK_HUB_NOT_FOUND")
}

#[test]
fn structured_reasons_distinguish_hub_and_completion_failures() {
    for (status, category) in [
        (missing_hub(), ClientError::TaskHubNotFound),
        (
            detailed(
                Code::FailedPrecondition,
                "orchestration has not yet completed",
                "NOT_COMPLETED",
            ),
            ClientError::NotCompleted,
        ),
        (
            detailed(Code::FailedPrecondition, "still running", "NOT_COMPLETED"),
            ClientError::NotCompleted,
        ),
    ] {
        let code = status.code();
        assert_error(&ClientError::rpc("operation", status, None), category, code);
    }
}

#[test]
fn wait_retries_server_long_polls_and_transient_errors_only() {
    for code in [
        Code::Cancelled,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Aborted,
        Code::Internal,
        Code::Unavailable,
        Code::Unknown,
    ] {
        assert!(
            retryable_wait_rpc_error(&Status::new(code, "transient")),
            "{code:?}"
        );
    }
    assert!(!retryable_wait_rpc_error(&Status::invalid_argument(
        "invalid"
    )));
    assert!(!retryable_wait_rpc_error(&Status::not_found(
        "missing instance"
    )));
}

#[derive(Clone)]
struct Sidecar {
    error: Option<Status>,
    deleted: i32,
    purges: mpsc::Sender<PurgeInstancesRequest>,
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
            macro_rules! unary {
                ($input:ty, $output:ty) => {{
                    let codec = tonic_prost::ProstCodec::<$output, $input>::new();
                    Grpc::new(codec).unary(service, request).await
                }};
            }
            Ok(match request.uri().path() {
                "/TaskHubSidecarService/QueryInstances" => {
                    unary!(QueryInstancesRequest, QueryInstancesResponse)
                }
                "/TaskHubSidecarService/ListInstanceIds" => {
                    unary!(ListInstanceIdsRequest, ListInstanceIdsResponse)
                }
                "/TaskHubSidecarService/PurgeInstances" => {
                    unary!(PurgeInstancesRequest, PurgeInstancesResponse)
                }
                "/TaskHubSidecarService/SuspendInstance" => unary!(SuspendRequest, SuspendResponse),
                "/TaskHubSidecarService/ResumeInstance" => unary!(ResumeRequest, ResumeResponse),
                _ => Status::unimplemented("unexpected RPC").into_http(),
            })
        })
    }
}

impl UnaryService<QueryInstancesRequest> for Sidecar {
    type Response = QueryInstancesResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<QueryInstancesRequest>) -> Self::Future {
        let error = self.error.clone();
        Box::pin(async move {
            if let Some(status) = error {
                return Err(status);
            }
            if !request
                .into_inner()
                .query
                .is_some_and(|q| q.max_instance_count == 10)
            {
                return Err(Status::invalid_argument("wrong query limit"));
            }
            Ok(Response::new(QueryInstancesResponse::default()))
        })
    }
}

impl UnaryService<ListInstanceIdsRequest> for Sidecar {
    type Response = ListInstanceIdsResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<ListInstanceIdsRequest>) -> Self::Future {
        Box::pin(async move {
            let request = request.into_inner();
            let page = match request.page_size {
                10 => ListInstanceIdsResponse::default(),
                2 if request.runtime_status == [OrchestrationStatus::Completed as i32]
                    && request.last_instance_key.as_deref() == Some("prev")
                    && request.completed_time_from
                        == Some(prost_types::Timestamp {
                            seconds: 1735689600,
                            nanos: 0,
                        }) =>
                {
                    ListInstanceIdsResponse {
                        instance_ids: vec!["a".into(), "b".into()],
                        last_instance_key: Some("b".into()),
                    }
                }
                1 if request
                    == (ListInstanceIdsRequest {
                        page_size: 1,
                        ..Default::default()
                    }) =>
                {
                    ListInstanceIdsResponse {
                        instance_ids: vec!["one".into()],
                        last_instance_key: Some("one".into()),
                    }
                }
                _ => return Err(Status::invalid_argument("wrong list filters")),
            };
            Ok(Response::new(page))
        })
    }
}

impl UnaryService<PurgeInstancesRequest> for Sidecar {
    type Response = PurgeInstancesResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<PurgeInstancesRequest>) -> Self::Future {
        let sent = self.purges.try_send(request.into_inner());
        let error = self.error.clone();
        let deleted_instance_count = self.deleted;
        Box::pin(async move {
            sent.map_err(|_| Status::internal("unexpected extra purge"))?;
            if let Some(status) = error {
                return Err(status);
            }
            Ok(Response::new(PurgeInstancesResponse {
                deleted_instance_count,
                ..Default::default()
            }))
        })
    }
}

struct Fixture {
    client: Client,
    purges: mpsc::Receiver<PurgeInstancesRequest>,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}

async fn fixture(error: Option<Status>, deleted: i32) -> Fixture {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = incoming.local_addr().unwrap().port();
    let (tx, purges) = mpsc::channel(1);
    let service = Sidecar {
        error,
        deleted,
        purges: tx,
    };
    let mut server = JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    let client = Client::emulator(port, "management-test").await.unwrap();
    Fixture {
        client,
        purges,
        _server: server,
    }
}

fn query() -> OrchestrationQuery {
    OrchestrationQuery {
        page_size: 10,
        ..Default::default()
    }
}

#[tokio::test]
async fn query_and_list_accept_empty_service_pages() {
    let mut f = fixture(None, 0).await;
    timeout(LIMIT, async {
        let page = f.client.query_instances(&query()).await.unwrap();
        assert!(page.orchestration_state.is_empty());
        let ids = f
            .client
            .list_instance_ids(&InstanceIdQuery {
                page_size: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(ids.instance_ids.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn query_and_purge_retain_the_same_durable_category_and_status() {
    for (status, category) in [
        (missing_hub(), ClientError::TaskHubNotFound),
        (
            Status::not_found("instance not found"),
            ClientError::InstanceNotFound,
        ),
        (
            Status::unimplemented("query is not implemented"),
            ClientError::FeatureNotSupported,
        ),
    ] {
        let code = status.code();
        let mut f = fixture(Some(status), 0).await;
        timeout(LIMIT, async {
            let error = f.client.query_instances(&query()).await.unwrap_err();
            assert_error(&error, category, code);
            let error = f
                .client
                .purge_orchestration_state("instance", None)
                .await
                .unwrap_err();
            assert_error(&error, category, code);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn single_purge_defaults_to_nonrecursive_and_honors_explicit_options() {
    let mut f = fixture(None, 1).await;
    for (option, expected) in [(None, false), (Some(true), true), (Some(false), false)] {
        timeout(
            LIMIT,
            f.client
                .purge_orchestration_state("completed-instance", option),
        )
        .await
        .unwrap()
        .unwrap();
        let req = f.purges.try_recv().unwrap();
        assert_eq!(
            req.request,
            Some(purge_instances_request::Request::InstanceId(
                "completed-instance".into()
            ))
        );
        assert_eq!(req.recursive, expected);
        assert!(req.is_orchestration);
    }
}

#[tokio::test]
async fn zero_deletions_report_a_missing_instance() {
    let mut f = fixture(None, 0).await;
    let error = timeout(
        LIMIT,
        f.client.purge_orchestration_state("missing-instance", None),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<ClientError>(),
        Some(&ClientError::InstanceNotFound)
    );
}

#[tokio::test]
async fn invalid_purge_options_preserve_the_cause_before_transport() {
    let mut f = fixture(None, 1).await;
    let cause = Arc::new(std::io::Error::other("invalid purge option"));
    let error = f
        .client
        .purge_orchestration_state_with("instance", |_| Err(Arc::clone(&cause).into()))
        .await
        .unwrap_err();
    assert!(error.is::<InvalidArgument>());
    assert!(
        error
            .chain()
            .filter_map(|e| e.downcast_ref::<Arc<std::io::Error>>())
            .any(|original| Arc::ptr_eq(original, &cause))
    );
    assert!(f.purges.is_empty());
}

macro_rules! control {
    ($request:ty, $response:ty, $prefix:literal, $reason:literal) => {
        impl UnaryService<$request> for Sidecar {
            type Response = $response;
            type Future = BoxFuture<Response<Self::Response>, Status>;

            fn call(&mut self, request: Request<$request>) -> Self::Future {
                let body = request.into_inner();
                Box::pin(async move {
                    match (body.instance_id.as_str(), body.reason.as_deref()) {
                        ($prefix, Some($reason)) | (concat!($prefix, "-silent"), None) => {
                            Ok(Response::new(Self::Response::default()))
                        }
                        _ => Err(Status::invalid_argument("incorrect instance or reason")),
                    }
                })
            }
        }
    };
}
control!(SuspendRequest, SuspendResponse, "suspended", "maintenance");
control!(
    ResumeRequest,
    ResumeResponse,
    "resumed",
    "maintenance complete"
);

#[tokio::test]
async fn management_preserves_absent_reasons_and_independent_pages() -> anyhow::Result<()> {
    let mut f = fixture(None, 0).await;
    timeout(LIMIT, async {
        f.client
            .suspend("suspended", Some("maintenance".into()))
            .await?;
        f.client.resume("resumed-silent", None).await?;
        f.client.suspend("suspended-silent", None).await?;
        f.client
            .resume("resumed", Some("maintenance complete".into()))
            .await?;
        let page = f
            .client
            .list_instance_ids(&InstanceIdQuery {
                runtime_status: vec![OrchestrationStatus::Completed],
                completed_time_from: Some(prost_types::Timestamp {
                    seconds: 1_735_689_600,
                    nanos: 0,
                }),
                page_size: 2,
                continuation_token: Some("prev".into()),
                ..Default::default()
            })
            .await?;
        assert_eq!(page.instance_ids, ["a", "b"]);
        assert_eq!(page.last_instance_key.as_deref(), Some("b"));
        let page = f
            .client
            .list_instance_ids(&InstanceIdQuery {
                page_size: 1,
                ..Default::default()
            })
            .await?;
        assert_eq!(page.instance_ids, ["one"]);
        assert_eq!(page.last_instance_key.as_deref(), Some("one"));
        Ok(())
    })
    .await?
}
