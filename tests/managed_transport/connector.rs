use durabletask::{
    connection_options::ConnectionOptions,
    managed_options::RpcRole,
    managed_transport::PreparedConnector,
    resource_id::{AsyncCredential, Mode},
};
use std::sync::Arc;

#[test]
fn provider_and_audience_are_pinned_before_channel_creation() -> anyhow::Result<()> {
    for mode in [
        Mode::DefaultAzure,
        Mode::Environment,
        Mode::InteractiveBrowser,
        Mode::WorkloadIdentity,
    ] {
        let mut options = ConnectionOptions::<()>::new("scheduler.example/", "hub", None);
        options.mode = Some(mode);
        options.identity.authority_host = "  https://Login.Example:8443/  ".into();
        options.resource_id = " api://Case/.DEFAULT/.default/// ".into();
        options.user_agent = "custom/1".into();
        options.limits.max_receive_bytes = 65536;
        options.limits.max_send_bytes = 65536;
        let mut observed = None;
        let connector =
            PreparedConnector::prepare(&options, RpcRole::Worker, Some("usgov"), |spec| {
                observed = Some(spec);
                Ok(())
            })?;
        let spec = observed.unwrap();
        assert_eq!(spec.mode, mode);
        assert_eq!(spec.identity.authority_host, "https://Login.Example:8443/");
        options.resource_id.clear();
        options.endpoint.clear();
        options.user_agent.clear();
        options.limits = Default::default();
        for _ in 0..2 {
            let scheduler = connector.scheduler(Arc::new(|| 0))?;
            assert_eq!(scheduler.endpoint(), "https://scheduler.example");
            assert_eq!(connector.scope(), "api://Case/.DEFAULT/.default");
            assert_eq!(connector.user_agent(), "custom/1");
            assert_eq!(connector.limits().max_receive_bytes, 65536);
            assert_eq!(connector.limits().max_send_bytes, 65536);
        }
    }
    Ok(())
}

#[tokio::test]
async fn anonymous_channels_retain_role_and_hub_across_recreation() -> anyhow::Result<()> {
    let mut options = ConnectionOptions::<AsyncCredential>::parse(
        "Endpoint=http://127.0.0.1:10001;TaskHub=original;Authentication=None",
        None,
    )?;
    options.resource_id.clear();
    for (role, explicit) in [
        (RpcRole::Worker, ""),
        (RpcRole::Worker, "one-worker"),
        (RpcRole::Client, "unused"),
    ] {
        options.worker_id = explicit.into();
        let connector = PreparedConnector::prepare(&options, role, Some("usDoDcentral"), |_| {
            panic!("anonymous")
        })?;
        assert_eq!(connector.scope(), "https://durabletask.azure.us/.default");
        let mut worker = None;
        for _ in 0..2 {
            let headers = connector.scheduler(Arc::new(|| 0))?.metadata().await?;
            assert_eq!(headers.get("taskhub").unwrap(), "original");
            assert!(!headers.contains_key("authorization"));
            if role == RpcRole::Client {
                assert!(!headers.contains_key("workerid"));
            } else {
                let id = headers.get("workerid").unwrap().to_str()?;
                assert!(!id.is_empty());
                if !explicit.is_empty() {
                    assert_eq!(id, explicit);
                }
                assert_eq!(worker.get_or_insert_with(|| id.to_owned()).as_str(), id);
            }
        }
    }
    Ok(())
}

#[test]
fn invalid_authority_fails_before_provider_selection() {
    let mut options = ConnectionOptions::<()>::new("scheduler.example", "hub", None);
    options.identity.authority_host = "https://login.example/tenant".into();
    assert!(
        PreparedConnector::prepare(&options, RpcRole::Client, None, |_| panic!(
            "invalid authority"
        ))
        .is_err()
    );
}

use durabletask::{
    managed_options::PythonPackage,
    resource_id::{Manager, SyncCredential, Token},
    wire::{
        GetInstanceRequest, GetInstanceResponse, OrchestrationState,
        task_hub_sidecar_service_client::TaskHubSidecarServiceClient,
    },
};
use std::{
    convert::Infallible,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    task::{Context, Poll},
};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, UnaryService},
};

// Observe the request after tonic has decoded the protobuf and HTTP metadata.
#[derive(Clone, Default)]
struct Reads(Arc<Mutex<Vec<Request<GetInstanceRequest>>>>);
impl UnaryService<GetInstanceRequest> for Reads {
    type Response = GetInstanceResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, request: Request<GetInstanceRequest>) -> Self::Future {
        let instance_id = request.get_ref().instance_id.clone();
        self.0.lock().unwrap().push(request);
        Box::pin(async move {
            Ok(Response::new(GetInstanceResponse {
                exists: true,
                orchestration_state: Some(OrchestrationState {
                    instance_id,
                    ..Default::default()
                }),
            }))
        })
    }
}
impl tonic::server::NamedService for Reads {
    const NAME: &'static str = "TaskHubSidecarService";
}
impl Service<http::Request<Body>> for Reads {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let reads = self.clone();
        Box::pin(async move {
            assert_eq!(request.uri().path(), "/TaskHubSidecarService/GetInstance");
            let codec = tonic_prost::ProstCodec::<GetInstanceResponse, GetInstanceRequest>::new();
            Ok(Grpc::new(codec).unary(reads, request).await)
        })
    }
}

fn read(id: &str) -> GetInstanceRequest {
    GetInstanceRequest {
        instance_id: id.into(),
        get_inputs_and_outputs: true,
    }
}

#[tokio::test]
async fn generated_client_acquires_once_on_first_read() -> anyhow::Result<()> {
    let calls = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&calls);
    let credential: SyncCredential = Arc::new(move |scope| {
        assert_eq!(scope, "https://durabletask.io/.default");
        let n = observed.fetch_add(1, SeqCst) + 1;
        Ok(Token {
            value: format!("synthetic-{n}"),
            expires_on: 7200,
        })
    });
    let options = ConnectionOptions::with_credential(
        "https://scheduler.example",
        "test-taskhub",
        None,
        credential,
    );
    let package = PythonPackage::new(|_: &str| None);
    let interceptor = package.interceptor(&options, RpcRole::Client, Arc::new(|| 100))?;
    let reads = Reads::default();
    let mut client = TaskHubSidecarServiceClient::with_interceptor(
        reads.clone(),
        interceptor.with_interceptors(vec![], vec![]),
    );
    assert_eq!(calls.load(SeqCst), 0);
    for id in ["first", "second"] {
        let state = client
            .get_instance(read(id))
            .await?
            .into_inner()
            .orchestration_state
            .unwrap();
        assert_eq!(state.instance_id, id);
        assert_eq!(calls.load(SeqCst), 1);
    }
    let received = reads.0.lock().unwrap();
    assert_eq!(received.len(), 2);
    for req in received.iter() {
        assert_eq!(
            req.metadata().get("authorization").unwrap(),
            "Bearer synthetic-1"
        );
        assert_eq!(req.metadata().get("taskhub").unwrap(), "test-taskhub");
    }
    Ok(())
}

#[tokio::test]
async fn valid_async_token_is_reused_until_refresh_window() -> anyhow::Result<()> {
    let calls = Arc::new(AtomicU64::new(0));
    let now = Arc::new(AtomicU64::new(0));
    let recorded = Arc::clone(&calls);
    let clock = Arc::clone(&now);
    let credential: AsyncCredential = Arc::new(move |_| {
        let n = recorded.fetch_add(1, SeqCst) + 1;
        Box::pin(async move {
            Ok(Token {
                value: format!("synthetic-{n}"),
                expires_on: n * 3600,
            })
        })
    });
    let manager = Manager::new(
        None,
        None,
        Some(credential),
        Arc::new(move || clock.load(SeqCst)),
    )?;
    let first = manager.token().await?.unwrap();
    now.store(2999, SeqCst);
    let second = manager.token().await?.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(first.value, "synthetic-1");
    assert_eq!(second.value, first.value);
    assert_eq!(second.expires_on, first.expires_on);
    now.store(3000, SeqCst);
    let refreshed = manager.token().await?.unwrap();
    assert_eq!(refreshed.value, "synthetic-2");
    assert_eq!(calls.load(SeqCst), 2);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn anonymous_read_combines_application_and_scheduler_headers_over_http2() -> anyhow::Result<()>
{
    use tonic::{
        codegen::tokio_stream::wrappers::UnixListenerStream,
        transport::{Endpoint, Server},
    };
    struct Socket(std::path::PathBuf);
    impl Drop for Socket {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let path = std::env::temp_dir().join(format!("dt-{}", uuid::Uuid::new_v4().simple()));
    let listener = tokio::net::UnixListener::bind(&path)?;
    let socket = Socket(path);
    let reads = Reads::default();
    let mut server = tokio::task::JoinSet::new();
    server.spawn(
        Server::builder()
            .add_service(reads.clone())
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let channel = Endpoint::from_shared(format!("unix:{}", socket.0.display()))?.connect_lazy();
    let package = PythonPackage::new(|name: &str| {
        (name == "durabletask-azuremanaged").then(|| "2.4.1".to_owned())
    });
    let mut options =
        ConnectionOptions::<SyncCredential>::new("scheduler.example", "test-taskhub", None);
    options.mode = Some(Mode::None);
    let scheduler = package.interceptor(&options, RpcRole::Client, Arc::new(|| 0))?;
    let chain = scheduler.with_interceptors(
        vec![Arc::new(|method| {
            assert_eq!(method, "GetInstance");
            Ok(("x-custom-header".parse()?, "abc".parse()?))
        })],
        vec![Arc::new(|_| panic!("stream interceptor on unary read"))],
    );
    let mut client = TaskHubSidecarServiceClient::with_interceptor(channel, chain);
    let state = client
        .get_instance(read("one"))
        .await?
        .into_inner()
        .orchestration_state
        .unwrap();
    assert_eq!(state.instance_id, "one");
    let received = reads.0.lock().unwrap();
    let [request] = received.as_slice() else {
        panic!("expected exactly one request")
    };
    let metadata = request.metadata();
    assert_eq!(metadata.get("taskhub").unwrap(), "test-taskhub");
    assert_eq!(metadata.get("x-custom-header").unwrap(), "abc");
    let agent = metadata.get("x-user-agent").unwrap();
    assert_eq!(agent, "durabletask-python/2.4.1");
    let transport_agent = metadata.get("user-agent").unwrap();
    assert!(!transport_agent.is_empty());
    assert_ne!(transport_agent, agent);
    assert!(!metadata.contains_key("workerid"));
    assert!(!metadata.contains_key("authorization"));
    Ok(())
}

#[tokio::test]
async fn protected_header_rejection_precedes_authentication_and_delivery() -> anyhow::Result<()> {
    let credential: SyncCredential = Arc::new(|_| panic!("rejected call reached the credential"));
    let options = ConnectionOptions::with_credential("scheduler.example", "hub", None, credential);
    let package = PythonPackage::new(|_: &str| None);
    let scheduler = package.interceptor(&options, RpcRole::Client, Arc::new(|| 0))?;
    let reads = Reads::default();
    let chain = scheduler.with_interceptors(
        vec![Arc::new(|_| {
            Ok(("x-user-agent".parse()?, "replacement".parse()?))
        })],
        vec![],
    );
    let mut client = TaskHubSidecarServiceClient::with_interceptor(reads.clone(), chain);
    let status = client.get_instance(read("forbidden")).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(reads.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn prepared_provider_refreshes_and_rebinds_without_changing_audience() -> anyhow::Result<()> {
    for role in [RpcRole::Worker, RpcRole::Client] {
        for (region, resource, want) in [
            (None, "", "https://durabletask.io"),
            (Some(""), "", "https://durabletask.io"),
            (Some("westus2"), "", "https://durabletask.io"),
            (Some("chinaeast2"), "", "https://durabletask.io"),
            (Some("notusgov"), "", "https://durabletask.io"),
            (Some("notusdod"), "", "https://durabletask.io"),
            (Some("usgovvirginia"), "", "https://durabletask.azure.us"),
            (Some("USGOVARIZONA"), "", "https://durabletask.azure.us"),
            (Some("UsGovTexas"), "", "https://durabletask.azure.us"),
            (Some("usdodcentral"), "", "https://durabletask.azure.us"),
            (Some("USDODEAST"), "", "https://durabletask.azure.us"),
            (Some("UsDodCentral"), "", "https://durabletask.azure.us"),
            (Some("usgov"), "", "https://durabletask.azure.us"),
            (Some("usdod"), "", "https://durabletask.azure.us"),
            (Some(" usgovvirginia"), "", "https://durabletask.io"),
            (
                Some("usgovvirginia"),
                "https://durabletask.io",
                "https://durabletask.io",
            ),
            (
                Some("usdodcentral"),
                "https://durabletask.io",
                "https://durabletask.io",
            ),
            (
                Some("westus2"),
                "https://durabletask.azure.us",
                "https://durabletask.azure.us",
            ),
            (
                Some("chinaeast2"),
                "https://Custom.Example/Resource",
                "https://Custom.Example/Resource",
            ),
            (
                None,
                "https://durabletask.azure.us/",
                "https://durabletask.azure.us",
            ),
            (
                None,
                "https://durabletask.azure.us/.default",
                "https://durabletask.azure.us",
            ),
            (
                None,
                "https://durabletask.azure.us//.DEFAULT//",
                "https://durabletask.azure.us",
            ),
            (
                None,
                " \t\nhttps://durabletask.azure.us/.default/ \r\n",
                "https://durabletask.azure.us",
            ),
            (
                Some("usgovvirginia"),
                "api://CustomAudience/resource/.DEFAULT/",
                "api://CustomAudience/resource",
            ),
            (
                None,
                "api://custom/.default/.default",
                "api://custom/.default",
            ),
            (
                None,
                "api://custom/.DEFAULT//.default/",
                "api://custom/.DEFAULT",
            ),
            (
                None,
                "api://Custom/resource=value",
                "api://Custom/resource=value",
            ),
        ] {
            let scopes = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&scopes);
            let provider: AsyncCredential = Arc::new(move |scope| {
                let mut calls = seen.lock().unwrap();
                calls.push(scope);
                let n = calls.len();
                Box::pin(async move {
                    Ok(Token {
                        value: format!("synthetic-{n}"),
                        expires_on: n as u64 * 3600,
                    })
                })
            });
            let mut options =
                ConnectionOptions::with_credential("https://127.0.0.1", "hub", None, provider);
            options.resource_id = resource.into();
            let prepared = PreparedConnector::prepare(&options, role, region, |_| {
                panic!("explicit provider")
            })?;
            options.resource_id = "api://changed".into();
            options.credential = None;
            options.worker_id = "changed".into();
            assert!(scopes.lock().unwrap().is_empty());
            let now = Arc::new(AtomicU64::new(0));
            let clock = Arc::clone(&now);
            let clock: durabletask::resource_id::Clock = Arc::new(move || clock.load(SeqCst));
            let reads = Reads::default();
            let mut worker = None;
            for generation in 0..2 {
                let scheduler = prepared.scheduler(clock.clone())?;
                let mut client = TaskHubSidecarServiceClient::new(reads.clone());
                for _ in 0..2 {
                    let mut request = Request::new(read("case"));
                    *request.metadata_mut() = scheduler.metadata().await?;
                    client.get_instance(request).await?;
                }
                if generation == 0 {
                    now.store(3601, SeqCst);
                    let mut request = Request::new(read("refresh"));
                    *request.metadata_mut() = scheduler.metadata().await?;
                    client.get_instance(request).await?;
                }
            }
            let received = reads.0.lock().unwrap();
            assert_eq!(received.len(), 5);
            for (request, n) in received.iter().zip([1, 1, 2, 3, 3]) {
                let metadata = request.metadata();
                assert_eq!(
                    metadata.get("authorization").unwrap().to_str()?,
                    format!("Bearer synthetic-{n}")
                );
                assert_eq!(metadata.get("taskhub").unwrap(), "hub");
                if role == RpcRole::Worker {
                    let id = metadata.get("workerid").unwrap().to_str()?;
                    assert!(!id.is_empty());
                    assert_eq!(worker.get_or_insert_with(|| id.to_owned()).as_str(), id);
                } else {
                    assert!(!metadata.contains_key("workerid"));
                }
            }
            assert_eq!(*scopes.lock().unwrap(), vec![format!("{want}/.default"); 3]);
            assert!(options.identity.authority_host.is_empty());
            assert_eq!(options.endpoint, "https://127.0.0.1");
        }
    }
    Ok(())
}

use super::tls_fixture;
mod local_worker {
    use super::*;
    use durabletask::{
        Workflow,
        managed_transport::{ManagedTransport, StartDefaults, TransportOptions, listener::Outcome},
        resilience::ClientPolicy,
        wire::{
            ActivityRequest, ActivityResponse, CompleteTaskResponse, GetWorkItemsRequest,
            OrchestrationInstance, RaiseEventRequest, RaiseEventResponse, WorkItem,
            work_item::Request as Item,
        },
        worker_options::{Registry, WorkerOptions},
    };
    use serde_json::{Value, json};
    use std::pin::Pin;
    use tokio::sync::mpsc;
    use tonic::{
        Code,
        codegen::tokio_stream::wrappers::ReceiverStream,
        server::ServerStreamingService,
        transport::{
            Certificate, Server, ServerTlsConfig,
            server::{TcpIncoming, TlsConnectInfo},
        },
    };
    struct Echo;
    impl Workflow for Echo {
        const NAME: &'static str = "run";
        const VERSION: &'static str = "";
        const ACTIVITIES: &'static [&'static str] = &["echo"];
        fn run(&self, _: &mut durabletask::Context<'_>, _: Value) -> anyhow::Result<Value> {
            unreachable!()
        }
        fn activity(
            &self,
            instance: &str,
            task: i32,
            name: &str,
            input: Value,
        ) -> anyhow::Result<Value> {
            assert_eq!((instance, name), ("instance", "echo"));
            assert_eq!(input, json!(task));
            Ok(json!("done"))
        }
    }

    type SendWork = mpsc::Sender<Result<WorkItem, Status>>;
    #[derive(Default)]
    struct Log {
        cookie_retries: bool,
        calls: Vec<(String, usize, http::HeaderMap)>,
        replies: Vec<ActivityResponse>,
        stream: Option<SendWork>,
        hold_completion: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }
    #[derive(Clone, Default)]
    struct Hub(Arc<Mutex<Log>>);
    impl tonic::server::NamedService for Hub {
        const NAME: &'static str = "TaskHubSidecarService";
    }
    impl Service<http::Request<Body>> for Hub {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, req: http::Request<Body>) -> Self::Future {
            let method = req.uri().path().rsplit('/').next().unwrap().to_owned();
            let peer = req
                .extensions()
                .get::<TlsConnectInfo<PeerId>>()
                .unwrap()
                .get_ref()
                .0;
            self.0
                .lock()
                .unwrap()
                .calls
                .push((method.clone(), peer, req.headers().clone()));
            let hub = self.clone();
            let cookie_attempt = {
                let log = self.0.lock().unwrap();
                log.cookie_retries.then_some(log.replies.len())
            };
            Box::pin(async move {
                macro_rules! rpc {
                    ($kind:ident,$in:ty,$out:ty) => {
                        Grpc::new(tonic_prost::ProstCodec::<$out, $in>::new())
                            .$kind(hub, req)
                            .await
                    };
                }
                let mut reply = match method.as_str() {
                    "Hello" => rpc!(unary, (), ()),
                    "GetWorkItems" => rpc!(server_streaming, GetWorkItemsRequest, WorkItem),
                    "CompleteActivityTask" => rpc!(unary, ActivityResponse, CompleteTaskResponse),
                    "GetInstance" => rpc!(unary, GetInstanceRequest, GetInstanceResponse),
                    "RaiseEvent" => rpc!(unary, RaiseEventRequest, RaiseEventResponse),
                    _ => Status::unimplemented("unexpected RPC").into_http(),
                };
                if let Some(attempt) = cookie_attempt {
                    let cookie = match method.as_str() {
                        "Hello" => format!("route=hello{attempt}"),
                        "GetWorkItems" => "intake=received".to_owned(),
                        "CompleteActivityTask" if attempt % 3 != 2 => {
                            reply = Status::unavailable("retry completion").into_http();
                            format!("route=retry{attempt}")
                        }
                        _ => return Ok(reply),
                    };
                    reply.headers_mut().append(
                        "set-cookie",
                        format!("{cookie}; Secure; Path=/").parse().unwrap(),
                    );
                }
                Ok(reply)
            })
        }
    }
    impl UnaryService<()> for Hub {
        type Response = ();
        type Future = BoxFuture<Response<()>, Status>;
        fn call(&mut self, _: Request<()>) -> Self::Future {
            Box::pin(async { Ok(Response::new(())) })
        }
    }
    impl UnaryService<GetInstanceRequest> for Hub {
        type Response = GetInstanceResponse;
        type Future = BoxFuture<Response<Self::Response>, Status>;
        fn call(&mut self, request: Request<GetInstanceRequest>) -> Self::Future {
            let instance_id = request.into_inner().instance_id;
            Box::pin(async move {
                let output = (instance_id == "large").then(|| "x".repeat(70 * 1024));
                Ok(Response::new(GetInstanceResponse {
                    exists: true,
                    orchestration_state: Some(OrchestrationState {
                        instance_id,
                        output,
                        ..Default::default()
                    }),
                }))
            })
        }
    }
    impl UnaryService<RaiseEventRequest> for Hub {
        type Response = RaiseEventResponse;
        type Future = BoxFuture<Response<RaiseEventResponse>, Status>;
        fn call(&mut self, _: Request<RaiseEventRequest>) -> Self::Future {
            Box::pin(async { Err(Status::unavailable("retire management channel")) })
        }
    }
    impl UnaryService<ActivityResponse> for Hub {
        type Response = CompleteTaskResponse;
        type Future = BoxFuture<Response<CompleteTaskResponse>, Status>;
        fn call(&mut self, request: Request<ActivityResponse>) -> Self::Future {
            let mut log = self.0.lock().unwrap();
            log.replies.push(request.into_inner());
            let hold = log.hold_completion.take();
            Box::pin(async move {
                if let Some((started, release)) = hold {
                    started.notify_one();
                    release.notified().await;
                    return Err(Status::unavailable("retry settlement"));
                }
                Ok(Response::new(Default::default()))
            })
        }
    }
    impl ServerStreamingService<GetWorkItemsRequest> for Hub {
        type Response = WorkItem;
        type ResponseStream = ReceiverStream<Result<WorkItem, Status>>;
        type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
        fn call(&mut self, request: Request<GetWorkItemsRequest>) -> Self::Future {
            let subscription = request.into_inner();
            assert_eq!(subscription.max_concurrent_activity_work_items, 1000);
            assert_eq!(subscription.max_concurrent_orchestration_work_items, 1000);
            let (tx, rx) = mpsc::channel(7);
            let count = if self.0.lock().unwrap().cookie_retries {
                1
            } else {
                6
            };
            for task_id in 0..count {
                tx.try_send(Ok(WorkItem {
                    completion_token: format!("lease-{task_id}"),
                    request: Some(Item::ActivityRequest(ActivityRequest {
                        name: "echo".into(),
                        task_id,
                        input: Some(format!("converter:{task_id}")),
                        orchestration_instance: Some(OrchestrationInstance {
                            instance_id: "instance".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                }))
                .unwrap();
            }
            self.0.lock().unwrap().stream = Some(tx);
            Box::pin(async move { Ok(Response::new(ReceiverStream::new(rx))) })
        }
    }
    #[derive(Clone, Debug)]
    struct PeerId(usize);
    struct Peer(tokio::net::TcpStream, usize, mpsc::UnboundedSender<usize>);
    impl Drop for Peer {
        fn drop(&mut self) {
            let _ = self.2.send(self.1);
        }
    }
    impl tonic::transport::server::Connected for Peer {
        type ConnectInfo = PeerId;
        fn connect_info(&self) -> PeerId {
            PeerId(self.1)
        }
    }
    impl tokio::io::AsyncRead for Peer {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }
    impl tokio::io::AsyncWrite for Peer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }
    struct Socket {
        endpoint: String,
        root: Certificate,
        scopes: Arc<Mutex<Vec<String>>>,
        now: Arc<AtomicU64>,
        closed: mpsc::UnboundedReceiver<usize>,
        _server: tokio::task::JoinSet<Result<(), tonic::transport::Error>>,
    }
    const LOOPBACK: [u8; 4] = [127, 0, 0, 1];
    fn serve(san: [u8; 4]) -> anyhow::Result<(Socket, Hub)> {
        use tonic::codegen::tokio_stream::StreamExt;
        let listener = TcpIncoming::bind((LOOPBACK, 0).into())?;
        let endpoint = format!("https://{}", listener.local_addr()?);
        let (identity, root) = super::tls_fixture::loopback_identity(san)?;
        let hub = Hub::default();
        let mut servers = tokio::task::JoinSet::new();
        let (tx, closed) = mpsc::unbounded_channel();
        let mut id = 0;
        let incoming = listener.map(move |result| {
            id += 1;
            result.map(|stream| Peer(stream, id, tx.clone()))
        });
        servers.spawn(
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))?
                .add_service(hub.clone())
                .serve_with_incoming(incoming),
        );
        Ok((
            Socket {
                endpoint,
                root,
                scopes: Arc::default(),
                now: Arc::default(),
                closed,
                _server: servers,
            },
            hub,
        ))
    }
    fn options(socket: &Socket) -> ConnectionOptions<AsyncCredential> {
        let observed = socket.scopes.clone();
        let clock = socket.now.clone();
        let credential: AsyncCredential = Arc::new(move |scope| {
            let mut calls = observed.lock().unwrap();
            calls.push(scope);
            let n = calls.len();
            let expires_on = clock.load(SeqCst) + 3600;
            Box::pin(async move {
                Ok(Token {
                    value: format!("synthetic-{n}"),
                    expires_on,
                })
            })
        });
        let mut options =
            ConnectionOptions::with_credential(&socket.endpoint, "test-hub", None, credential);
        options.resource_id = "api://completion-test/.DEFAULT/".into();
        options.worker_id = "one-worker".into();
        options.user_agent = "completion-test-agent".into();
        options.limits.max_send_bytes = 65536;
        options.limits.max_receive_bytes = 65536;
        options.limits.recovery = ClientPolicy::new(1, 0.).unwrap();
        options
    }
    fn settings() -> TransportOptions {
        TransportOptions {
            unary: vec![Some(Arc::new(|_| {
                Ok(("x-unary".parse()?, "preserved".parse()?))
            }))],
            stream: vec![Some(Arc::new(|_| {
                Ok(("x-stream".parse()?, "preserved".parse()?))
            }))],
            scheduler: StartDefaults {
                converter: Some(Arc::new(super::super::Prefix)),
                ..Default::default()
            },
            ..Default::default()
        }
    }
    fn subscription() -> durabletask::worker_options::WorkerSubscription {
        WorkerOptions {
            activities: 1000,
            orchestrations: 1000,
            ..Default::default()
        }
        .prepare(Registry {
            activities: &[("echo", "")],
            ..Default::default()
        })
        .unwrap()
    }
    async fn open(socket: &Socket, role: RpcRole) -> anyhow::Result<ManagedTransport> {
        let mut opts = options(socket);
        let count = socket.scopes.lock().unwrap().len();
        let prepared =
            PreparedConnector::prepare(&opts, role, None, |_| panic!("explicit credential"))?;
        opts.resource_id = "api://changed".into();
        opts.credential = None;
        assert_eq!(socket.scopes.lock().unwrap().len(), count);
        opts.worker_id.clear();
        opts.user_agent.clear();
        opts.limits.max_send_bytes *= 2;
        let clock = socket.now.clone();
        prepared
            .open_with_root(
                socket.root.clone(),
                Arc::new(move || clock.load(SeqCst)),
                settings(),
            )
            .await
    }
    #[tokio::test]
    async fn worker_routes_follow_completion_retries_and_automatic_reconnect() -> anyhow::Result<()>
    {
        let (socket, hub) = serve(LOOPBACK)?;
        hub.0.lock().unwrap().cookie_retries = true;
        let worker = open(&socket, RpcRole::Worker).await?;
        let mut listener = worker.listen(subscription(), None).await?;
        let mut peers = std::collections::HashSet::new();
        for start in [0, 3] {
            if start != 0 {
                assert_eq!(listener.step(&Echo).await?, Outcome::Reconnected);
            }
            assert_eq!(listener.step(&Echo).await?, Outcome::Completed);
            let mut log = hub.0.lock().unwrap();
            let calls = std::mem::take(&mut log.calls);
            assert_eq!(calls.len(), 5);
            assert_eq!(calls[0].0, "Hello");
            assert_eq!(calls[1].0, "GetWorkItems");
            assert_eq!(calls[0].1, calls[1].1);
            assert!(peers.insert(calls[0].1));
            let cookies = |idx: usize| {
                calls[idx]
                    .2
                    .get_all("cookie")
                    .iter()
                    .flat_map(|v| v.to_str().unwrap().split(';'))
                    .map(str::trim)
                    .collect::<Vec<_>>()
            };
            if start == 0 {
                assert!(cookies(0).is_empty());
            } else {
                assert!(cookies(0).contains(&"route=retry1"));
            }
            let first = format!("route=hello{start}");
            assert!(cookies(1).contains(&first.as_str()));
            for (i, route) in [
                first,
                format!("route=retry{start}"),
                format!("route=retry{}", start + 1),
            ]
            .iter()
            .enumerate()
            {
                let (method, peer, fields) = &calls[i + 2];
                assert_eq!(method, "CompleteActivityTask");
                assert!(peers.insert(*peer));
                assert_eq!(fields["workerid"], "one-worker");
                assert!(
                    fields["authorization"]
                        .to_str()?
                        .starts_with("Bearer synthetic-")
                );
                let values = cookies(i + 2);
                assert_eq!(values.len(), 2);
                assert!(values.contains(&route.as_str()), "{values:?}");
                assert!(values.contains(&"intake=received"));
            }
            assert_eq!(log.replies.len(), start + 3);
            assert!(log.replies.iter().all(|r| r.completion_token == "lease-0"));
            if start == 0 {
                log.stream
                    .take()
                    .unwrap()
                    .try_send(Err(Status::unavailable("disconnect")))
                    .unwrap();
            }
        }
        worker.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn connection_string_authenticates_a_tls_read() -> anyhow::Result<()> {
        let (socket, hub) = serve(LOOPBACK)?;
        let opts = ConnectionOptions::<AsyncCredential>::parse(
            &format!(
                "Endpoint={};TaskHub=test-hub;Authentication=DefaultAzure",
                socket.endpoint
            ),
            None,
        )?;
        let prepared = PreparedConnector::prepare(&opts, RpcRole::Client, None, |spec| {
            assert_eq!(spec.mode, Mode::DefaultAzure);
            Ok(options(&socket).credential.unwrap())
        })?;
        let client = prepared
            .open_with_root(socket.root.clone(), Arc::new(|| 0), settings())
            .await?;
        assert_eq!(
            client.fetch("authenticated", false).await?.instance_id,
            "authenticated"
        );
        let log = hub.0.lock().unwrap();
        assert_eq!(log.calls.len(), 2);
        for (_, _, headers) in &log.calls {
            assert_eq!(headers["authorization"], "Bearer synthetic-1");
            assert_eq!(headers["taskhub"], "test-hub");
        }
        Ok(())
    }

    #[tokio::test]
    async fn owned_worker_rotates_and_retires_three_completion_connections() -> anyhow::Result<()> {
        let (mut socket, hub) = serve(LOOPBACK)?;
        let worker = open(&socket, RpcRole::Worker).await?;
        let mut listener = worker.listen(subscription(), None).await?;
        let mut connections = std::collections::HashSet::new();
        for generation in 0..2 {
            let old = worker.channel();
            assert_eq!(worker.send_limit().unwrap().get(), 65536);
            for _ in 0..6 {
                assert_eq!(listener.step(&Echo).await?, Outcome::Completed);
            }
            {
                let mut log = hub.0.lock().unwrap();
                let calls = std::mem::take(&mut log.calls);
                assert_eq!(calls.len(), 8);
                assert_eq!(calls[0].0, "Hello");
                assert_eq!(calls[1].0, "GetWorkItems");
                assert_eq!(calls[0].1, calls[1].1);
                let peers = calls[2..].iter().map(|c| c.1).collect::<Vec<_>>();
                assert_eq!(peers[..3], peers[3..]);
                let mut tokens = std::collections::HashMap::new();
                for (method, peer, headers) in &calls {
                    let token = headers["authorization"].to_str()?;
                    assert!(token.starts_with("Bearer synthetic-"));
                    assert_eq!(*tokens.entry(*peer).or_insert(token), token);
                    assert_eq!(headers["taskhub"], "test-hub");
                    assert_eq!(headers["workerid"], "one-worker");
                    assert_eq!(headers["x-user-agent"], "completion-test-agent");
                    assert_eq!(
                        headers[if method == "GetWorkItems" {
                            "x-stream"
                        } else {
                            "x-unary"
                        }],
                        "preserved"
                    );
                    connections.insert(*peer);
                }
                assert_eq!(
                    tokens
                        .values()
                        .collect::<std::collections::HashSet<_>>()
                        .len(),
                    4
                );
                assert_eq!(connections.len(), 4 * (generation + 1));
                assert_eq!(
                    *socket.scopes.lock().unwrap(),
                    vec!["api://completion-test/.default"; 4 * (generation + 1)]
                );
                assert_eq!(log.replies.len(), 6);
                for (i, reply) in log.replies.drain(..).enumerate() {
                    assert_eq!(reply.task_id, i as i32);
                    assert_eq!(reply.completion_token, format!("lease-{i}"));
                    assert_eq!(reply.result.as_deref(), Some("converter:\"done\""));
                }
                if generation == 0 {
                    log.stream
                        .take()
                        .unwrap()
                        .try_send(Err(Status::unavailable("disconnect")))
                        .unwrap();
                }
            }
            if generation == 0 {
                assert_eq!(listener.step(&Echo).await?, Outcome::Reconnected);
            } else {
                worker.close().await;
                assert!(!listener.running());
            }
            assert!(old.upgrade().is_none());
        }
        let mut retired = std::collections::HashSet::new();
        for _ in 0..8 {
            let id = tokio::time::timeout(std::time::Duration::from_secs(10), socket.closed.recv())
                .await?
                .expect("scheduler stopped");
            assert!(retired.insert(id));
        }
        assert_eq!(retired, connections);
        Ok(())
    }
    #[tokio::test]
    async fn borrowed_retry_follows_replacement_and_close_blocks_settlement() -> anyhow::Result<()>
    {
        let (socket, hub) = serve(LOOPBACK)?;
        let owner = open(&socket, RpcRole::Client).await?;
        let completion = open(&socket, RpcRole::Client).await?;
        let mut listener = owner
            .listen(subscription(), Some(completion.clone()))
            .await?;
        let old = completion.channel();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        hub.0.lock().unwrap().hold_completion = Some((started.clone(), release.clone()));
        let replace = async {
            started.notified().await;
            let error = completion
                .raise_event("case", "replace", None)
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<Status>().unwrap().code(),
                Code::Unavailable
            );
            assert!(!old.ptr_eq(&completion.channel()));
            assert!(old.upgrade().is_some());
            release.notify_one();
        };
        let (settled, ()) = tokio::join!(listener.step(&Echo), replace);
        assert_eq!(settled?, Outcome::Completed);
        assert!(old.upgrade().is_none());
        assert_eq!(listener.step(&Echo).await?, Outcome::Completed);
        let current = completion.channel();
        completion.close().await;
        assert!(current.upgrade().is_none());
        assert!(listener.step(&Echo).await.is_err());
        assert!(!listener.running());
        let log = hub.0.lock().unwrap();
        let peers = log
            .calls
            .iter()
            .filter(|c| c.0.starts_with("Complete") || c.0.starts_with("Abandon"))
            .map(|c| c.1)
            .collect::<Vec<_>>();
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[0], log.calls[1].1);
        assert_ne!(peers[1], peers[0]);
        assert_ne!(peers[1], log.calls[0].1);
        assert_eq!(peers[2], peers[1]);
        assert_eq!(log.replies[0], log.replies[1]);
        assert_eq!(log.replies[2].completion_token, "lease-1");
        Ok(())
    }

    #[tokio::test]
    async fn borrowed_listener_pins_completion_and_adopts_replaced_intake() -> anyhow::Result<()> {
        let (socket, hub) = serve(LOOPBACK)?;
        let (other, _) = serve(LOOPBACK)?;
        let owner = open(&socket, RpcRole::Client).await?;
        let completion = open(&socket, RpcRole::Client).await?;
        let wrong = open(&other, RpcRole::Client).await?;
        assert!(owner.listen(subscription(), Some(wrong)).await.is_err());
        let mut listener = owner
            .listen(subscription(), Some(completion.clone()))
            .await?;
        let old = owner.channel();
        let borrowed = completion.channel();
        let err = owner
            .raise_event("case", "recreate", None)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<Status>().unwrap().code(),
            Code::Unavailable
        );
        assert!(!old.ptr_eq(&owner.channel()));
        assert!(old.upgrade().is_some());
        for _ in 0..6 {
            assert_eq!(listener.step(&Echo).await?, Outcome::Completed);
        }
        hub.0
            .lock()
            .unwrap()
            .stream
            .take()
            .unwrap()
            .try_send(Err(Status::unavailable("disconnect")))
            .unwrap();
        assert_eq!(listener.step(&Echo).await?, Outcome::Reconnected);
        assert!(old.upgrade().is_none());
        assert_eq!(listener.step(&Echo).await?, Outcome::Completed);
        owner.close().await;
        assert!(borrowed.ptr_eq(&completion.channel()));
        completion.close().await;
        assert!(borrowed.upgrade().is_none());
        let log = hub.0.lock().unwrap();
        let peers = |name: &str| {
            log.calls
                .iter()
                .filter(|c| c.0 == name)
                .map(|c| c.1)
                .collect::<Vec<_>>()
        };
        let intake = peers("GetWorkItems");
        assert_eq!(intake.len(), 2);
        assert_ne!(intake[0], intake[1]);
        assert_eq!(
            peers("Hello"),
            [intake[0], log.calls[1].1, intake[0], intake[1]]
        );
        assert_eq!(peers("CompleteActivityTask"), vec![log.calls[1].1; 7]);
        assert!(log.calls.iter().all(|c| !c.2.contains_key("workerid")));
        assert_eq!(
            *socket.scopes.lock().unwrap(),
            vec!["api://completion-test/.default"; 3]
        );
        for (_, peer, headers) in &log.calls {
            let expected = if *peer == intake[0] {
                1
            } else if *peer == intake[1] {
                3
            } else {
                2
            };
            assert_eq!(
                headers["authorization"].to_str()?,
                format!("Bearer synthetic-{expected}")
            );
        }
        Ok(())
    }
    #[tokio::test]
    async fn rejected_root_or_ip_never_reaches_credentials_or_hello() -> anyhow::Result<()> {
        for san in [LOOPBACK, [127, 0, 0, 2]] {
            let (mut socket, hub) = serve(san)?;
            if san == LOOPBACK {
                socket.root = super::tls_fixture::loopback_identity(LOOPBACK)?.1;
            }
            assert!(open(&socket, RpcRole::Worker).await.is_err());
            assert!(socket.scopes.lock().unwrap().is_empty());
            assert!(hub.0.lock().unwrap().calls.is_empty());
        }
        let (socket, hub) = serve(LOOPBACK)?;
        let options = ConnectionOptions::<AsyncCredential>::parse(
            &format!(
                "Endpoint={};TaskHub=hub;Authentication=None",
                socket.endpoint.replacen("https://", "http://", 1)
            ),
            None,
        )?;
        let connector =
            PreparedConnector::prepare(&options, RpcRole::Client, None, |_| unreachable!())?;
        let error = connector
            .open_with_root(socket.root, Arc::new(|| 0), settings())
            .await
            .err()
            .unwrap();
        assert!(error.downcast_ref::<tonic::transport::Error>().is_none());
        assert!(hub.0.lock().unwrap().calls.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn client_refresh_and_replacement_retain_government_scope_and_limits()
    -> anyhow::Result<()> {
        let (socket, hub) = serve(LOOPBACK)?;
        let mut opts = options(&socket);
        opts.resource_id.clear();
        let prepared = PreparedConnector::prepare(
            &opts,
            RpcRole::Client,
            Some("UsGovTexas"),
            |_| unreachable!(),
        )?;
        opts.resource_id = "api://changed".into();
        let now = socket.now.clone();
        let client = prepared
            .open_with_root(
                socket.root.clone(),
                Arc::new(move || now.load(SeqCst)),
                settings(),
            )
            .await?;
        assert_eq!(socket.scopes.lock().unwrap().len(), 1);
        let initial = client.channel();
        socket.now.store(3601, SeqCst);
        assert_eq!(client.fetch("before", false).await?.instance_id, "before");
        assert!(initial.ptr_eq(&client.channel()));
        let failure = client
            .raise_event("before", "replace", None)
            .await
            .unwrap_err();
        assert_eq!(
            failure.downcast_ref::<Status>().unwrap().code(),
            Code::Unavailable
        );
        assert!(initial.upgrade().is_none());
        assert_eq!(client.fetch("after", false).await?.instance_id, "after");
        let large = client.fetch("large", true).await.unwrap_err();
        assert_eq!(
            large.downcast_ref::<Status>().unwrap().code(),
            Code::ResourceExhausted
        );
        let large = client
            .raise_event("after", "large", Some(json!("x".repeat(70 * 1024))))
            .await
            .unwrap_err();
        assert_eq!(
            large.downcast_ref::<Status>().unwrap().code(),
            Code::ResourceExhausted
        );
        client.close().await;
        assert_eq!(
            *socket.scopes.lock().unwrap(),
            vec!["https://durabletask.azure.us/.default"; 3]
        );
        let log = hub.0.lock().unwrap();
        assert_eq!(log.calls.len(), 5);
        assert_eq!(log.calls[0].1, log.calls[2].1);
        assert_ne!(log.calls[2].1, log.calls[3].1);
        for ((_, _, headers), n) in log.calls.iter().zip([1, 2, 2, 3, 3]) {
            assert_eq!(
                headers["authorization"].to_str()?,
                format!("Bearer synthetic-{n}")
            );
            assert!(!headers.contains_key("workerid"));
        }
        Ok(())
    }
}
