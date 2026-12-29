//! Observe the HTTP/2 authority and metadata after tonic has encoded each attempt.
use super::super::*;
use super::{cookies, expected};
use durabletask::{
    managed_transport::{PreparedConnector, TransportOptions},
    resource_id::Token,
};
use tonic::{
    metadata::MetadataMap,
    transport::{
        Certificate, ServerTlsConfig,
        server::{TcpConnectInfo, TlsConnectInfo},
    },
};

#[derive(Clone, Default)]
struct Scheduler {
    sidecar: Sidecar,
    seen: Arc<Mutex<Vec<(http::Uri, MetadataMap)>>>,
}

impl NamedService for Scheduler {
    const NAME: &'static str = Sidecar::NAME;
}
impl Service<http::Request<Body>> for Scheduler {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::poll_ready(&mut self.sidecar, cx)
    }
    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let peer = request
            .extensions()
            .get::<TlsConnectInfo<TcpConnectInfo>>()
            .unwrap()
            .get_ref()
            .clone();
        request.extensions_mut().insert(peer);
        self.seen.lock().unwrap().push((
            request.uri().clone(),
            MetadataMap::from_headers(request.headers().clone()),
        ));
        let hello = request.uri().path() == super::HELLO;
        let result = Service::call(&mut self.sidecar, request);
        Box::pin(async move {
            let mut reply = result.await?;
            if hello {
                reply
                    .headers_mut()
                    .append("set-cookie", "route=hello; Secure; Path=/".parse().unwrap());
                reply.headers_mut().append(
                    "set-cookie",
                    "client=first; Secure; Path=/".parse().unwrap(),
                );
            } else if reply
                .headers()
                .get("grpc-status")
                .is_some_and(|value| value == "14")
            {
                reply.headers_mut().append(
                    "set-cookie",
                    "client=retry; Secure; Path=/".parse().unwrap(),
                );
            } else {
                reply.headers_mut().append(
                    "set-cookie",
                    "route=updated; Secure; Path=/".parse().unwrap(),
                );
            }
            Ok(reply)
        })
    }
}

struct Fixture {
    scheduler: Scheduler,
    authority: String,
    root: Certificate,
    _server: JoinSet<Result<(), tonic::transport::Error>>,
}
impl Fixture {
    fn serve(san: [u8; 4]) -> anyhow::Result<Self> {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
        let authority = incoming.local_addr()?.to_string();
        let (identity, root) = super::tls_fixture::loopback_identity(san)?;
        let scheduler = Scheduler::default();
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))?
                .add_service(scheduler.clone())
                .serve_with_incoming(incoming),
        );
        Ok(Self {
            scheduler,
            authority,
            root,
            _server: server,
        })
    }
    async fn client(&self) -> anyhow::Result<ManagedTransport> {
        let credential: AsyncCredential = Arc::new(|_| {
            Box::pin(async {
                Ok(Token {
                    value: "synthetic".into(),
                    expires_on: 3600,
                })
            })
        });
        let options = Options::with_credential(
            &format!("https://{}", self.authority),
            "cookie-test",
            None,
            credential,
        );
        let connector =
            PreparedConnector::prepare(&options, RpcRole::Client, None, |_| unreachable!())?;
        connector
            .open_with_root(
                self.root.clone(),
                Arc::new(|| 0),
                TransportOptions {
                    unary: vec![Some(Arc::new(|_| {
                        Ok(("x-tag".parse()?, "preserved".parse()?))
                    }))],
                    ..Default::default()
                },
            )
            .await
    }
}

#[tokio::test]
async fn retry_refreshes_credentials_and_keeps_response_cookies() -> anyhow::Result<()> {
    let f = Fixture::serve([127, 0, 0, 1])?;
    let client = f.client().await?;
    f.scheduler.sidecar.script.lock().unwrap().read_failures = 1;
    let mut calls = 0;
    client
        .read_with_cookie(InstanceRead::Get, Default::default(), || {
            calls += 1;
            Ok(format!("route=credential{calls}; caller=only"))
        })
        .await?;
    assert_eq!(calls, 2);
    client.read(InstanceRead::Get, Default::default()).await?;
    let other = f.client().await?;
    other.read(InstanceRead::Get, Default::default()).await?;
    let seen = f.scheduler.seen.lock().unwrap();
    assert_eq!(seen.len(), 6);
    for (uri, metadata) in seen.iter() {
        assert_eq!(uri.authority().unwrap().as_str(), f.authority);
        assert_eq!(metadata.get("authorization").unwrap(), "Bearer synthetic");
        assert_eq!(metadata.get("x-tag").unwrap(), "preserved");
    }
    for i in [0, 4] {
        assert_eq!(seen[i].0.path(), super::HELLO);
        assert!(cookies(&seen[i].1).is_empty());
    }
    for (i, route, client) in [(1, "credential1", "first"), (2, "credential2", "retry")] {
        assert_eq!(
            cookies(&seen[i].1),
            expected(&[("route", route), ("caller", "only"), ("client", client)])
        );
    }
    assert_eq!(
        cookies(&seen[3].1),
        expected(&[("route", "updated"), ("client", "retry")])
    );
    assert_eq!(
        cookies(&seen[5].1),
        expected(&[("route", "hello"), ("client", "first")])
    );
    Ok(())
}

#[tokio::test]
async fn credential_failure_prevents_dispatch() -> anyhow::Result<()> {
    let f = Fixture::serve([127, 0, 0, 1])?;
    let client = f.client().await?;
    let error = client
        .read_with_cookie(InstanceRead::Get, Default::default(), || {
            Err(Status::unauthenticated("credential failure").into())
        })
        .await
        .unwrap_err();
    assert_eq!(status(&error).code(), Code::Unauthenticated);
    assert_eq!(status(&error).message(), "credential failure");
    // An empty credential on a later call must leave both stored values intact.
    client
        .read_with_cookie(InstanceRead::Get, Default::default(), || Ok(String::new()))
        .await?;
    client.read(InstanceRead::Get, Default::default()).await?;
    let seen = f.scheduler.seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert_eq!(
        cookies(&seen[2].1),
        expected(&[("route", "updated"), ("client", "first")])
    );
    assert_eq!(
        cookies(&seen[1].1),
        expected(&[("route", "hello"), ("client", "first")])
    );
    Ok(())
}

#[tokio::test]
async fn mismatched_authority_fails_before_hello() -> anyhow::Result<()> {
    let f = Fixture::serve([127, 0, 0, 2])?;
    assert!(f.client().await.is_err());
    assert!(f.scheduler.seen.lock().unwrap().is_empty());
    Ok(())
}
