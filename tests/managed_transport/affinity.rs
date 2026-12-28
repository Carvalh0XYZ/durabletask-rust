// Compile the SDK's private transport policy in this integration target. Fake
// peer evidence never becomes a public API or a switch on an SDK connection.
#[path = "../../src/managed_transport/affinity.rs"]
mod policy;

use policy::{Peer, SchedulerCookies};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tonic::metadata::MetadataMap;

fn headers(values: &[&str]) -> MetadataMap {
    let mut map = MetadataMap::new();
    for value in values {
        map.append("set-cookie", value.parse().unwrap());
    }
    map
}

fn cookies(map: &MetadataMap) -> BTreeMap<String, String> {
    let mut pairs = BTreeMap::new();
    for field in map.get_all("cookie").iter() {
        for pair in field.to_str().unwrap().split(';') {
            let (name, value) = pair.trim().split_once('=').unwrap();
            assert!(
                pairs.insert(name.to_owned(), value.to_owned()).is_none(),
                "duplicate cookie {name}"
            );
        }
    }
    pairs
}

fn expected(values: &[(&str, &str)]) -> BTreeMap<String, String> {
    values
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

const SERVICE: &str = "https://scheduler.example.com/TaskHubSidecarService";
const HELLO: &str = "/TaskHubSidecarService/Hello";
const COMPLETE: &str = "/TaskHubSidecarService/CompleteActivityTask";

fn exchange(
    jar: &SchedulerCookies,
    audience: &str,
    peer: Peer,
    method: &str,
    reply: &[&str],
) -> MetadataMap {
    let mut sent = MetadataMap::new();
    let tag = jar.tag();
    if let Some(attempt) = jar.request(Some(&tag), audience, peer, method, &mut sent) {
        attempt.observe(&headers(reply));
    }
    sent
}

#[test]
fn scheduler_cookie_origin_and_transport_are_checked_on_every_attempt() {
    use Peer::{Plaintext, UnverifiedTls, VerifiedTls};
    for (endpoint, audience, peer, trusted) in [
        (
            "https://scheduler.example.com",
            "https://scheduler.example.com/Service",
            VerifiedTls,
            true,
        ),
        (
            "https://scheduler.example.com:8443",
            "https://scheduler.example.com:8443/Service",
            VerifiedTls,
            true,
        ),
        (
            "https://[::1]:8443",
            "https://[::1]:8443/Service",
            VerifiedTls,
            true,
        ),
        (
            "http://scheduler.example.com",
            "https://scheduler.example.com:80/Service",
            Plaintext,
            true,
        ),
        (
            "http://scheduler.example.com:443",
            "https://scheduler.example.com/Service",
            Plaintext,
            true,
        ),
        (
            "https://scheduler.example.com",
            "https://scheduler.example.com/Service",
            UnverifiedTls,
            false,
        ),
        (
            "https://scheduler.example.com",
            "https://other.example.com/Service",
            VerifiedTls,
            false,
        ),
        (
            "https://scheduler.example.com",
            "https://scheduler.example.com:8443/Service",
            VerifiedTls,
            false,
        ),
    ] {
        let jar = SchedulerCookies::new(endpoint, None, Arc::new(|| 100)).unwrap();
        let (valid, transport) = if trusted {
            (audience, peer)
        } else {
            ("https://scheduler.example.com/Service", VerifiedTls)
        };
        let before = exchange(
            &jar,
            valid,
            transport,
            "/Service/Hello",
            &["plain=ok; Path=/", "secure=ok; Path=/; Secure"],
        );
        assert!(cookies(&before).is_empty());
        let outgoing = exchange(
            &jar,
            audience,
            peer,
            "/Service/Hello",
            &["injected=value; Path=/"],
        );
        let want = if !trusted {
            expected(&[])
        } else if peer == Plaintext {
            expected(&[("plain", "ok")])
        } else {
            expected(&[("plain", "ok"), ("secure", "ok")])
        };
        assert_eq!(cookies(&outgoing), want, "{endpoint} {audience} {peer:?}");
        if !trusted {
            assert_eq!(
                cookies(&exchange(&jar, valid, transport, "/Service/Hello", &[])),
                expected(&[("plain", "ok"), ("secure", "ok")])
            );
        }
        let mut custom = MetadataMap::new();
        assert!(
            jar.request(None, audience, peer, "/Service/Hello", &mut custom)
                .is_none()
        );
        assert!(cookies(&custom).is_empty());
    }
}

#[test]
fn scheduler_cookie_headers_and_trailers_respect_method_and_caller_scope() {
    let jar = SchedulerCookies::new(
        "https://scheduler.example.com",
        Some("example.com"),
        Arc::new(|| 1_700_000_000),
    )
    .unwrap();
    let hello = exchange(
        &jar,
        SERVICE,
        Peer::VerifiedTls,
        HELLO,
        &[
            "test-route=first; Path=/; Secure",
            "test-default=service",
            "test-method=hello; Path=/TaskHubSidecarService/Hello",
            "test-other=excluded; Path=/other",
            "test-foreign=excluded; Domain=other.example.com; Path=/",
            "test-suffix=excluded; Domain=com; Path=/",
            "test-expired=excluded; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Path=/",
            "test-domain=included; Domain=example.com; Path=/",
        ],
    );
    assert!(cookies(&hello).is_empty());
    let mut completion = MetadataMap::new();
    let tag = jar.tag();
    let attempt = jar
        .request(
            Some(&tag),
            SERVICE,
            Peer::VerifiedTls,
            COMPLETE,
            &mut completion,
        )
        .unwrap();
    assert_eq!(
        cookies(&completion),
        expected(&[
            ("test-route", "first"),
            ("test-default", "service"),
            ("test-domain", "included")
        ])
    );
    assert!(completion.get("cookie").unwrap().is_sensitive());
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, HELLO, &[]))["test-method"],
        "hello"
    );
    assert_eq!(
        cookies(&exchange(
            &jar,
            SERVICE,
            Peer::VerifiedTls,
            "/OtherService/Method",
            &[]
        )),
        expected(&[("test-route", "first"), ("test-domain", "included")])
    );
    attempt.observe(&headers(&[
        "test-route=updated; Path=/; Secure",
        "test-default=deleted; Max-Age=0; Path=/TaskHubSidecarService",
    ]));
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, COMPLETE, &[])),
        expected(&[("test-route", "updated"), ("test-domain", "included")])
    );
    let mut caller = MetadataMap::new();
    caller.insert(
        "cookie",
        "test-route=caller; caller-only=preserved".parse().unwrap(),
    );
    caller.insert("authorization", "caller-auth".parse().unwrap());
    let mut outbound = caller.clone();
    jar.request(
        Some(&jar.tag()),
        SERVICE,
        Peer::VerifiedTls,
        COMPLETE,
        &mut outbound,
    )
    .unwrap();
    assert_eq!(
        cookies(&outbound),
        expected(&[
            ("test-route", "caller"),
            ("caller-only", "preserved"),
            ("test-domain", "included")
        ])
    );
    assert_eq!(caller.get_all("cookie").iter().count(), 1);
    assert_eq!(
        caller.get("cookie").unwrap(),
        "test-route=caller; caller-only=preserved"
    );
    assert_eq!(caller.get("authorization").unwrap(), "caller-auth");
    assert_eq!(outbound.get("authorization").unwrap(), "caller-auth");
}

#[test]
fn cloned_owners_share_expiry_but_foreign_attempts_cannot_modify_routes() {
    let now = Arc::new(AtomicU64::new(100));
    let clock = now.clone();
    let jar = SchedulerCookies::new(
        "https://scheduler.example.com",
        None,
        Arc::new(move || clock.load(Ordering::Relaxed)),
    )
    .unwrap();
    let next = jar.clone();
    let separate =
        SchedulerCookies::new("https://scheduler.example.com", None, Arc::new(|| 100)).unwrap();
    exchange(
        &jar,
        SERVICE,
        Peer::VerifiedTls,
        HELLO,
        &[
            "route=one; Path=/; Max-Age=2",
            "specific=ok; Path=/TaskHubSidecarService/Hello",
        ],
    );
    let mut outgoing = MetadataMap::new();
    assert!(
        jar.request(
            Some(&separate.tag()),
            SERVICE,
            Peer::VerifiedTls,
            HELLO,
            &mut outgoing
        )
        .is_none()
    );
    assert!(cookies(&outgoing).is_empty());
    assert!(cookies(&exchange(&separate, SERVICE, Peer::VerifiedTls, HELLO, &[])).is_empty());
    for bad in [
        "https://user@scheduler.example.com/Service",
        "https://scheduler.example.com/Service?q=1",
        "https://scheduler.example.com/Service#fragment",
        "http://scheduler.example.com/Service",
    ] {
        assert!(
            cookies(&exchange(
                &jar,
                bad,
                Peer::VerifiedTls,
                HELLO,
                &["route=foreign; Path=/"]
            ))
            .is_empty()
        );
    }
    assert_eq!(
        cookies(&exchange(
            &next,
            SERVICE,
            Peer::VerifiedTls,
            "/TaskHubSidecarService/HelloOther",
            &[]
        )),
        expected(&[("route", "one")])
    );
    now.store(102, Ordering::Relaxed);
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, HELLO, &[])),
        expected(&[("specific", "ok")])
    );
}

#[tokio::test]
async fn tonic_attempt_preserves_status_and_applies_error_trailers() {
    use tonic::{Code, Request, Response, Status};
    let jar =
        SchedulerCookies::new("https://scheduler.example.com", None, Arc::new(|| 100)).unwrap();
    let response = jar
        .rpc(
            SERVICE,
            Peer::VerifiedTls,
            HELLO,
            Request::new(()),
            async |request| {
                assert!(cookies(request.metadata()).is_empty());
                let mut response = Response::new(1);
                *response.metadata_mut() = headers(&["route=hello; Path=/; Secure"]);
                Ok(response)
            },
        )
        .await
        .unwrap();
    assert_eq!(response.into_inner(), 1);
    let result: Result<Response<()>, Status> = jar
        .rpc(
            SERVICE,
            Peer::VerifiedTls,
            COMPLETE,
            Request::new(()),
            async |request| {
                assert_eq!(cookies(request.metadata()), expected(&[("route", "hello")]));
                let mut status = Status::unavailable("busy");
                *status.metadata_mut() = headers(&["route=trailer; Path=/; Secure"]);
                Err(status)
            },
        )
        .await;
    let status = result.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "busy");
    jar.rpc(
        SERVICE,
        Peer::UnverifiedTls,
        HELLO,
        Request::new(()),
        async |request| {
            assert!(cookies(request.metadata()).is_empty());
            let mut response = Response::new(());
            *response.metadata_mut() = headers(&["route=invalid; Path=/"]);
            Ok(response)
        },
    )
    .await
    .unwrap();
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, COMPLETE, &[])),
        expected(&[("route", "trailer")])
    );
}

// Reuse the suite's synthetic scheduler and anonymous loopback emulator.
// Record wire headers outside the RPC handlers, including failed attempts.
mod dispatch {
    use super::super::*;
    use durabletask::managed_transport::ManagedWorker;

    type Observations = Arc<Mutex<Vec<(String, String)>>>;
    #[derive(Clone)]
    struct Routes {
        sidecar: Sidecar,
        seen: Observations,
    }
    impl NamedService for Routes {
        const NAME: &'static str = Sidecar::NAME;
    }
    impl Service<http::Request<Body>> for Routes {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Service::poll_ready(&mut self.sidecar, cx)
        }
        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let method = request.uri().path().rsplit('/').next().unwrap().to_owned();
            let sent = request
                .headers()
                .get_all("cookie")
                .iter()
                .map(|h| h.to_str().unwrap())
                .collect::<Vec<_>>()
                .join("; ");
            let sequence = {
                let mut log = self.seen.lock().unwrap();
                log.push((method, sent));
                log.len()
            };
            let reply = Service::call(&mut self.sidecar, request);
            Box::pin(async move {
                let mut reply = reply.await?;
                reply.headers_mut().append(
                    "set-cookie",
                    format!("route={sequence}; Path=/").parse().unwrap(),
                );
                reply.headers_mut().append(
                    "set-cookie",
                    "private=never; Path=/; Secure".parse().unwrap(),
                );
                Ok(reply)
            })
        }
    }
    fn fixture() -> (Fixture, Observations) {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let endpoint = format!("http://{}", incoming.local_addr().unwrap());
        let service = Sidecar::default();
        let seen = Observations::default();
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(Routes {
                    sidecar: service.clone(),
                    seen: seen.clone(),
                })
                .serve_with_incoming(incoming),
        );
        (
            Fixture {
                service,
                endpoint,
                _server: server,
            },
            seen,
        )
    }

    #[tokio::test]
    async fn hello_and_failed_attempts_update_only_their_logical_client() -> anyhow::Result<()> {
        let (f, seen) = fixture();
        let client = f.client(1).await;
        let original = client.channel();
        f.script().read_failures = 1;
        let read = || GetInstanceRequest {
            instance_id: "case".into(),
            ..Default::default()
        };
        client.clone().read(InstanceRead::Get, read()).await?;
        assert!(original.upgrade().is_some());
        let error = client.raise_event("case", "lost", None).await.unwrap_err();
        assert_eq!(status(&error).code(), Code::Unavailable);
        assert!(original.upgrade().is_none());
        client.read(InstanceRead::Get, read()).await?;
        let other = f.client(1).await;
        other.read(InstanceRead::Get, read()).await?;
        client.read(InstanceRead::Get, read()).await?;
        let log = seen.lock().unwrap();
        let values = log
            .iter()
            .map(|(method, route)| (method.as_str(), route.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                ("Hello", ""),
                ("GetInstance", "route=1"),
                ("GetInstance", "route=2"),
                ("RaiseEvent", "route=3"),
                ("GetInstance", "route=4"),
                ("Hello", ""),
                ("GetInstance", "route=6"),
                ("GetInstance", "route=5")
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn history_trailers_replace_then_delete_in_receipt_order() -> anyhow::Result<()> {
        let (f, seen) = fixture();
        let client = f.client(2).await;
        let other = f.client(2).await;
        let mut success = Status::ok("");
        *success.metadata_mut() = super::headers(&["route=final; Path=/"]);
        f.script().history = vec![HistoryChunk::default()];
        f.script().history_trailer = Some(success);
        let mut first = client.history(Default::default()).await?;
        assert!(first.message().await?.is_some());
        let mut failure = Status::unavailable("stream lost");
        *failure.metadata_mut() = super::headers(&["route=gone; Max-Age=0; Path=/"]);
        f.script().history = vec![HistoryChunk::default()];
        f.script().history_trailer = Some(failure);
        let mut second = client.history(Default::default()).await?;
        assert!(second.message().await?.is_some());
        assert!(first.message().await?.is_none());
        client.read(InstanceRead::Get, Default::default()).await?;
        let error = second.message().await.unwrap_err();
        assert_eq!(status(&error).code(), Code::Unavailable);
        assert_eq!(client.consecutive_failures(), 1);
        assert!(first.message().await?.is_none());
        client.read(InstanceRead::Get, Default::default()).await?;
        other.read(InstanceRead::Get, Default::default()).await?;
        let log = seen.lock().unwrap();
        let routes = log.iter().map(|(_, r)| r.as_str()).collect::<Vec<_>>();
        assert_eq!(
            routes,
            ["", "", "route=1", "route=3", "route=final", "", "route=2"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn listener_history_trailer_routes_owned_completion() -> anyhow::Result<()> {
        use durabletask::{
            managed_transport::listener::Outcome,
            wire::history_event::EventType as Event,
            worker_options::{Registry, WorkerOptions},
        };

        let (f, seen) = fixture();
        let mut terminal = Status::ok("");
        *terminal.metadata_mut() = super::headers(&["route=history; Path=/"]);
        f.script().history_trailer = Some(terminal);
        f.script().history = vec![HistoryChunk::default()];
        let event = |kind| HistoryEvent {
            event_id: -1,
            event_type: Some(kind),
            ..Default::default()
        };
        f.script().delivery = Some(WorkItem {
            completion_token: "streamed".into(),
            request: Some(work_item::Request::OrchestratorRequest(
                OrchestratorRequest {
                    requires_history_streaming: true,
                    instance_id: "case".into(),
                    new_events: vec![
                        event(Event::OrchestratorStarted(Default::default())),
                        event(Event::ExecutionStarted(ExecutionStartedEvent {
                            name: "orchestrator".into(),
                            version: Some("1".into()),
                            ..Default::default()
                        })),
                    ],
                    ..Default::default()
                },
            )),
        });
        let worker = open(f.options(), RpcRole::Worker).await?;
        let subscription = WorkerOptions::default().prepare(Registry {
            orchestrations: &[("orchestrator", "1")],
            ..Default::default()
        })?;
        let mut listener = worker.listen(subscription, None).await?;
        assert_eq!(listener.step(&Fault(true)).await?, Outcome::Completed);
        listener.stop().await;
        let log = seen.lock().unwrap();
        assert_eq!(log[2], ("StreamInstanceHistory".into(), "route=2".into()));
        assert_eq!(
            log[3],
            ("CompleteOrchestratorTask".into(), "route=history".into())
        );
        Ok(())
    }

    #[tokio::test]
    async fn worker_restart_observes_terminal_intake_metadata() -> anyhow::Result<()> {
        for (code, route, expected) in [
            (Code::Ok, "route=restart; Path=/", "route=restart"),
            (Code::Unavailable, "route=gone; Max-Age=0; Path=/", ""),
        ] {
            let (f, seen) = fixture();
            let mut terminal = Status::new(code, "");
            *terminal.metadata_mut() = super::headers(&[route]);
            f.script().delivery = Some(WorkItem::default());
            f.script().intake_trailer = Some(terminal);
            let mut worker = ManagedWorker::new(f.options(), Default::default())?;
            for turn in 0..2 {
                worker
                    .start(
                        None,
                        |_| panic!("anonymous"),
                        Arc::new(|| 0),
                        Default::default(),
                    )
                    .await?;
                if turn == 0 {
                    assert!(worker.next_item().await?.is_some());
                    let end = worker.next_item().await;
                    if code == Code::Ok {
                        assert!(end?.is_none());
                    } else {
                        assert_eq!(status(&end.unwrap_err()).code(), code);
                    }
                }
            }
            worker.stop().await;
            let log = seen.lock().unwrap();
            assert_eq!(log[2], ("Hello".into(), expected.into()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn silent_intake_starts_independent_workers_without_sharing_client_routes()
    -> anyhow::Result<()> {
        let (f, seen) = fixture();
        let client = f.client(1).await;
        // With no delivery scripted, both intake streams stay pending.
        let mut workers = Vec::new();
        for _ in 0..2 {
            let mut worker = ManagedWorker::new(f.options(), Default::default())?;
            worker
                .start(
                    None,
                    |_| panic!("anonymous"),
                    Arc::new(|| 0),
                    Default::default(),
                )
                .await?;
            workers.push(worker);
        }
        client.read(InstanceRead::Get, Default::default()).await?;
        for mut worker in workers {
            worker.stop().await;
        }
        let log = seen.lock().unwrap();
        let calls = log
            .iter()
            .map(|(method, route)| (method.as_str(), route.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            calls,
            [
                ("Hello", ""),
                ("Hello", ""),
                ("GetWorkItems", "route=2"),
                ("Hello", ""),
                ("GetWorkItems", "route=4"),
                ("GetInstance", "route=1"),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn worker_restart_uses_the_last_intake_route() -> anyhow::Result<()> {
        let (f, seen) = fixture();
        let mut worker = ManagedWorker::new(f.options(), Default::default())?;
        for _ in 0..2 {
            worker
                .start(
                    None,
                    |_| panic!("anonymous"),
                    Arc::new(|| 0),
                    Default::default(),
                )
                .await?;
            worker.stop().await;
        }
        let log = seen.lock().unwrap();
        let values = log
            .iter()
            .map(|(method, route)| (method.as_str(), route.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                ("Hello", ""),
                ("GetWorkItems", "route=1"),
                ("Hello", "route=2"),
                ("GetWorkItems", "route=3")
            ]
        );
        Ok(())
    }
}

#[tokio::test]
async fn explicit_metadata_precedes_affinity_and_unverified_attempts_are_inert() {
    use tonic::{Request, Response};
    let origin = "https://scheduler.example.com".parse().unwrap();
    let jar =
        SchedulerCookies::new("https://scheduler.example.com", None, Arc::new(|| 100)).unwrap();
    exchange(
        &jar,
        SERVICE,
        Peer::VerifiedTls,
        HELLO,
        &["route=implicit; Path=/", "extra=from-jar; Path=/"],
    );
    let mut caller = Request::new(());
    caller
        .metadata_mut()
        .append("cookie", "route=explicit".parse().unwrap());
    caller
        .metadata_mut()
        .append("cookie", "other=caller".parse().unwrap());
    caller
        .metadata_mut()
        .insert("authorization", "unchanged".parse().unwrap());
    jar.sdk_rpc(Some(&origin), "GetInstance", caller, async |request| {
        assert_eq!(
            cookies(request.metadata()),
            expected(&[
                ("route", "explicit"),
                ("other", "caller"),
                ("extra", "from-jar")
            ])
        );
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "unchanged"
        );
        assert!(
            request
                .metadata()
                .get_all("cookie")
                .iter()
                .next_back()
                .unwrap()
                .is_sensitive()
        );
        Ok(Response::new(()))
    })
    .await
    .unwrap();
    let changed = "https://other.example.com".parse().unwrap();
    for excluded in [None, Some(&changed)] {
        jar.sdk_rpc(excluded, "GetInstance", Request::new(()), async |request| {
            assert!(cookies(request.metadata()).is_empty());
            let mut response = Response::new(());
            *response.metadata_mut() = headers(&["route=wrong; Path=/"]);
            Ok(response)
        })
        .await
        .unwrap();
    }
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, COMPLETE, &[]))["route"],
        "implicit"
    );
}

#[path = "cookie_credentials.rs"]
mod credentials;
use super::tls_fixture;

#[tokio::test]
async fn custom_stream_cannot_inherit_cookie_authority() {
    use tonic::{Request, Response};
    let endpoint = "https://scheduler.example.com";
    let origin = endpoint.parse().unwrap();
    let jar = SchedulerCookies::new(endpoint, None, Arc::new(|| 100)).unwrap();
    exchange(
        &jar,
        SERVICE,
        Peer::VerifiedTls,
        HELLO,
        &["route=hello; Path=/", "client=owned; Path=/"],
    );
    let mut request = Request::new(());
    request
        .metadata_mut()
        .append("cookie", "route=credential".parse().unwrap());
    request
        .metadata_mut()
        .append("cookie", "explicit=caller".parse().unwrap());
    let owned = jar
        .sdk_rpc(Some(&origin), "GetWorkItems", request, async |request| {
            assert_eq!(
                cookies(request.metadata()),
                expected(&[
                    ("route", "credential"),
                    ("client", "owned"),
                    ("explicit", "caller")
                ])
            );
            let mut response = Response::new(());
            *response.metadata_mut() = headers(&["stream=received; Path=/"]);
            Ok(response)
        })
        .await
        .unwrap();
    assert!(owned.extensions().get::<policy::Attempt>().is_some());
    for method in ["Hello", "GetWorkItems"] {
        let mut redirected = Request::new(());
        *redirected.extensions_mut() = owned.extensions().clone();
        redirected
            .metadata_mut()
            .append("cookie", "explicit=caller".parse().unwrap());
        let custom = jar
            .sdk_rpc(None, method, redirected, async |request| {
                assert_eq!(
                    cookies(request.metadata()),
                    expected(&[("explicit", "caller")])
                );
                let mut response = Response::new(());
                *response.metadata_mut() = headers(&["route=custom; Path=/"]);
                Ok(response)
            })
            .await
            .unwrap();
        assert!(custom.extensions().get::<policy::Attempt>().is_none());
    }
    assert_eq!(
        cookies(&exchange(&jar, SERVICE, Peer::VerifiedTls, COMPLETE, &[])),
        expected(&[
            ("route", "hello"),
            ("client", "owned"),
            ("stream", "received")
        ])
    );
}

#[tokio::test]
async fn sdk_authority_preserves_dns_and_ipv6_port_scope() {
    use tonic::{Request, Response};
    for host in ["scheduler.example.com", "[::1]"] {
        for (port, alternate) in [("", ":8443"), (":8443", ""), (":443", ":8443")] {
            let endpoint = format!("https://{host}{port}");
            let jar = SchedulerCookies::new(&endpoint, None, Arc::new(|| 100)).unwrap();
            let origin = endpoint.parse().unwrap();
            let foreign = format!("https://{host}{alternate}").parse().unwrap();
            for (uri, method, sent, reply) in [
                (&origin, "Hello", false, "route=owned; Secure; Path=/"),
                (&foreign, "Hello", false, "route=foreign; Secure; Path=/"),
                (
                    &origin,
                    "GetInstance",
                    true,
                    "route=updated; Secure; Path=/",
                ),
            ] {
                jar.sdk_rpc(Some(uri), method, Request::new(()), async |request| {
                    let want = if sent {
                        expected(&[("route", "owned")])
                    } else {
                        expected(&[])
                    };
                    assert_eq!(cookies(request.metadata()), want, "{endpoint} -> {uri}");
                    let mut response = Response::new(());
                    *response.metadata_mut() = headers(&[reply]);
                    Ok(response)
                })
                .await
                .unwrap();
            }
        }
    }
}
