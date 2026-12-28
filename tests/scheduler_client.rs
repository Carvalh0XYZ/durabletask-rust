//! Offline contracts from durabletask-go/durabletaskscheduler and tests/durabletaskscheduler.
use durabletask::{
    connection_options::ConnectionOptions,
    resource_id::Token,
    scheduled_models::{ScheduleCreationOptions, ScheduleQuery},
    scheduler_client::*,
    schedules::{
        GoScheduleConfiguration, GoScheduleState, ScheduleError,
        timing::{GoTimeSpan, interval_remainder},
    },
    task_registry::TaskRegistry,
    wire::{self, history_event::EventType as Event, work_item::Request},
};
use serde_json::json;
use std::{
    future::ready,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::{Notify, oneshot};
use tonic::Code;

fn record(event: Event) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_type: Some(event),
        ..Default::default()
    }
}
fn raised(name: &str, value: &str) -> wire::HistoryEvent {
    record(Event::EventRaised(wire::EventRaisedEvent {
        name: name.into(),
        input: Some(json!(value).to_string()),
    }))
}
fn timer(timer_id: i32) -> wire::HistoryEvent {
    record(Event::TimerFired(wire::TimerFiredEvent {
        timer_id,
        ..Default::default()
    }))
}
#[test]
fn redelivery_requires_original_timer_then_exact_events() {
    let expected = [("work", "1"), ("other", "2")];
    let mut created = record(Event::TimerCreated(Default::default()));
    created.event_id = 7;
    let valid = wire::OrchestratorRequest {
        execution_id: Some("original".into()),
        past_events: vec![created],
        new_events: vec![timer(7), raised("work", "1"), raised("other", "2")],
        ..Default::default()
    };
    let admit =
        |req: &wire::OrchestratorRequest| validate_redelivery(req, "original", 7, &expected);
    admit(&valid).unwrap();
    for case in [
        "committed",
        "repeated",
        "past event",
        "early",
        "alone",
        "execution",
        "id",
        "duplicate",
        "order",
        "suspended",
        "resumed",
        "payload",
        "streaming",
        "two timers",
    ] {
        let mut req = valid.clone();
        match case {
            "committed" => req.past_events.push(req.new_events.remove(0)),
            "repeated" => req.past_events.push(timer(7)),
            "past event" => req.past_events.push(req.new_events.pop().unwrap()),
            "early" => req.new_events.swap(0, 1),
            "alone" => req.new_events.truncate(1),
            "execution" => req.execution_id = Some("new".into()),
            "id" => req.new_events[0] = timer(8),
            "duplicate" => req.new_events.push(raised("work", "1")),
            "order" => req.new_events.swap(1, 2),
            "suspended" => req
                .new_events
                .push(record(Event::ExecutionSuspended(Default::default()))),
            "resumed" => req
                .past_events
                .push(record(Event::ExecutionResumed(Default::default()))),
            "payload" => req.new_events[1] = raised("work", "2"),
            "streaming" => req.requires_history_streaming = true,
            "two timers" => req.new_events.push(timer(7)),
            _ => unreachable!(),
        }
        assert!(admit(&req).is_err(), "{case}");
    }
}

fn response() -> wire::OrchestratorResponse {
    wire::OrchestratorResponse {
        instance_id: "instance".into(),
        completion_token: "initial".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn commit_requires_one_complete_delivery() {
    for (case, expected) in [
        ("receive", false),
        ("queued", false),
        ("failed", false),
        ("partial", false),
        ("worker", false),
        ("full", true),
        ("split", true),
        ("stream", true),
        ("retry", true),
        ("foreign", false),
        ("missing stream", false),
    ] {
        let first = raised("work", "one");
        let mut req = wire::OrchestratorRequest {
            instance_id: "instance".into(),
            new_events: vec![first.clone(), raised("work", "two")],
            ..Default::default()
        };
        match case {
            "queued" => req.new_events.truncate(1),
            "split" => req.past_events.push(req.new_events.remove(0)),
            "stream" | "missing stream" => {
                req.requires_history_streaming = true;
                req.new_events.remove(0);
            }
            _ => (),
        }
        let item = wire::WorkItem {
            completion_token: "initial".into(),
            request: Some(Request::OrchestratorRequest(req)),
        };
        let barrier =
            CommitBarrier::new("instance", "worker-a", &[("work", "one"), ("work", "two")])
                .unwrap();
        let mut delivery = barrier.observe(
            if case == "worker" {
                "worker-b"
            } else {
                "worker-a"
            },
            &item,
        );
        if case == "stream" {
            delivery
                .as_mut()
                .unwrap()
                .finish_history(&[wire::HistoryChunk {
                    events: vec![first],
                }])
                .unwrap();
        }
        let mut ack = response();
        if case == "partial" {
            ack.num_events_processed = Some(1);
        }
        if case == "foreign" {
            ack.completion_token = "another".into();
        }
        if let Some(delivery) = delivery {
            if matches!(case, "failed" | "retry") {
                assert_eq!(
                    delivery
                        .complete(&ack, ready(Err::<(), _>("unavailable")))
                        .await,
                    Err("unavailable")
                );
                assert!(!barrier.wait(ready(())).await);
            }
            if !matches!(case, "receive" | "failed") {
                delivery
                    .complete(&ack, ready(Ok::<_, ()>(())))
                    .await
                    .unwrap();
            }
        }
        assert_eq!(barrier.wait(ready(())).await, expected, "{case}");
    }
}

#[tokio::test]
async fn gate_preserves_acknowledged_rpc_outcome() {
    for cancel in [false, true] {
        let (mut gate, observed, release) = CompletionGate::new("instance");
        let ack = response();
        let (invoked, mut called) = oneshot::channel();
        let (returned, mut done) = oneshot::channel();
        let operation = async {
            let result = gate
                .complete(&ack, async {
                    invoked.send(()).unwrap();
                    Ok::<_, ()>(42)
                })
                .await;
            returned.send(()).unwrap();
            result
        };
        let controller = async {
            let snapshot = observed.await.unwrap();
            called.try_recv().unwrap();
            assert!(snapshot.completion_token.is_empty());
            assert_eq!(ack.completion_token, "initial");
            assert!(matches!(
                done.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            if cancel {
                drop(release);
            } else {
                let mut watch = Abandonment::new("timer");
                let req = wire::AbandonOrchestrationTaskRequest {
                    completion_token: "timer".into(),
                };
                assert_eq!(
                    watch.abandon(&req, ready(Err::<(), _>("transient"))).await,
                    Err("transient")
                );
                assert!(!watch.acknowledged());
                watch.abandon(&req, ready(Ok::<_, ()>(()))).await.unwrap();
                assert!(watch.acknowledged());
                release.send(()).unwrap();
            }
        };
        let (result, ()) = tokio::join!(operation, controller);
        assert_eq!(result, Ok(42));
        assert_eq!(gate.canceled(), cancel);
    }
}

struct Harness {
    now: Arc<AtomicU64>,
    calls: Arc<AtomicUsize>,
    started: Arc<Notify>,
    answers: tokio::sync::mpsc::UnboundedSender<anyhow::Result<AccessToken>>,
    client: Arc<SchedulerCredentials>,
}
impl Harness {
    fn new() -> Self {
        let now = Arc::new(AtomicU64::new(1000));
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let (answers, rx) = tokio::sync::mpsc::unbounded_channel();
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        let provider: RefreshProvider = {
            let calls = calls.clone();
            let started = started.clone();
            Arc::new(move |scope| {
                assert_eq!(scope, "https://durabletask.io/.default");
                calls.fetch_add(1, SeqCst);
                started.notify_one();
                let rx = rx.clone();
                Box::pin(async move { rx.lock().await.recv().await.unwrap() })
            })
        };
        let mut options =
            ConnectionOptions::with_credential("https://scheduler.invalid", "hub", None, provider);
        options.worker_id = "worker".into();
        let clock = now.clone();
        let client = Arc::new(
            SchedulerCredentials::new(options, Arc::new(move || clock.load(SeqCst))).unwrap(),
        );
        Self {
            now,
            calls,
            started,
            answers,
            client,
        }
    }
    fn supply(&self, value: &str, expires_on: u64, refresh_on: Option<u64>) {
        assert!(
            self.answers
                .send(Ok(AccessToken {
                    token: Token {
                        value: value.into(),
                        expires_on
                    },
                    refresh_on
                }))
                .is_ok()
        );
    }
    fn fail(&self) {
        assert!(
            self.answers
                .send(Err(anyhow::anyhow!("private provider detail")))
                .is_ok()
        );
    }
}

#[tokio::test]
async fn concurrent_acquisition_and_failure_backoff() {
    for outcome in ["normal", "short", "error", "expired"] {
        let h = Harness::new();
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..64 {
            let client = h.client.clone();
            requests.spawn(async move { client.metadata().await });
        }
        h.started.notified().await;
        match outcome {
            "error" => h.fail(),
            "expired" => h.supply("invalid", 999, None),
            "short" => h.supply("valid", 0, None),
            _ => h.supply("valid", 5000, None),
        }
        while let Some(result) = requests.join_next().await {
            let result = result.unwrap();
            if matches!(outcome, "error" | "expired") {
                let err = result.unwrap_err();
                assert_eq!(err.code(), Code::Unavailable);
                assert!(err.message().contains(if outcome == "error" {
                    "token unavailable"
                } else {
                    "expired access token"
                }));
                assert!(!err.message().contains("private provider detail"));
            } else {
                let headers = result.unwrap();
                assert_eq!(headers.get("authorization").unwrap(), "Bearer valid");
                assert!(headers.get("authorization").unwrap().is_sensitive());
                assert_eq!(headers.get("workerid").unwrap(), "worker");
                assert_eq!(headers.get("taskhub").unwrap(), "hub");
            }
        }
        if matches!(outcome, "error" | "expired") {
            assert_eq!(
                h.client.metadata().await.unwrap_err().code(),
                Code::Unavailable
            );
        }
        assert_eq!(h.calls.load(SeqCst), 1);
        if outcome != "normal" {
            h.now.store(1001, SeqCst);
            h.supply("next", 5000, None);
            assert_eq!(
                h.client
                    .metadata()
                    .await
                    .unwrap()
                    .get("authorization")
                    .unwrap(),
                "Bearer next"
            );
            assert_eq!(h.calls.load(SeqCst), 2);
        }
    }
}

#[tokio::test]
async fn canceled_callers_leave_shared_refresh_alive() {
    for cancel_leader in [false, true] {
        let h = Harness::new();
        let client = h.client.clone();
        let (stop, canceled) = oneshot::channel();
        let leader = tokio::spawn(async move {
            client
                .metadata_until(async {
                    let _ = canceled.await;
                })
                .await
        });
        h.started.notified().await;
        let (err, remaining) = if cancel_leader {
            let waiter = h.client.clone();
            let task = tokio::spawn(async move { waiter.metadata().await });
            stop.send(()).unwrap();
            (leader.await.unwrap().unwrap_err(), task)
        } else {
            let err = h.client.metadata_until(ready(())).await.unwrap_err();
            // Keep the leader's cancellation sender alive until it finishes.
            h.supply("shared", 5000, None);
            let headers = leader.await.unwrap().unwrap();
            drop(stop);
            assert_eq!(headers.get("authorization").unwrap(), "Bearer shared");
            assert_eq!(err.code(), Code::Unavailable);
            assert!(err.message().contains("context canceled"));
            assert_eq!(h.calls.load(SeqCst), 1);
            continue;
        };
        assert!(err.message().contains("context canceled"));
        assert_eq!(err.code(), Code::Unavailable);
        assert!(!remaining.is_finished());
        h.supply("shared", 5000, None);
        assert_eq!(
            remaining
                .await
                .unwrap()
                .unwrap()
                .get("authorization")
                .unwrap(),
            "Bearer shared"
        );
        assert_eq!(h.calls.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn stale_refresh_preserves_snapshots_and_deadlines() {
    for (refresh, deadline) in [(Some(1600), 1600), (None, 4300)] {
        let h = Harness::new();
        h.supply("old", 4600, refresh);
        let original = h.client.metadata().await.unwrap();
        h.started.notified().await;
        h.now.store(deadline - 1, SeqCst);
        assert_eq!(
            h.client
                .metadata()
                .await
                .unwrap()
                .get("authorization")
                .unwrap(),
            "Bearer old"
        );
        assert_eq!(h.calls.load(SeqCst), 1);
        h.now.store(deadline, SeqCst);
        let old = h.client.metadata().await.unwrap();
        h.started.notified().await;
        assert_eq!(
            h.client
                .metadata()
                .await
                .unwrap()
                .get("authorization")
                .unwrap(),
            "Bearer old"
        );
        h.supply("new", 9000, None);
        h.client.wait_for_refresh().await;
        assert_eq!(
            h.client
                .metadata()
                .await
                .unwrap()
                .get("authorization")
                .unwrap(),
            "Bearer new"
        );
        assert_eq!(original.get("authorization").unwrap(), "Bearer old");
        assert_eq!(old.get("authorization").unwrap(), "Bearer old");
        assert_eq!(h.calls.load(SeqCst), 2);
    }
}

#[tokio::test]
async fn refresh_failure_never_extends_expiry() {
    let h = Harness::new();
    h.supply("cached", 1060, None);
    h.client.metadata().await.unwrap();
    h.now.store(1001, SeqCst);
    h.fail();
    assert_eq!(
        h.client
            .metadata()
            .await
            .unwrap()
            .get("authorization")
            .unwrap(),
        "Bearer cached"
    );
    h.client.wait_for_refresh().await;
    assert_eq!(
        h.client
            .metadata()
            .await
            .unwrap()
            .get("authorization")
            .unwrap(),
        "Bearer cached"
    );
    assert_eq!(h.calls.load(SeqCst), 2);
    h.now.store(1060, SeqCst);
    h.fail();
    let status = h.client.metadata().await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(status.message().contains("temporary token failure"));
    assert_eq!(h.calls.load(SeqCst), 3);
}

#[test]
fn schedule_registration_and_converter_checkpoint() {
    let mut registry = TaskRegistry::default();
    register_scheduled_tasks(&mut registry, "v1").unwrap();
    let snapshot = registry.snapshot();
    assert!(snapshot.entities.iter().any(|name| name == "schedule"));
    for name in [
        "ExecuteScheduleOperationOrchestrator",
        "ExecuteScheduledTaskOrchestrator",
    ] {
        assert!(
            snapshot
                .orchestrators
                .iter()
                .any(|entry| entry.name == name && entry.version.is_empty())
        );
        assert!(
            !snapshot
                .orchestrators
                .iter()
                .any(|entry| entry.name == name && entry.version == "v1")
        );
    }
    assert!(register_scheduled_tasks(&mut registry, "v1").is_err());
    assert_eq!(registry.snapshot(), snapshot);
    for input in [json!({"database":"main"}), json!("main")] {
        let mut opts = ScheduleCreationOptions::new("daily", "Backup", 3600.0).unwrap();
        opts.orchestration_input = Some(input.clone());
        let payload = opts
            .go_create_input(|value| Ok(format!("converter:{value}")))
            .unwrap();
        let request = wire::EntityBatchRequest {
            instance_id: "@schedule@daily".into(),
            operations: vec![wire::OperationRequest {
                operation: "CreateSchedule".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                input: Some(payload.to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let result = registry
            .entities
            .execute(request, "delivery".into())
            .unwrap();
        let raw = result.entity_state.unwrap();
        let checkpoint: GoScheduleState = serde_json::from_str(&raw).unwrap();
        let cfg = checkpoint.schedule_configuration.unwrap();
        assert_eq!(cfg.schedule_id, "daily");
        assert_eq!(cfg.orchestration_input, format!("converter:{input}"));
        let row = wire::EntityMetadata {
            instance_id: "@schedule@daily".into(),
            serialized_state: Some(raw),
            ..Default::default()
        };
        let decoded: serde_json::Value = row
            .schedule_input()
            .unwrap()
            .unwrap()
            .decode_with(|s| serde_json::from_str(s.strip_prefix("converter:").unwrap()))
            .unwrap();
        assert_eq!(decoded, input);
    }
}

#[test]
fn dotnet_checkpoint_preserves_timespan_and_null_dates() {
    let execution = uuid::Uuid::nil().simple().to_string();
    let state = GoScheduleState {
        status: 1,
        execution_token: execution.clone(),
        schedule_configuration: Some(GoScheduleConfiguration {
            schedule_id: "nightly".into(),
            orchestration_name: "Backup".into(),
            interval: GoTimeSpan::try_from(Duration::from_secs(300)).unwrap(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(state).unwrap(),
        json!({"Status":1,"ExecutionToken":execution,"LastRunAt":null,"NextRunAt":null,"ScheduleCreatedAt":null,"ScheduleLastModifiedAt":null,"ScheduleConfiguration":{"OrchestrationName":"Backup","ScheduleId":"nightly","StartAt":null,"EndAt":null,"Interval":"00:05:00","StartImmediatelyIfLate":false}})
    );
    let paused:GoScheduleState=serde_json::from_value(json!({"Status":2,"ExecutionToken":"token","ScheduleConfiguration":{"ScheduleId":"from-dotnet","OrchestrationName":"Run","Interval":"1.02:03:04.5000000","StartImmediatelyIfLate":true}})).unwrap();
    assert_eq!(paused.status, 2);
    let duration = paused.schedule_configuration.unwrap().interval;
    assert_eq!(duration.duration(), Duration::from_millis(93_784_500));
    assert_eq!(
        serde_json::to_value(duration).unwrap(),
        "1.02:03:04.5000000"
    );
}

#[test]
fn schedule_configuration_wire_fields() {
    let empty = GoScheduleConfiguration::default();
    let zero = json!({"OrchestrationName":"","ScheduleId":"","StartAt":null,"EndAt":null,"Interval":"00:00:00","StartImmediatelyIfLate":false});
    assert_eq!(serde_json::to_value(&empty).unwrap(), zero);
    assert_eq!(
        serde_json::from_value::<GoScheduleConfiguration>(zero).unwrap(),
        empty
    );
    let full = json!({"OrchestrationName":"Backup","ScheduleId":"daily","OrchestrationInput":r#"{"count":1}"#,"OrchestrationInstanceId":"backup-instance","OrchestrationVersion":"1.0","StartAt":"2026-09-01T12:00:00Z","EndAt":"2026-09-02T12:00:00Z","Interval":"1.02:00:00.5000000","StartImmediatelyIfLate":true,"Tags":{"team":"storage"},"ContextFields":{"tenant":"one"},"RetryPolicy":{"MaxAttempts":3,"InitialRetryInterval":"00:00:01.5000000","BackoffCoefficient":2.0,"MaxRetryInterval":"00:02:00","RetryTimeout":"01:00:00"}});
    let config: GoScheduleConfiguration = serde_json::from_value(full.clone()).unwrap();
    assert_eq!(
        config.interval.duration(),
        Duration::from_millis(93_600_500)
    );
    assert_eq!(
        config
            .retry_policy
            .as_ref()
            .unwrap()
            .policy()
            .initial_retry_interval_ns,
        1_500_000_000
    );
    assert_eq!(config.context_fields["tenant"], "one");
    assert_eq!(serde_json::to_value(config).unwrap(), full);
}

#[test]
fn signed_schedule_inputs_are_checked_before_dispatch() {
    assert!(matches!(
        ScheduleCreationOptions::new("daily", "Backup", -60.0)
            .unwrap_err()
            .downcast_ref::<ScheduleError>(),
        Some(ScheduleError::Validation(_))
    ));
    assert!(GoTimeSpan::try_from(chrono::TimeDelta::minutes(-1)).is_err());
    assert!(matches!(
        ScheduleQuery::default().with_page_size(-1),
        Err(ScheduleError::Validation(_))
    ));
    assert_eq!(
        ScheduleQuery::default()
            .with_page_size(1000)
            .unwrap()
            .page_size,
        Some(1000)
    );
    let now = "2026-08-27T12:00:00.000000500Z"
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap();
    let hour = chrono::TimeDelta::hours(1);
    for (start, period) in [
        (now - hour, 0),
        (now - hour, -60_000_000_000),
        (now + hour, 60_000_000_000),
    ] {
        assert_eq!(interval_remainder(start, now, period), 0);
    }
    assert_eq!(
        interval_remainder(
            now - hour,
            now + chrono::TimeDelta::nanoseconds(123),
            60_000_000_000
        ),
        123
    );
}

// The transport records the generated HTTP request and stops before any dial.
#[tokio::test]
async fn plaintext_hello_preserves_target_authority() -> anyhow::Result<()> {
    use std::task::{Context, Poll};
    use tonic::{
        body::Body,
        codegen::{Service, http},
    };
    struct Capture(Option<oneshot::Sender<http::Uri>>);
    impl Service<http::Request<Body>> for Capture {
        type Response = http::Response<Body>;
        type Error = std::io::Error;
        type Future = std::future::Ready<std::io::Result<Self::Response>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let _ = self
                .0
                .take()
                .expect("duplicate Hello")
                .send(request.uri().clone());
            ready(Err(std::io::Error::other("capture complete")))
        }
    }
    for (endpoint, expected) in [
        ("http://example.com", "example.com:80"),
        ("http://example.com:8080", "example.com:8080"),
        ("http://[::1]", "[::1]:80"),
        ("http://[::1]:8080", "[::1]:8080"),
    ] {
        let options = ConnectionOptions::<()>::parse(
            &format!("Endpoint={endpoint};TaskHub=default;Authentication=None"),
            None,
        )?;
        let (tx, mut rx) = oneshot::channel();
        let mut rpc = options.plaintext_sidecar(Capture(Some(tx)))?;
        assert!(rpc.hello(()).await.is_err());
        let uri = rx.try_recv()?;
        assert_eq!(uri.path(), "/TaskHubSidecarService/Hello");
        assert_eq!(uri.authority().map(|a| a.as_str()), Some(expected));
    }
    let secure = ConnectionOptions::<()>::new("https://example.com", "default", None);
    assert!(secure.plaintext_sidecar(Capture(None)).is_err());
    Ok(())
}

#[tokio::test]
async fn missing_schedule_page_is_not_an_empty_success() -> anyhow::Result<()> {
    let absent = ScheduleQuery::default()
        .list_with(None, |_| ready(Ok(None)))
        .await
        .unwrap_err();
    assert!(absent.is::<MissingSchedulePage>());
    let query = ScheduleQuery {
        schedule_id_prefix: Some("nightly".into()),
        page_size: Some(12),
        ..Default::default()
    };
    let page = query
        .list_with(None, |request| {
            let q = request.query.unwrap();
            assert_eq!(
                q.instance_id_starts_with.as_deref(),
                Some("@schedule@nightly")
            );
            assert!(q.include_state);
            assert_eq!(q.page_size, Some(12));
            ready(Ok(Some(wire::QueryEntitiesResponse {
                entities: Vec::new(),
                continuation_token: Some("next".into()),
            })))
        })
        .await?;
    assert!(page.schedules.is_empty());
    assert_eq!(page.continuation_token.as_deref(), Some("next"));
    let missing = query
        .list_with(page.continuation_token.as_deref(), |request| {
            assert_eq!(
                request.query.unwrap().continuation_token.as_deref(),
                Some("next")
            );
            ready(Ok(None))
        })
        .await
        .unwrap_err();
    assert!(missing.is::<MissingSchedulePage>());
    let error = ScheduleQuery::default()
        .list_with(None, |_| {
            ready(Err(tonic::Status::unavailable("offline").into()))
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        Code::Unavailable
    );
    Ok(())
}

#[tokio::test]
async fn schedule_selection_requires_a_connected_backend_and_matching_id() -> anyhow::Result<()> {
    use durabletask::{EntityId, schedules::ScheduleBackend};
    #[derive(Default)]
    struct Backend(usize);
    impl ScheduleBackend for Backend {
        async fn start_schedule_operation(
            &mut self,
            _: wire::CreateInstanceRequest,
        ) -> anyhow::Result<String> {
            self.0 += 1;
            anyhow::bail!("unexpected mutation")
        }
        async fn wait_schedule_operation(
            &mut self,
            _: &str,
            _: Duration,
        ) -> anyhow::Result<wire::OrchestrationState> {
            unreachable!()
        }
        async fn read_schedule_entity(
            &mut self,
            _: &EntityId,
        ) -> anyhow::Result<Option<wire::EntityMetadata>> {
            self.0 += 1;
            Ok(None)
        }
        async fn query_schedule_entities(
            &mut self,
            _: wire::QueryEntitiesRequest,
        ) -> anyhow::Result<wire::QueryEntitiesResponse> {
            self.0 += 1;
            Ok(Default::default())
        }
    }
    fn validation<T>(result: anyhow::Result<T>) {
        assert!(matches!(
            result
                .err()
                .as_ref()
                .and_then(|e| e.downcast_ref::<ScheduleError>()),
            Some(ScheduleError::Validation(_))
        ));
    }
    let mut backend = Backend::default();
    let mut binding = ScheduleBinding::<Backend>::default();
    assert!(binding.tasks().is_err());
    assert!(binding.select("daily").is_err());
    assert!(binding.list(&ScheduleQuery::default(), None).await.is_err());
    assert_eq!(binding.id(), "");
    assert!(binding.pause().await.is_err());
    assert!(binding.describe().await.is_err());
    binding.attach(&mut backend);
    validation(binding.select(""));
    validation(ScheduleCreationOptions::new("", "Backup", 0.0));
    binding.select("daily")?;
    assert_eq!(binding.id(), "daily");
    validation(
        binding
            .selected()?
            .create(ScheduleCreationOptions::new("other", "Backup", 300.0)?)
            .await,
    );
    validation(binding.select(""));
    assert_eq!(binding.id(), "");
    validation(binding.pause().await);
    binding.select("daily")?;
    binding.detach();
    assert_eq!(binding.id(), "");
    assert!(binding.describe().await.is_err());
    assert_eq!(backend.0, 0);
    Ok(())
}

#[tokio::test]
async fn valid_token_reuses_the_same_snapshot_until_expiry() -> anyhow::Result<()> {
    let h = Harness::new();
    h.supply("first", 4600, None);
    h.supply("second", 8200, None);
    let first = h.client.metadata().await?;
    let second = h.client.metadata().await?;
    let original = first.get("authorization").unwrap();
    assert_eq!(original, "Bearer first");
    assert_eq!(second.get("authorization").unwrap(), original);
    assert_eq!(h.calls.load(SeqCst), 1);
    h.now.store(4600, SeqCst);
    let renewed = h.client.metadata().await?;
    assert_eq!(renewed.get("authorization").unwrap(), "Bearer second");
    assert_eq!(original, "Bearer first");
    assert_eq!(h.calls.load(SeqCst), 2);
    Ok(())
}
