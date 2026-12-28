use anyhow::{Result, bail};
use durabletask::{
    Context, EntityId, VersionMatch, Workflow,
    client_lifecycle::{AsyncClient, BlockingClient, ChannelOptions},
    dispatch_recovery::Exception,
    python_runtime::{
        Activities, ActivityNotRegistered, Close, ConcurrencyOptions, FilterMode, Hook, Worker,
        replay_episode, shared,
    },
    resilience::ClientPolicy,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, work_item::Request, *,
    },
    worker_completion::Lease,
    worker_options::Registry,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tonic::{Code, Status};

fn registry() -> Registry<'static> {
    Registry {
        orchestrations: &[("wait", "v1")],
        activities: &[("echo", "v1"), ("fail", "v1")],
        entities: &["Recorder"],
    }
}
fn activity(n: i32) -> WorkItem {
    WorkItem {
        completion_token: format!("a{n}"),
        request: Some(Request::ActivityRequest(ActivityRequest {
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "abc123".into(),
                execution_id: None,
            }),
            input: Some(r#""Hello, 世界!""#.into()),
            name: "echo".into(),
            task_id: n,
            version: Some("v1".into()),
            ..Default::default()
        })),
    }
}
fn turn() -> OrchestratorRequest {
    let event = |kind| HistoryEvent {
        event_id: -1,
        timestamp: Some(prost_types::Timestamp {
            seconds: 1700000000,
            nanos: 0,
        }),
        event_type: Some(kind),
    };
    OrchestratorRequest {
        instance_id: "abc123".into(),
        new_events: vec![
            event(Event::OrchestratorStarted(Default::default())),
            event(Event::ExecutionStarted(ExecutionStartedEvent {
                name: "wait".into(),
                version: Some("v1".into()),
                ..Default::default()
            })),
        ],
        ..Default::default()
    }
}
fn mixed(orch: i32, act: i32) -> Vec<WorkItem> {
    (0..orch)
        .map(|n| WorkItem {
            completion_token: format!("o{n}"),
            request: Some(Request::OrchestratorRequest(turn())),
        })
        .chain((0..act).map(activity))
        .collect()
}
#[test]
fn concurrency_defaults_overrides_and_subscription_share_limits() -> Result<()> {
    let n = std::thread::available_parallelism().map_or(1, usize::from);
    let w = Worker::default();
    let options = w.concurrency_options();
    assert_eq!(
        (
            options.activities,
            options.orchestrations,
            options.entities,
            options.threads
        ),
        (100 * n, 100 * n, 100 * n, n + 4)
    );
    let r = w.start(registry(), None)?;
    assert_eq!(
        usize::try_from(r.request().max_concurrent_activity_work_items)?,
        100 * n
    );
    drop(r);
    let partial = ConcurrencyOptions {
        activities: 30,
        ..Default::default()
    };
    assert_eq!(partial.orchestrations, 100 * n);
    assert_eq!(partial.threads, n + 4);
    for (activities, orchestrations, threads) in [(50, 25, 30), (10, 20, 15), (15, 25, 30)] {
        let custom = Arc::new(ConcurrencyOptions {
            activities,
            orchestrations,
            threads,
            entities: 3,
        });
        let worker = Worker::new(custom.clone())?;
        assert!(Arc::ptr_eq(worker.concurrency_options(), &custom));
        let run = worker.start(registry(), None)?;
        let request = run.request();
        assert_eq!(
            usize::try_from(request.max_concurrent_activity_work_items)?,
            activities
        );
        assert_eq!(
            usize::try_from(request.max_concurrent_orchestration_work_items)?,
            orchestrations
        );
        assert_eq!(request.max_concurrent_entity_work_items, 3);
        assert_eq!(worker.concurrency_options().threads, threads);
    }
    assert!(
        Worker::new(Arc::new(ConcurrencyOptions {
            entities: 0,
            ..Default::default()
        }))
        .is_err()
    );
    Ok(())
}
#[test]
fn filter_lifetime_tracks_the_worker_and_registration_snapshot() -> Result<()> {
    let w = Worker::default();
    assert!(
        w.start(registry(), None)?
            .request()
            .work_item_filters
            .is_none()
    );
    w.set_filters(FilterMode::Automatic)?;
    {
        let run = w.start(registry(), Some((VersionMatch::Strict, Some("v1"))))?;
        let f = run.request().work_item_filters.as_ref().unwrap();
        assert_eq!(f.entities[0].name, "recorder");
        assert_eq!(f.activities.len(), 2);
        assert_eq!(f.orchestrations[0].versions, ["v1"]);
        assert!(w.set_filters(FilterMode::Off).is_err());
        assert!(w.start(registry(), None).is_err());
    }
    w.set_filters(FilterMode::Off)?;
    assert!(
        w.start(registry(), None)?
            .request()
            .work_item_filters
            .is_none()
    );
    let explicit = Arc::new(WorkItemFilters {
        activities: vec![ActivityFilter::new("echo", &["v1"])],
        ..Default::default()
    });
    w.set_filters(FilterMode::Explicit(explicit.clone()))?;
    assert!(
        w.set_extension_filters(Arc::new("invalid"))
            .unwrap_err()
            .to_string()
            .contains("WorkItemFilters")
    );
    let FilterMode::Explicit(stored) = w.filters()? else {
        panic!()
    };
    assert!(Arc::ptr_eq(&stored, &explicit));
    assert_eq!(
        w.start(registry(), None)?
            .request()
            .work_item_filters
            .as_ref(),
        Some(explicit.as_ref())
    );
    w.set_filters(FilterMode::Off)?;
    assert!(
        w.start(registry(), None)?
            .request()
            .work_item_filters
            .is_none()
    );
    Ok(())
}
fn small() -> Result<Worker> {
    Worker::new(Arc::new(ConcurrencyOptions {
        activities: 2,
        orchestrations: 1,
        entities: 2,
        threads: 2,
    }))
}
#[tokio::test]
async fn async_lanes_restart_and_bound_allocations_before_spawn() -> Result<()> {
    let worker = small()?;
    for _ in 0..2 {
        let mut run = worker.start(registry(), None)?;
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let report = run
            .batch(
                mixed(3, 4),
                move |item| {
                    let gate = barrier.clone();
                    async move {
                        if matches!(item.completion_token.as_str(), "o0" | "a0" | "a1") {
                            gate.wait().await;
                        }
                        Ok(item.completion_token)
                    }
                },
                async |_| bail!("unexpected release"),
            )
            .await?;
        assert_eq!(report.completed, ["o0", "o1", "o2", "a0", "a1", "a2", "a3"]);
        assert!(report.failed.is_empty() && report.unconfirmed.is_empty());
        assert_eq!(report.peak, [1, 2, 0]);
    }
    let mut run = worker.start(registry(), None)?;
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let report = run
        .batch(
            mixed(0, 25),
            move |item| {
                let gate = gate.clone();
                async move {
                    if item.completion_token != "a24" {
                        gate.wait().await;
                    }
                    Ok(item.completion_token)
                }
            },
            async |_| bail!("unexpected release"),
        )
        .await?;
    assert_eq!(report.peak, [0, 2, 0]);
    assert_eq!(
        report.completed,
        (0..25).map(|n| format!("a{n}")).collect::<Vec<_>>()
    );
    Ok(())
}
#[tokio::test]
async fn failure_drains_each_original_lease_once() -> Result<()> {
    let w = small()?;
    let mut run = w.start(registry(), None)?;
    let mut released = Vec::new();
    let report = run
        .batch(
            mixed(0, 6),
            |item| async move { Err::<(), _>(anyhow::anyhow!("boom {}", item.completion_token)) },
            async |lease| {
                let Lease::Activity(token) = lease else {
                    bail!("wrong lease kind")
                };
                released.push(token);
                Ok(())
            },
        )
        .await?;
    released.sort();
    assert_eq!(released, ["a0", "a1", "a2", "a3", "a4", "a5"]);
    assert!(report.completed.is_empty());
    assert_eq!(report.failed.len(), 6);
    assert!(report.unconfirmed.is_empty());
    assert!(
        report
            .failed
            .iter()
            .all(|e| e.to_string().starts_with("boom "))
    );
    Ok(())
}
#[test]
fn synchronous_pool_drains_prepared_work_across_kinds() -> Result<()> {
    let worker = small()?;
    for (orch, act) in [(3, 4), (5, 5)] {
        let work = mixed(orch, act);
        let expected = work
            .iter()
            .map(|i| i.completion_token.clone())
            .collect::<Vec<_>>();
        let mut run = worker.start(registry(), None)?;
        let report = run.blocking_batch(
            work,
            |item| Ok(item.completion_token),
            |_| bail!("unexpected release"),
        )?;
        assert_eq!(report.completed, expected);
        assert!(report.failed.is_empty() && report.unconfirmed.is_empty());
    }
    Ok(())
}
#[tokio::test]
async fn activity_dispatch_preserves_identity_and_brackets_delivery() -> Result<()> {
    let mut handlers = Activities::default();
    handlers.register("echo", |_, input| Ok(input))?;
    handlers.register("identity", |ctx, input| {
        Ok(Some(json!([input, ctx.instance_id, ctx.task_id])))
    })?;
    handlers.register("fail", |_, _| {
        Err(Exception::ordinary("builtins.ValueError", "boom", "").into())
    })?;
    let Some(Request::ActivityRequest(mut req)) = activity(42).request else {
        panic!()
    };
    req.name = "identity".into();
    let raw = handlers.execute(&req)?.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&raw)?,
        json!(["Hello, 世界!", "abc123", 42])
    );
    req.name = "Bogus".into();
    req.input = Some("{".into());
    let error = handlers.execute(&req).unwrap_err();
    assert!(error.is::<ActivityNotRegistered>());
    assert!(error.to_string().contains("Bogus"));
    for name in ["echo", "fail"] {
        let events = Mutex::new(Vec::new());
        req.name = name.into();
        req.input = Some(r#""hello""#.into());
        let r = handlers
            .dispatch(
                &req,
                "lease".into(),
                |phase, r| {
                    assert_eq!(r.name, name);
                    events.lock().unwrap().push(match phase {
                        Hook::Started => "start",
                        Hook::Completed => "finish",
                    })
                },
                async |r| {
                    events.lock().unwrap().push("deliver");
                    Ok(r)
                },
            )
            .await?;
        assert_eq!(events.into_inner().unwrap(), ["start", "deliver", "finish"]);
        assert_eq!(r.completion_token, "lease");
        assert_eq!(r.instance_id, "abc123");
        assert_eq!(r.task_id, 42);
        if name == "echo" {
            assert_eq!(
                serde_json::from_str::<Value>(&r.result.unwrap())?,
                json!("hello")
            )
        } else {
            let f = r.failure_details.unwrap();
            assert_eq!(f.error_type, "builtins.ValueError");
            assert_eq!(f.error_message, "boom");
            assert!(r.result.is_none())
        }
    }
    Ok(())
}

#[test]
fn legacy_serialization_warns_and_strips_nested_markers() -> Result<()> {
    let mut warnings = Vec::new();
    let mut warn = |message: &str| warnings.push(message.to_owned());
    let raw = shared::to_json(&json!({"a":1}), &mut warn)?;
    assert_eq!(
        shared::from_json::<Value>(&raw, &mut warn)?,
        Some(json!({"a":1}))
    );
    assert_eq!(shared::from_json::<i32>("42", &mut warn)?, Some(42));
    let nested = json!([{"__durabletask_autoobject__":true,"key":"value"}]);
    assert!(nested[0].get(shared::AUTO_SERIALIZED).is_some());
    assert_eq!(
        shared::from_json::<Value>(&nested.to_string(), &mut warn)?,
        Some(json!([{"key":"value"}]))
    );
    assert_eq!(warnings.len(), 4);
    assert!(warnings[0].contains("to_json"));
    assert!(
        warnings[1..]
            .iter()
            .all(|w| w.contains("from_json") && w.contains("DeprecationWarning"))
    );
    Ok(())
}

struct Wait(Option<&'static str>);
impl Workflow for Wait {
    const NAME: &'static str = "wait";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        if let Some(when) = self.0 {
            ctx.signal_entity_at(
                &EntityId::python("Recorder", "k")?,
                "ping",
                None,
                Some(when.parse()?),
            )?;
        }
        ctx.timer(Duration::from_secs(5))?;
        Ok(Value::Null)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("not registered")
    }
}
#[test]
fn delayed_python_signals_replay_in_utc() -> Result<()> {
    let mut decisions = Vec::new();
    for when in [
        "2030-01-01T12:00:00",
        "2030-01-01T12:00:00Z",
        "2030-01-01T13:00:00+01:00",
    ] {
        let r = durabletask::PythonExecutor::default().execute(&Wait(Some(when)), turn())?;
        let Some(Action::SendEntityMessage(message)) = &r.actions[0].orchestrator_action_type
        else {
            panic!()
        };
        let Some(Message::EntityOperationSignaled(s)) = &message.entity_message_type else {
            panic!()
        };
        assert_eq!(s.target_instance_id.as_deref(), Some("@recorder@k"));
        assert_eq!(s.scheduled_time.unwrap().seconds, 1893499200);
        decisions.push(s.clone());
    }
    assert_eq!(decisions[0], decisions[1]);
    assert_eq!(decisions[1], decisions[2]);
    Ok(())
}
#[test]
fn episode_closes_after_failed_snapshot_and_warns_on_an_illegal_yield() -> Result<()> {
    for reject in [true, false] {
        let mut closed = 0;
        let mut warnings = Vec::new();
        let r = replay_episode(
            &Wait(None),
            turn(),
            async { Ok(()) },
            |response| {
                assert_eq!(response.actions.len(), 1);
                if reject {
                    bail!("response failed")
                }
                Ok(response)
            },
            async |()| {
                closed += 1;
                Ok(if reject { Close::Done } else { Close::Yielded })
            },
            |stage, e| warnings.push((stage.to_owned(), e.to_string())),
        );
        assert_eq!(closed, 1);
        if reject {
            assert_eq!(r.unwrap_err().to_string(), "response failed");
            assert!(warnings.is_empty())
        } else {
            let r = r?;
            assert!(matches!(
                r.actions[0].orchestrator_action_type,
                Some(Action::CreateTimer(_))
            ));
            assert_eq!(warnings.len(), 1);
            assert!(warnings[0].0.contains("abc123") && warnings[0].0.contains("wait"));
            assert_eq!(warnings[0].1, "generator ignored GeneratorExit")
        }
    }
    Ok(())
}
fn scoped_episode() -> Result<()> {
    struct Guard(Arc<Mutex<Vec<&'static str>>>, &'static str);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.lock().unwrap().push(self.1)
        }
    }
    let drops = Arc::new(Mutex::new(Vec::new()));
    let weak = Arc::downgrade(&drops);
    let r = replay_episode(
        &Wait(None),
        turn(),
        async {
            let root = Guard(drops.clone(), "root");
            let child = Guard(drops.clone(), "resource");
            let (tx, rx) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                let _root = root;
                let _child = child;
                let _ = tx.send(());
                std::future::pending::<()>().await;
            });
            rx.await?;
            Ok(handle)
        },
        Ok,
        async |handle: tokio::task::JoinHandle<()>| {
            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
            Ok(Close::Done)
        },
        |_, e| panic!("{e}"),
    )?;
    assert_eq!(r.actions.len(), 1);
    assert!(matches!(
        r.actions[0].orchestrator_action_type,
        Some(Action::CreateTimer(_))
    ));
    assert_eq!(*drops.lock().unwrap(), ["resource", "root"]);
    drop(drops);
    assert!(weak.upgrade().is_none());
    Ok(())
}
#[test]
fn episode_releases_async_resources_inline_and_on_pool() -> Result<()> {
    scoped_episode()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()?;
    runtime.block_on(async { tokio::task::spawn_blocking(scoped_episode).await? })?;
    Ok(())
}

fn options(threshold: i32, cooldown: f64) -> Result<ChannelOptions> {
    let mut opts = ChannelOptions::new(Some("localhost:4001"), true)?;
    opts.client_policy = ClientPolicy::new(threshold, cooldown)?;
    opts.max_receive = Some(1234);
    opts.max_send = Some(4321);
    opts.metadata.insert("taskhub", "dev".parse()?);
    opts.add_interceptor(|mut req| {
        let hub = req
            .metadata()
            .get("taskhub")
            .cloned()
            .ok_or_else(|| Status::failed_precondition("missing hub"))?;
        req.metadata_mut().insert("x-copy", hub);
        Ok(req)
    });
    Ok(opts)
}
const READ: &str = "/TaskHubSidecarService/GetInstance";
#[tokio::test]
async fn lazy_client_preserves_interceptors_and_rejects_stale_failures() -> Result<()> {
    let default = AsyncClient::new(ChannelOptions::new(None, false)?);
    assert!(default.current().is_none());
    let first = default.channel()?;
    assert_eq!(first.options().uri(), "http://localhost:4001/");
    assert_eq!(first.options().client_policy, ClientPolicy::default());
    assert!(
        first
            .intercept(tonic::Request::new(()))?
            .metadata()
            .is_empty()
    );
    let client = AsyncClient::new(options(1, 0.0)?);
    let old = client.channel()?;
    let error = client
        .finish_unary::<()>(old.clone(), READ, Err(Status::unavailable("offline")))
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::Unavailable
    );
    let next = client.channel()?;
    assert!(!Arc::ptr_eq(&old, &next));
    assert!(Arc::ptr_eq(old.options(), next.options()));
    for c in [&old, &next] {
        assert_eq!(c.options().uri(), "https://localhost:4001/");
        assert_eq!(c.options().max_send, Some(4321));
        let request = c.intercept(tonic::Request::new(()))?;
        assert_eq!(request.metadata().get("taskhub").unwrap(), "dev");
        assert_eq!(request.metadata().get("x-copy").unwrap(), "dev");
    }
    assert!(
        client
            .finish_unary::<()>(old, READ, Err(Status::unavailable("stale")))
            .is_err()
    );
    assert!(Arc::ptr_eq(&next, &client.channel()?));
    assert_eq!(client.retired_count(), 1);
    client.finish_unary(next, READ, Ok(()))?;
    client.close();
    assert_eq!(client.retired_count(), 0);
    Ok(())
}
#[test]
fn blocking_generation_preserves_transport_through_cooldown() -> Result<()> {
    let original = BlockingClient::new(options(7, 0.0)?)?;
    let c = original.client().channel()?;
    assert_eq!(c.options().client_policy.threshold(), 7);
    assert_eq!(c.options().max_receive, Some(1234));
    assert_eq!(c.options().uri(), "https://localhost:4001/");
    assert_eq!(
        c.intercept(tonic::Request::new(()))?
            .metadata()
            .get("x-copy")
            .unwrap(),
        "dev"
    );
    original.close();
    let clock = Arc::new(AtomicUsize::new(0));
    let step = clock.clone();
    let base = Instant::now();
    let client = BlockingClient::with_clock(options(1, 30.0)?, move || {
        base + Duration::from_secs(step.load(Ordering::Relaxed) as u64)
    })?;
    for (at, replace) in [(100, true), (101, false), (131, true)] {
        clock.store(at, Ordering::Relaxed);
        let before = client.client().channel()?;
        let error = client
            .finish_unary::<()>(before.clone(), READ, Err(Status::unavailable("offline")))
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            Code::Unavailable
        );
        let after = client.client().channel()?;
        assert_eq!(!Arc::ptr_eq(&before, &after), replace);
        assert!(Arc::ptr_eq(before.options(), after.options()));
        assert_eq!(after.options().max_receive, Some(1234));
        assert_eq!(
            after
                .intercept(tonic::Request::new(()))?
                .metadata()
                .get("x-copy")
                .unwrap(),
            "dev"
        );
    }
    assert_eq!(client.client().retired_count(), 2);
    client.close();
    Ok(())
}

#[test]
fn version_policy_precedes_replay_and_distinguishes_abandonment() -> Result<()> {
    use durabletask::task_registry::FailureStrategy::{Fail, Reject};
    let worker = Worker::default();
    for (strategy, worker_version, allow) in [
        (VersionMatch::Strict, "1.0.0", true),
        (VersionMatch::Strict, "1.0rc1", false),
        (VersionMatch::CurrentOrOlder, "1.0.dev1", false),
        (VersionMatch::CurrentOrOlder, "1.0.post1", true),
        (VersionMatch::CurrentOrOlder, "1!0.1", true),
        (VersionMatch::CurrentOrOlder, "1.0+build.2", true),
        (VersionMatch::CurrentOrOlder, "Z-build", false),
        (VersionMatch::Any, "0", true),
    ] {
        let run = worker.start(registry(), Some((strategy, Some(worker_version))))?;
        let mut request = turn();
        request.past_events = std::mem::take(&mut request.new_events);
        let closed = std::cell::Cell::new(false);
        let result = run.replay_orchestration(
            &Wait(None),
            request,
            Reject,
            || {
                closed.set(true);
                Ok(())
            },
            &mut |_, _| {},
        )?;
        assert_eq!(closed.get(), allow, "{worker_version}");
        if allow {
            let response = result.expect("compatible registration");
            assert!(matches!(
                response.actions[0].orchestrator_action_type,
                Some(Action::CreateTimer(_))
            ));
        } else {
            assert!(result.is_none());
        }
    }
    let run = worker.start(registry(), Some((VersionMatch::Strict, Some("2.0"))))?;
    let mut request = turn();
    let Some(Event::ExecutionStarted(start)) = &mut request.new_events[1].event_type else {
        unreachable!()
    };
    start.input = Some("invalid JSON".into());
    let result = run
        .replay_orchestration(
            &Wait(None),
            request,
            Fail,
            || panic!("generator was never opened"),
            &mut |_, _| {},
        )?
        .unwrap();
    let Some(Action::CompleteOrchestration(end)) = &result.actions[0].orchestrator_action_type
    else {
        panic!("expected failure")
    };
    assert_eq!(result.actions.len(), 1);
    let details = end.failure_details.as_ref().unwrap();
    assert_eq!(details.error_type, "VersionMismatch");
    assert!(details.is_non_retriable);
    Ok(())
}

#[test]
fn queued_caller_acquires_both_locks_after_permanent_payload_failure() -> Result<()> {
    use durabletask::{
        entity_dispatch::EntityRegistry,
        executor_turns::{EntityTurn, EntityWorkflow},
        python_workflows::LocalHub,
        wire::OrchestrationStatus::{Completed, Failed, Running},
    };
    struct Critical;
    impl EntityWorkflow for Critical {
        const NAME: &'static str = "critical";
        fn run(&self, ctx: &mut Context<'_>, turn: &mut EntityTurn, mode: Value) -> Result<Value> {
            let members = [
                EntityId::python("counter", "a")?,
                EntityId::python("counter", "b")?,
            ];
            let grant = turn.acquire(ctx, &members)?;
            ctx.await_event(&grant)?;
            if mode == "next" {
                let result = turn
                    .call(ctx, &members[0], "get", None)?
                    .wait::<Value>(ctx)?;
                turn.release(ctx)?;
                return Ok(result);
            }
            ctx.wait_event("fail")?;
            let large = json!("x".repeat(1024));
            let result = match mode.as_str() {
                Some("call") => turn
                    .call(ctx, &members[0], "add", Some(&large))?
                    .wait::<Value>(ctx)?,
                Some("result") => large,
                Some("status") => {
                    ctx.set_status(large);
                    json!("done")
                }
                _ => bail!("unknown payload location"),
            };
            turn.release(ctx)?;
            Ok(result)
        }
    }

    for mode in ["call", "result", "status"] {
        let mut hub = LocalHub::new(
            prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            },
            64,
        )?;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let mut registry = EntityRegistry::default();
        registry.register("counter", move |ctx| {
            observed.lock().unwrap().push(ctx.operation().to_owned());
            Ok(Some(42))
        })?;
        hub.entities(registry)?;
        hub.register_entity_workflow_with_payloads(Critical, 100, 200)?;
        hub.start(Critical::NAME, "first", json!(mode))?;
        hub.start(Critical::NAME, "second", json!("next"))?;
        let members = [
            EntityId::python("counter", "a")?,
            EntityId::python("counter", "b")?,
        ];
        for id in &members {
            assert_eq!(hub.entity(id).unwrap().locked_by.as_deref(), Some("first"));
        }
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(
            hub.state("second").unwrap().orchestration_status,
            i32::from(Running)
        );
        let queued = hub.history("second").unwrap();
        assert!(
            queued
                .iter()
                .any(|e| matches!(&e.event_type,Some(Event::EventSent(s)) if s.name=="op"))
        );
        assert!(
            !queued
                .iter()
                .any(|e| matches!(&e.event_type, Some(Event::EventRaised(_))))
        );

        hub.raise("first", "fail", Value::Null)?;
        let failed = hub.state("first").unwrap();
        assert_eq!(failed.orchestration_status, i32::from(Failed), "{mode}");
        let details = failed.failure_details.as_ref().unwrap();
        assert_eq!(
            details.error_type,
            "durabletask.internal.exceptions.PayloadSizeExceededError"
        );
        assert!(details.is_non_retriable);
        assert!(failed.output.is_none() && failed.custom_status.is_none());
        let next = hub.state("second").unwrap();
        assert_eq!(
            next.orchestration_status,
            i32::from(Completed),
            "{:?}",
            next.failure_details
        );
        assert_eq!(next.output.as_deref(), Some("42"));
        assert_eq!(*calls.lock().unwrap(), ["get"]);
        for id in &members {
            assert!(hub.entity(id).unwrap().locked_by.is_none());
        }
        for owner in ["first", "second"] {
            let mut releases = hub
                .history(owner)
                .unwrap()
                .iter()
                .filter_map(|event| match &event.event_type {
                    Some(Event::EventSent(s)) if s.name == "release" => {
                        Some(s.instance_id.as_str())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            releases.sort_unstable();
            assert_eq!(releases, ["@counter@a", "@counter@b"]);
        }
    }
    Ok(())
}

#[test]
fn local_entity_payload_limits_are_scoped_to_the_registration() -> Result<()> {
    use durabletask::{
        executor_turns::{EntityTurn, EntityWorkflow},
        python_workflows::LocalHub,
    };
    struct Echo<const BOUNDED: bool>;
    impl<const BOUNDED: bool> EntityWorkflow for Echo<BOUNDED> {
        const NAME: &'static str = if BOUNDED { "bounded" } else { "ordinary" };
        fn run(&self, ctx: &mut Context<'_>, _: &mut EntityTurn, input: Value) -> Result<Value> {
            ctx.set_status(input.clone());
            Ok(input)
        }
    }
    let mut hub = LocalHub::new(
        prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        },
        64,
    )?;
    hub.register_entity_workflow_with_payloads(Echo::<true>, 100, 200)?;
    hub.register_entity_workflow(Echo::<false>)?;
    for (name, size) in [("bounded", 198), ("ordinary", 1024)] {
        let value = json!("z".repeat(size));
        hub.start(name, name, value.clone())?;
        let state = hub.state(name).unwrap();
        assert_eq!(state.output, Some(value.to_string()));
        assert_eq!(state.custom_status, state.output);
    }
    Ok(())
}

#[test]
fn delayed_signal_cannot_recreate_state_or_wake_a_reset_backend() -> Result<()> {
    use durabletask::{
        SignalEntityOptions, entity_dispatch::EntityRegistry, python_runtime::LocalSignalBackend,
    };
    let calls = Arc::new(Mutex::new(Vec::new()));
    let registry = || -> Result<EntityRegistry> {
        let mut registry = EntityRegistry::default();
        let recorded = Arc::clone(&calls);
        registry.register("recorder", move |ctx| {
            let n = ctx.input::<i64>()?;
            recorded.lock().unwrap().push(n);
            ctx.set_state(&(ctx.state::<i64>()?.unwrap_or_default() + n))?;
            Ok(None::<Value>)
        })?;
        Ok(registry)
    };
    let at = |seconds| prost_types::Timestamp { seconds, nanos: 0 };
    let id = EntityId::python("recorder", "k")?;
    let signal = |seconds, n| -> Result<SignalEntityRequest> {
        let mut request = SignalEntityOptions::default()
            .with_input(Some(json!(n)))?
            .into_request(&id, "ping")?;
        request.scheduled_time = Some(at(seconds));
        Ok(request)
    };
    let mut backend = LocalSignalBackend::new(at(0), 32, registry()?)?;
    let seed = backend.schedule(signal(1, 1)?)?;
    backend.wake(seed)?;
    assert_eq!(
        backend
            .hub()
            .entity(&id)
            .unwrap()
            .serialized_state
            .as_deref(),
        Some("1")
    );
    let stale = backend.schedule(signal(5, 100)?)?;
    backend.reset(at(2), registry()?)?;
    let current = backend.schedule(signal(5, 2)?)?;
    backend.wake(stale)?;
    assert!(backend.hub().entity(&id).is_none());
    assert_eq!(*calls.lock().unwrap(), [1]);
    backend.wake(current)?;
    assert_eq!(
        backend
            .hub()
            .entity(&id)
            .unwrap()
            .serialized_state
            .as_deref(),
        Some("2")
    );

    let earlier = backend.schedule(signal(6, 4)?)?;
    let later = backend.schedule(signal(7, 8)?)?;
    assert!(
        backend
            .reset(
                prost_types::Timestamp {
                    seconds: 5,
                    nanos: 1
                },
                registry()?
            )
            .is_err()
    );
    backend.wake(later)?;
    backend.wake(earlier)?;
    assert_eq!(*calls.lock().unwrap(), [1, 2, 4, 8]);
    assert_eq!(
        backend
            .hub()
            .entity(&id)
            .unwrap()
            .serialized_state
            .as_deref(),
        Some("14")
    );
    Ok(())
}
