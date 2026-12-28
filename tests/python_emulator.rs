//! Microsoft durabletask-python orchestration scenarios (MIT).
//! CI runs this target explicitly on an isolated Microsoft DTS emulator.
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, Context, HistoryQuery, PythonRetryPolicy, VersionMatch, Workflow,
    executor_turns::Activities as Group,
    python_runtime::{Activities, FilterMode, Worker},
    rollover::ContinueAsNew,
    start_request,
    wire::{
        OrchestrationStatus::{Completed, Failed, Pending, Running, Terminated},
        history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
        work_item::Request,
        *,
    },
    worker_filters::{Settlement, WorkerIntake, WorkerIo},
    worker_options::Registry,
};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use uuid::Uuid;

const LIMIT: Duration = Duration::from_secs(30);
const MAIN: &str = "python_emulator";
const OTHER: &str = "python_companion";
const PLUS: &str = "plus_one";
const BOOM: &str = "Kah-BOOOOM!!!";
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static HUB: AtomicUsize = AtomicUsize::new(0);

// DTS never offers a name to an unfiltered worker once any worker on that hub has
// filtered it. Give each case its own hub, as the originals use unique task names.
async fn isolate() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().await;
    HUB.fetch_add(1, SeqCst);
    guard
}

async fn emulator() -> Result<Client> {
    anyhow::ensure!(
        std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
        "emulator tests require CI"
    );
    Client::emulator(8080, &format!("case-{}", HUB.load(SeqCst))).await
}

async fn start(
    client: &mut Client,
    name: &str,
    version: Option<&str>,
    input: Option<Value>,
) -> Result<String> {
    let id = Uuid::new_v4().to_string();
    let request = start_request(&id, name, version, input)?;
    let scheduled = client.schedule(request).await?;
    ensure!(scheduled == id, "unexpected scheduled instance");
    Ok(id)
}

async fn completed(client: &mut Client, id: &str, name: &str) -> Result<OrchestrationState> {
    let state = client.wait(id, LIMIT).await?;
    assert_eq!(state.instance_id, id);
    assert_eq!(state.name, name);
    assert_eq!(
        state.orchestration_status,
        i32::from(Completed),
        "{:?}",
        state.failure_details
    );
    assert!(state.failure_details.is_none());
    Ok(state)
}

async fn history(client: &mut Client, id: &str) -> Result<Vec<Event>> {
    client
        .history(id, &HistoryQuery::new("", 0, 0)?)
        .await?
        .events
        .into_iter()
        .map(|event| event.event_type.context("missing history event"))
        .collect()
}

#[tokio::test]
async fn absent_payloads_status_and_purge() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for status in [None, Some("foobaz")] {
        let invoked = Cell::new(false);
        let flow = |ctx: &mut Context<'_>, _: Value| {
            invoked.set(true);
            if let Some(value) = status {
                ctx.set_status(json!(value));
            }
            Ok(Value::Null)
        };
        let mut request = start_request(&Uuid::new_v4().to_string(), MAIN, None, None)?;
        if status.is_none() {
            request.tags.insert("Tagged".into(), "true".into());
        }
        let id = client.schedule(request).await?;
        let state = serve(
            &flow,
            &Activities::default(),
            completed(&mut client, &id, MAIN),
        )
        .await?;
        assert!(invoked.get());
        assert_eq!(state.input, None);
        assert_eq!(state.output, None);
        assert_eq!(state.custom_status, status.map(|s| json!(s).to_string()));
        assert_eq!(client.purge(&id, false).await?.deleted_instance_count, 1);
        assert!(client.get(&id, true).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn sequential_activity_history() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for count in [1, 10] {
        let flow = |ctx: &mut Context<'_>, input: Value| {
            let mut values = vec![input];
            for _ in 0..count {
                let next = call(ctx, PLUS, values.last().cloned(), None)?;
                values.push(next);
            }
            if count == 1 {
                Ok(values.pop().unwrap())
            } else {
                Ok(Value::Array(values))
            }
        };
        let mut request = start_request(&Uuid::new_v4().to_string(), MAIN, None, Some(json!(1)))?;
        request
            .tags
            .insert("Orchestration".into(), "Sequence".into());
        let id = client.schedule(request).await?;
        let state = serve(&flow, &plus_one()?, completed(&mut client, &id, MAIN)).await?;
        assert_eq!(state.input.as_deref(), Some("1"));
        assert_eq!(state.custom_status, None);
        assert_eq!(
            state.output.as_deref(),
            Some(if count == 1 {
                "2"
            } else {
                "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]"
            })
        );
        let events = history(&mut client, &id).await?;
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::ExecutionStarted(_)))
        );
        activity_counts(&events, count);
    }
    Ok(())
}

#[tokio::test]
async fn shared_and_nested_activity_joins() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for (pattern, expected) in [
        ("shared", r#"[["A", "B"], ["A", "C"]]"#),
        ("duplicate", r#"["V", "V"]"#),
        ("precompleted_duplicate", r#"["V", "V"]"#),
        ("distinct", r#"["A", "B", "C"]"#),
        ("nested", r#"[["A", "B"], ["C"]]"#),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let mut activities = Activities::default();
        activities.register("echo", move |_, value| {
            observed.lock().unwrap().push(
                value
                    .as_ref()
                    .and_then(Value::as_str)
                    .context("echo input")?
                    .to_owned(),
            );
            Ok(value)
        })?;
        let flow = |ctx: &mut Context<'_>, _: Value| {
            let mut group = Group::new();
            if pattern == "precompleted_duplicate" {
                let v = group.schedule("echo", json!("V"), None);
                let mut active = group.start(ctx)?;
                let _first = active.wait(ctx, &v)?;
                let root = active.when_all(&[v.clone(), v])?;
                return active.wait(ctx, &root);
            }
            let root = if pattern == "duplicate" {
                let v = group.schedule("echo", json!("V"), None);
                group.when_all(&[v.clone(), v])?
            } else {
                let a = group.schedule("echo", json!("A"), None);
                let b = group.schedule("echo", json!("B"), None);
                let c = group.schedule("echo", json!("C"), None);
                if pattern == "distinct" {
                    group.when_all(&[a, b, c])?
                } else {
                    let left = group.when_all(&[a.clone(), b])?;
                    let right = if pattern == "shared" {
                        group.when_all(&[a, c])?
                    } else {
                        group.when_all(&[c])?
                    };
                    group.when_all(&[left, right])?
                }
            };
            group.wait(ctx, &root)
        };
        let id = start(&mut client, MAIN, None, None).await?;
        let state = serve(&flow, &activities, completed(&mut client, &id, MAIN)).await?;
        assert_eq!(state.output.as_deref(), Some(expected));
        let expected_calls = if matches!(pattern, "duplicate" | "precompleted_duplicate") {
            vec!["V"]
        } else {
            vec!["A", "B", "C"]
        };
        let mut recorded = calls.lock().unwrap().clone();
        recorded.sort();
        assert_eq!(recorded, expected_calls);
        activity_counts(&history(&mut client, &id).await?, expected_calls.len());
    }
    Ok(())
}

#[tokio::test]
async fn compensation_preserves_activity_cause() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let mut activities = Activities::default();
    activities.register("throw", |_, _| bail!(BOOM))?;
    let calls = counter(&mut activities, "compensate")?;
    let flow = |ctx: &mut Context<'_>, input: Value| {
        let error = call(ctx, "throw", Some(input), None).expect_err("throw succeeded");
        let Some(details) = Context::python_task_failure(&error) else {
            return Err(error);
        };
        for _ in 0..2 {
            call(ctx, "compensate", None, None)?;
        }
        Ok(json!(details.error_message))
    };
    let id = start(&mut client, MAIN, None, Some(json!(1))).await?;
    let state = serve(&flow, &activities, completed(&mut client, &id, MAIN)).await?;
    assert_eq!(state.output.as_deref(), Some(r#""Kah-BOOOOM!!!""#));
    assert_eq!(state.custom_status, None);
    assert_eq!(*calls.lock().unwrap(), 2);
    Ok(())
}

#[tokio::test]
async fn uuid_across_replay() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let mut activities = Activities::default();
    let calls = counter(&mut activities, "noop")?;
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let a = ctx.new_uuid()?;
        let b = ctx.new_uuid()?;
        call(ctx, "noop", None, None)?;
        Ok(json!([a, b, ctx.new_uuid()?]))
    };
    let id = start(&mut client, MAIN, None, None).await?;
    let state = serve(&flow, &activities, completed(&mut client, &id, MAIN)).await?;
    let values: [String; 3] =
        serde_json::from_str(state.output.as_deref().context("missing UUIDs")?)?;
    let mut unique = std::collections::HashSet::new();
    for value in values {
        assert!(unique.insert(Uuid::parse_str(&value)?));
    }
    assert_eq!(*calls.lock().unwrap(), 1);
    Ok(())
}

#[tokio::test]
async fn ordered_events_and_rollover() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let id = start(&mut client, MAIN, None, None).await?;
    for name in ["A", "B", "C"] {
        client
            .raise_event(&id, name, Some(json!(name.to_lowercase())))
            .await?;
    }
    let sequence = |ctx: &mut Context<'_>, _: Value| {
        Ok(json!([
            ctx.wait_event("A")?,
            ctx.wait_event("B")?,
            ctx.wait_event("C")?
        ]))
    };
    let state = serve(
        &sequence,
        &Activities::default(),
        completed(&mut client, &id, MAIN),
    )
    .await?;
    assert_eq!(state.output.as_deref(), Some(r#"["a", "b", "c"]"#));
    let results = RefCell::new(Vec::new());
    let rollover = |ctx: &mut Context<'_>, input: Value| {
        let value = ctx.wait_event("my_event")?;
        if !ctx.is_replaying() {
            results.borrow_mut().push(value.clone());
        }
        if input != json!(4) {
            ctx.continue_as_new(ContinueAsNew {
                input: Some(value),
                keep_events: true,
                new_version: None,
            })?;
            return Ok(Value::Null);
        }
        Ok(json!(*results.borrow()))
    };
    let id = start(&mut client, MAIN, None, Some(json!(0))).await?;
    for n in 1..=5 {
        client.raise_event(&id, "my_event", Some(json!(n))).await?;
    }
    let state = serve(
        &rollover,
        &Activities::default(),
        completed(&mut client, &id, MAIN),
    )
    .await?;
    assert_eq!(state.input.as_deref(), Some("4"));
    assert_eq!(state.output.as_deref(), Some("[1, 2, 3, 4, 5]"));
    Ok(())
}

#[tokio::test]
async fn approval_and_durable_timeout() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for cancel in [false, true] {
        for approve in [true, false] {
            let flow = |ctx: &mut Context<'_>, _: Value| {
                let mut race = ctx.race_timer("Approval", Duration::from_secs(3))?;
                if race.event().is_some() {
                    if cancel {
                        ensure!(race.cancel(ctx), "timer cancellation failed");
                    }
                    Ok(json!("approved"))
                } else {
                    Ok(json!("timed out"))
                }
            };
            let id = start(&mut client, MAIN, None, None).await?;
            if approve {
                client.raise_event(&id, "Approval", None).await?;
            }
            let state = serve(
                &flow,
                &Activities::default(),
                completed(&mut client, &id, MAIN),
            )
            .await?;
            assert_eq!(
                state.output.as_deref(),
                Some(if approve {
                    r#""approved""#
                } else {
                    r#""timed out""#
                })
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn chunked_timer_replays_every_interval() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let turns = Cell::new(0);
    let flow = |ctx: &mut Context<'_>, _: Value| {
        turns.set(turns.get() + 1);
        ctx.timer_with_limit(5_000_000_000, 2_000_000_000)?;
        Ok(json!("done"))
    };
    let id = start(&mut client, MAIN, None, None).await?;
    let state = serve(
        &flow,
        &Activities::default(),
        completed(&mut client, &id, MAIN),
    )
    .await?;
    assert_eq!(state.output.as_deref(), Some(r#""done""#));
    assert!(turns.get() >= 4);
    Ok(())
}

#[tokio::test]
async fn restart_runs_a_fresh_activity() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for new_id in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = calls.clone();
        let mut activities = Activities::default();
        activities.register("hello", move |identity, input| {
            observed
                .lock()
                .unwrap()
                .push(identity.instance_id.to_owned());
            Ok(Some(json!(format!(
                "Hello, {}!",
                input
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .context("missing greeting")?
            ))))
        })?;
        let flow = |ctx: &mut Context<'_>, _: Value| call(ctx, "hello", Some(json!("World")), None);
        let id = start(&mut client, MAIN, None, None).await?;
        let restarted = serve(&flow, &activities, async {
            let first = completed(&mut client, &id, MAIN).await?;
            assert_eq!(first.output.as_deref(), Some(r#""Hello, World!""#));
            let restarted = client.restart(&id, new_id).await?;
            assert_eq!(id != restarted, new_id);
            let second = completed(&mut client, &restarted, MAIN).await?;
            assert_eq!(second.output.as_deref(), Some(r#""Hello, World!""#));
            Ok(restarted)
        })
        .await?;
        assert_eq!(*calls.lock().unwrap(), [id, restarted]);
    }
    Ok(())
}

#[tokio::test]
async fn child_by_name_and_terminated_root() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for terminate in [false, true] {
        let calls = Cell::new(0);
        let parent = |ctx: &mut Context<'_>, _: Value| child(ctx, None);
        let companion = |ctx: &mut Context<'_>, _: Value| {
            calls.set(calls.get() + 1);
            if terminate {
                ctx.wait_event("my_event")
            } else {
                Ok(Value::Null)
            }
        };
        let id = start(&mut client, MAIN, None, None).await?;
        let child_id = format!("{id}-child");
        drive::<0, _>(
            &parent,
            Some(&companion),
            &Activities::default(),
            &Worker::default(),
            None,
            async {
                if terminate {
                    running(&mut client, &id).await?;
                    running(&mut client, &child_id).await?;
                    terminate_and_check(&mut client, &id, true).await?;
                    // Like the originals, this proves the root only. The pinned emulator
                    // leaves the child running, so the next two calls only clean up.
                    client.terminate(&child_id, None, false).await?;
                    client.wait(&child_id, LIMIT).await?;
                    client.purge(&id, true).await?;
                    assert!(client.get(&id, true).await?.is_none());
                } else {
                    completed(&mut client, &id, MAIN).await?;
                    assert_eq!(calls.get(), 1);
                }
                Ok(())
            },
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn terminate_waiting_instance() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let flow = |ctx: &mut Context<'_>, _: Value| ctx.wait_event("my_event");
    let id = start(&mut client, MAIN, None, None).await?;
    serve(&flow, &Activities::default(), async {
        running(&mut client, &id).await?;
        terminate_and_check(&mut client, &id, false).await
    })
    .await
}

#[tokio::test]
async fn send_event_survives_sender_replay() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let receiver = |ctx: &mut Context<'_>, _: Value| {
        Ok(json!([
            ctx.wait_event("Approval")?,
            ctx.wait_event("Approval")?
        ]))
    };
    let sender = |ctx: &mut Context<'_>, input: Value| {
        ctx.send_event(
            input.as_str().context("missing destination")?,
            "Approval",
            Some(&json!({"approved":true,"approver":"Ada"})),
        )?;
        ctx.timer(Duration::from_millis(50))?;
        Ok(json!("sent"))
    };
    let id = start(&mut client, MAIN, None, None).await?;
    drive::<0, _>(
        &receiver,
        Some(&sender),
        &Activities::default(),
        &Worker::default(),
        None,
        async {
            running(&mut client, &id).await?;
            let source = start(&mut client, OTHER, None, Some(json!(id))).await?;
            let sent = completed(&mut client, &source, OTHER).await?;
            assert_eq!(sent.output.as_deref(), Some(r#""sent""#));
            client
                .raise_event(&id, "Approval", Some(json!("client")))
                .await?;
            let result = completed(&mut client, &id, MAIN).await?;
            assert_eq!(
                result.output.as_deref(),
                Some(r#"[{"approved": true, "approver": "Ada"}, "client"]"#)
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn missing_finished_and_self_targets() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let received = Cell::new(0);
    let sent = Cell::new(0);
    let missing = Uuid::new_v4().to_string();
    let receiver = |_: &mut Context<'_>, _: Value| {
        received.set(received.get() + 1);
        Ok(json!("completed"))
    };
    let sender = |ctx: &mut Context<'_>, input: Value| {
        sent.set(sent.get() + 1);
        for target in [
            input.as_str().context("missing destination")?,
            missing.as_str(),
            ctx.instance_id,
        ] {
            ctx.send_event(target, "Ignored", None)?;
        }
        Ok(Value::Null)
    };
    let id = start(&mut client, MAIN, None, None).await?;
    drive::<0, _>(
        &receiver,
        Some(&sender),
        &Activities::default(),
        &Worker::default(),
        None,
        async {
            completed(&mut client, &id, MAIN).await?;
            let source = start(&mut client, OTHER, None, Some(json!(id))).await?;
            completed(&mut client, &source, OTHER).await?;
            assert!(client.get(&missing, true).await?.is_none());
            assert_eq!((received.get(), sent.get()), (1, 1));
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn nested_retry_attempts() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    {
        let policy = PythonRetryPolicy {
            first_interval: Duration::from_secs(1),
            max_attempts: 3,
            backoff_coefficient: 1.0,
            max_interval: Some(Duration::from_secs(10)),
            timeout: Some(Duration::from_secs(30)),
        };
        let mut activities = Activities::default();
        let calls = Arc::new(Mutex::new(0));
        let observed = calls.clone();
        activities.register("throw", move |_, _| {
            *observed.lock().unwrap() += 1;
            bail!(BOOM)
        })?;
        let children = Cell::new(0);
        let companion = |ctx: &mut Context<'_>, _: Value| {
            if !ctx.is_replaying() {
                children.set(children.get() + 1);
            }
            call(ctx, "throw", None, Some(&policy))
        };
        let parent = |ctx: &mut Context<'_>, _: Value| child(ctx, Some(&policy));
        let id = start(&mut client, MAIN, None, None).await?;
        let state = drive::<0, _>(
            &parent,
            Some(&companion),
            &activities,
            &Worker::default(),
            None,
            client.wait(&id, LIMIT),
        )
        .await?;
        assert_eq!(state.orchestration_status, i32::from(Failed));
        let failure = state.failure_details.context("missing failure")?;
        assert_eq!(failure.error_type, "durabletask.task.TaskFailedError");
        assert!(
            failure
                .error_message
                .starts_with("Sub-orchestration task #1 failed:")
        );
        assert!(
            failure
                .error_message
                .ends_with("Activity task #1 failed: Kah-BOOOOM!!!")
        );
        assert!(failure.stack_trace.is_some());
        assert_eq!(*calls.lock().unwrap(), 9);
        assert_eq!(children.get(), 3);
    }
    Ok(())
}

#[tokio::test]
async fn activity_filter_modes() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, input: Value| call(ctx, PLUS, Some(input), None);
    for (input, expected) in [(5, "6"), (10, "11"), (7, "8"), (3, "4")] {
        let _guard = isolate().await;
        let mut client = emulator().await?;
        let worker = Worker::default();
        match input {
            5 => worker.set_filters(FilterMode::Automatic)?,
            10 => worker.set_filters(explicit(MAIN, &[], true))?,
            3 => {
                worker.set_filters(FilterMode::Automatic)?;
                worker.set_filters(FilterMode::Off)?;
            }
            _ => {}
        }
        let id = start(&mut client, MAIN, None, Some(json!(input))).await?;
        let result = drive::<0, _>(
            &flow,
            None,
            &plus_one()?,
            &worker,
            None,
            completed(&mut client, &id, MAIN),
        )
        .await?;
        assert_eq!(result.output.as_deref(), Some(expected));
    }
    Ok(())
}

#[tokio::test]
async fn name_filter_leaves_registered_work_pending() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let worker = Worker::default();
    worker.set_filters(explicit(OTHER, &[], true))?;
    let flow = |ctx: &mut Context<'_>, input: Value| call(ctx, PLUS, Some(input), None);
    let other = |_: &mut Context<'_>, _: Value| Ok(json!("other"));
    let blocked = start(&mut client, MAIN, None, Some(json!(1))).await?;
    let control = start(&mut client, OTHER, None, None).await?;
    drive::<0, _>(&flow, Some(&other), &plus_one()?, &worker, None, async {
        let state = completed(&mut client, &control, OTHER).await?;
        assert_eq!(state.output.as_deref(), Some(r#""other""#));
        pending(&mut client, &blocked).await
    })
    .await?;
    // The hub now withholds the filtered activity from an unfiltered worker.
    worker.set_filters(explicit(MAIN, &[], true))?;
    let drained = drive::<0, _>(
        &flow,
        None,
        &plus_one()?,
        &worker,
        None,
        completed(&mut client, &blocked, MAIN),
    )
    .await?;
    assert_eq!(drained.output.as_deref(), Some("2"));
    Ok(())
}

#[tokio::test]
async fn strict_and_explicit_version_selection() -> Result<()> {
    let guard = isolate().await;
    let mut client = emulator().await?;
    let version = |ctx: &mut Context<'_>, _: Value| Ok(json!(ctx.version()));
    let id = start(&mut client, MAIN, Some("2.5.0"), None).await?;
    let state = drive::<25, _>(
        &version,
        None,
        &Activities::default(),
        &Worker::default(),
        Some(VersionMatch::CurrentOrOlder),
        completed(&mut client, &id, MAIN),
    )
    .await?;
    assert_eq!(state.output.as_deref(), Some(r#""2.5.0""#));
    let flow =
        |_: &mut Context<'_>, input: Value| Ok(json!(input.as_i64().context("integer")? + 1));
    let worker = Worker::default();
    worker.set_filters(FilterMode::Automatic)?;
    let id = start(&mut client, MAIN, Some("2.0"), Some(json!(10))).await?;
    let state = drive::<2, _>(
        &flow,
        None,
        &Activities::default(),
        &worker,
        Some(VersionMatch::Strict),
        completed(&mut client, &id, MAIN),
    )
    .await?;
    assert_eq!(state.output.as_deref(), Some("11"));
    drop(guard);
    for (rejected, input) in [(Some("1.0"), 5), (None, 1), (Some("2.0"), 1)] {
        let _guard = isolate().await;
        let mut client = emulator().await?;
        let blocked = start(&mut client, MAIN, rejected, Some(json!(input))).await?;
        let custom = rejected == Some("2.0");
        let control = start(
            &mut client,
            MAIN,
            Some(if custom { "3.0" } else { "2.0" }),
            Some(json!(input)),
        )
        .await?;
        let check = async {
            let result = completed(&mut client, &control, MAIN).await?;
            assert_eq!(result.output, Some((input + 1).to_string()));
            pending(&mut client, &blocked).await
        };
        if custom {
            worker.set_filters(explicit(MAIN, &["3.0"], false))?;
            drive::<3, _>(&flow, None, &Activities::default(), &worker, None, check).await?;
        } else {
            drive::<2, _>(
                &flow,
                None,
                &Activities::default(),
                &worker,
                Some(VersionMatch::Strict),
                check,
            )
            .await?;
        }
        let drain = completed(&mut client, &blocked, MAIN);
        let free = Worker::default();
        free.set_filters(explicit(MAIN, rejected.as_slice(), false))?;
        let activities = Activities::default();
        match rejected {
            Some("1.0") => drive::<1, _>(&flow, None, &activities, &free, None, drain).await?,
            Some("2.0") => drive::<2, _>(&flow, None, &activities, &free, None, drain).await?,
            _ => drive::<0, _>(&flow, None, &activities, &free, None, drain).await?,
        };
    }
    Ok(())
}

fn activity_counts(events: &[Event], count: usize) {
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::TaskScheduled(_)))
            .count(),
        count
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::TaskCompleted(_)))
            .count(),
        count
    );
}

async fn running(client: &mut Client, id: &str) -> Result<()> {
    assert_eq!(
        client.wait_started(id, LIMIT).await?.orchestration_status,
        i32::from(Running)
    );
    Ok(())
}

async fn pending(client: &mut Client, id: &str) -> Result<()> {
    let state = client
        .get(id, true)
        .await?
        .context("missing excluded orchestration")?;
    assert_eq!(state.orchestration_status, i32::from(Pending));
    Ok(())
}

async fn terminate_and_check(client: &mut Client, id: &str, recursive: bool) -> Result<()> {
    client
        .terminate(id, Some(json!("some reason for termination")), recursive)
        .await?;
    let result = client.wait(id, LIMIT).await?;
    assert_eq!(result.orchestration_status, i32::from(Terminated));
    assert_eq!(
        result.output.as_deref(),
        Some(r#""some reason for termination""#)
    );
    Ok(())
}

fn plus_one() -> Result<Activities> {
    let mut activities = Activities::default();
    activities.register(PLUS, |_, input| {
        Ok(Some(json!(
            input
                .as_ref()
                .and_then(Value::as_i64)
                .context("expected integer")?
                + 1
        )))
    })?;
    Ok(activities)
}

fn counter(activities: &mut Activities, name: &str) -> Result<Arc<Mutex<usize>>> {
    let calls = Arc::new(Mutex::new(0));
    let observed = calls.clone();
    activities.register(name, move |_, _| {
        *observed.lock().unwrap() += 1;
        Ok(None)
    })?;
    Ok(calls)
}

fn call(
    ctx: &mut Context<'_>,
    name: &str,
    input: Option<Value>,
    retry: Option<&PythonRetryPolicy>,
) -> Result<Value> {
    let mut action = ScheduleTaskAction {
        name: name.into(),
        input: input.map(|v| v.to_string()),
        ..Default::default()
    };
    if name == PLUS {
        action.tags.insert("Activity".into(), "PlusOne".into());
    }
    durabletask::python_task_site!(ctx.python_call::<Value>(
        Action::ScheduleTask(action),
        retry,
        None,
        None
    ))?
    .context("activity interrupted")
}

fn child(ctx: &mut Context<'_>, retry: Option<&PythonRetryPolicy>) -> Result<Value> {
    let action = Action::CreateSubOrchestration(CreateSubOrchestrationAction {
        name: OTHER.into(),
        instance_id: format!("{}-child", ctx.instance_id),
        ..Default::default()
    });
    durabletask::python_task_site!(ctx.python_call::<Value>(action, retry, None, None))?
        .context("child interrupted")
}

fn explicit(name: &str, versions: &[&str], activity: bool) -> FilterMode {
    FilterMode::Explicit(Arc::new(WorkItemFilters {
        orchestrations: vec![OrchestrationFilter::new(name, versions)],
        activities: if activity {
            vec![ActivityFilter::new(PLUS, &[])]
        } else {
            vec![]
        },
        entities: vec![],
    }))
}

type Body<'a> = dyn Fn(&mut Context<'_>, Value) -> Result<Value> + 'a;
struct Registration<'a, const VERSION_ID: u8, const COMPANION: bool>(&'a Body<'a>);

impl<const V: u8, const SECOND: bool> Workflow for Registration<'_, V, SECOND> {
    const NAME: &'static str = if SECOND { OTHER } else { MAIN };
    const VERSION: &'static str = match V {
        0 => "",
        1 => "1.0",
        2 => "2.0",
        3 => "3.0",
        25 => "2.5.0",
        100 => "1.0.0",
        _ => panic!("unsupported registration"),
    };
    const ACTIVITIES: &'static [&'static str] =
        &[PLUS, "echo", "noop", "hello", "throw", "compensate"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("Python activities require the activity dispatcher")
    }
}

async fn serve<T>(
    flow: &Body<'_>,
    activities: &Activities,
    client: impl Future<Output = Result<T>>,
) -> Result<T> {
    drive::<0, _>(flow, None, activities, &Worker::default(), None, client).await
}

// Poll the client while receiving work. Once received, finish the settlement
// before observing the client's result, even when that result ends the test.
async fn drive<const V: u8, T>(
    flow: &Body<'_>,
    companion: Option<&Body<'_>>,
    activities: &Activities,
    worker: &Worker,
    strategy: Option<VersionMatch>,
    client: impl Future<Output = Result<T>>,
) -> Result<T> {
    drive_with_close::<V, _>(
        flow,
        companion,
        activities,
        worker,
        strategy,
        || Ok(()),
        client,
    )
    .await
}

async fn drive_with_close<const V: u8, T>(
    flow: &Body<'_>,
    companion: Option<&Body<'_>>,
    activities: &Activities,
    worker: &Worker,
    strategy: Option<VersionMatch>,
    mut close: impl FnMut() -> Result<()>,
    client: impl Future<Output = Result<T>>,
) -> Result<T> {
    use durabletask::task_registry::FailureStrategy;
    let version = Registration::<V, false>::VERSION;
    let mut names = vec![(MAIN, version)];
    if companion.is_some() {
        names.push((OTHER, ""));
    }
    let tasks: Vec<_> = Registration::<V, false>::ACTIVITIES
        .iter()
        .map(|&name| (name, ""))
        .collect();
    let registry = Registry {
        orchestrations: &names,
        activities: &tasks,
        entities: &[],
    };
    let run = worker.start(registry, strategy.map(|s| (s, Some(version))))?;
    let process = async {
        let mut connection = emulator().await?;
        let mut stream = connection
            .open(
                &Uuid::new_v4().to_string(),
                run.request().clone(),
                Default::default(),
            )
            .await?;
        tokio::pin!(client);
        loop {
            let item = tokio::select! {
                result = &mut client => return result,
                next = Client::receive(&mut stream, Default::default()) => next?.context("worker stream closed")?,
            };
            let token = item.completion_token;
            match item.request.context("missing delivery")? {
                Request::HealthPing(_) => continue,
                Request::ActivityRequest(request) => {
                    activities
                        .dispatch(
                            &request,
                            token,
                            |_, _| {},
                            async |response| {
                                connection.settle(Settlement::Activity(response)).await
                            },
                        )
                        .await?;
                }
                Request::OrchestratorRequest(request) => {
                    ensure!(!token.is_empty(), "missing completion token");
                    let request = connection
                        .prepare_orchestrator_request(
                            request,
                            Default::default(),
                            Default::default(),
                        )
                        .await?;
                    let name = request
                        .past_events
                        .iter()
                        .chain(&request.new_events)
                        .find_map(|e| match &e.event_type {
                            Some(Event::ExecutionStarted(start)) => Some(start.name.as_str()),
                            _ => None,
                        })
                        .context("execution start missing")?;
                    let mut log =
                        |stage: &str, error: &anyhow::Error| eprintln!("{stage}: {error:#}");
                    let mut response = match name {
                        MAIN => run.replay_orchestration(
                            &Registration::<V, false>(flow),
                            request,
                            FailureStrategy::Fail,
                            &mut close,
                            &mut log,
                        )?,
                        OTHER => run.replay_orchestration(
                            &Registration::<0, true>(companion.context("unexpected companion")?),
                            request,
                            FailureStrategy::Fail,
                            || Ok(()),
                            &mut log,
                        )?,
                        _ => bail!("unexpected orchestration {name}"),
                    }
                    .context("orchestration unexpectedly rejected")?;
                    response.completion_token = token;
                    connection
                        .settle(Settlement::Orchestration(response))
                        .await?;
                }
                _ => bail!("unexpected entity work on isolated emulator"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), process).await?
}

#[tokio::test]
async fn entity_subscription_and_persisted_counter() -> Result<()> {
    use durabletask::{EntityId, entity_dispatch::EntityRegistry};
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let mut registry = EntityRegistry::default();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = calls.clone();
    registry.register::<()>("counter", move |ctx| {
        ensure!(ctx.operation() == "add", "expected add");
        let value = ctx.state::<i64>()?.unwrap_or_default() + ctx.input::<i64>()?;
        ctx.set_state(&value)?;
        observed.lock().unwrap().push("counter");
        Ok(None)
    })?;
    for name in ["allowedentity", "blockedentity"] {
        let observed = calls.clone();
        registry.register::<()>(name, move |ctx| {
            ensure!(ctx.operation() == "ping", "expected ping");
            observed.lock().unwrap().push(name);
            Ok(None)
        })?;
    }
    let id = |name| EntityId::python(name, &Uuid::new_v4().to_string());
    let counter = id("counter")?;
    client
        .signal_entity(
            &counter,
            "add",
            &Uuid::new_v4().to_string(),
            Some(json!(10)),
        )
        .await?;
    settle_entity(&registry, "counter").await?;
    let state = client
        .get_entity(&counter, true)
        .await?
        .context("counter missing")?;
    assert_eq!(state.serialized_state.as_deref(), Some("10"));
    for name in ["blockedentity", "allowedentity"] {
        client
            .signal_entity(&id(name)?, "ping", &Uuid::new_v4().to_string(), None)
            .await?;
    }
    settle_entity(&registry, "allowedentity").await?;
    assert_eq!(*calls.lock().unwrap(), ["counter", "allowedentity"]);
    settle_entity(&registry, "blockedentity").await?;
    assert_eq!(
        *calls.lock().unwrap(),
        ["counter", "allowedentity", "blockedentity"]
    );
    Ok(())
}

async fn settle_entity(
    registry: &durabletask::entity_dispatch::EntityRegistry,
    name: &str,
) -> Result<()> {
    let worker = Worker::default();
    worker.set_filters(FilterMode::Explicit(Arc::new(WorkItemFilters {
        entities: vec![EntityFilter::new(name)?],
        ..Default::default()
    })))?;
    let run = worker.start(
        Registry {
            orchestrations: &[],
            activities: &[],
            entities: &["counter", "allowedentity", "blockedentity"],
        },
        None,
    )?;
    let receive = async {
        let mut connection = emulator().await?;
        let mut stream = connection
            .open(
                &Uuid::new_v4().to_string(),
                run.request().clone(),
                Default::default(),
            )
            .await?;
        loop {
            let item = Client::receive(&mut stream, Default::default())
                .await?
                .context("entity stream closed")?;
            if matches!(&item.request, Some(Request::HealthPing(_))) {
                continue;
            }
            let settlement = Settlement::execute_entity(item, registry)?;
            let accepted =
                matches!(&settlement,Settlement::Entity(batch) if batch.failure_details.is_none());
            connection.settle(settlement).await?;
            ensure!(accepted, "entity batch failed");
            return Ok(());
        }
    };
    tokio::time::timeout(LIMIT, receive).await?
}

#[tokio::test]
async fn suspension_defers_input_and_preserves_reasons() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for reasons in [false, true] {
        let replayed = tokio::sync::Notify::new();
        let flow = |ctx: &mut Context<'_>, _: Value| {
            if ctx.is_replaying() {
                replayed.notify_one();
            }
            ctx.wait_event("my_event")
        };
        let id = start(&mut client, MAIN, None, None).await?;
        serve(&flow, &Activities::default(), async {
            running(&mut client, &id).await?;
            client
                .suspend(&id, reasons.then(|| "maintenance".into()))
                .await?;
            let mut state = client
                .get(&id, true)
                .await?
                .context("missing suspended instance")?;
            if state.orchestration_status == i32::from(Running) {
                // The stream driver finishes the replay acknowledgement before polling us again.
                replayed.notified().await;
                state = client
                    .get(&id, true)
                    .await?
                    .context("instance missing after replay")?;
            }
            assert_eq!(
                state.orchestration_status,
                i32::from(OrchestrationStatus::Suspended)
            );
            client.raise_event(&id, "my_event", Some(json!(42))).await?;
            // Only expiration passes. A transport error or early completion fails.
            assert!(
                tokio::time::timeout(Duration::from_secs(3), client.wait(&id, LIMIT))
                    .await
                    .is_err()
            );
            client
                .resume(&id, reasons.then(|| "maintenance complete".into()))
                .await?;
            let result = completed(&mut client, &id, MAIN).await?;
            assert_eq!(result.output.as_deref(), Some("42"));
            if reasons {
                let events = history(&mut client, &id).await?;
                let controls: Vec<_> = events
                    .iter()
                    .filter_map(|event| match event {
                        Event::ExecutionSuspended(e) => Some(("suspend", e.input.as_deref())),
                        Event::ExecutionResumed(e) => Some(("resume", e.input.as_deref())),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    controls,
                    [
                        ("suspend", Some("maintenance")),
                        ("resume", Some("maintenance complete"))
                    ]
                );
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn version_failures_commit_before_workflow_invocation() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    for (strategy, requested, reason) in [
        (
            VersionMatch::Strict,
            "2.0.0",
            "does not match the worker version",
        ),
        (
            VersionMatch::CurrentOrOlder,
            "1.1.0",
            "is greater than the worker version",
        ),
    ] {
        for input in [None, Some(json!(1))] {
            let invoked = Cell::new(false);
            let flow = |ctx: &mut Context<'_>, input: Value| {
                invoked.set(true);
                if input.is_null() {
                    Ok(json!("done"))
                } else {
                    call(ctx, PLUS, Some(input), None)
                }
            };
            let id = start(&mut client, MAIN, Some(requested), input).await?;
            let state = drive::<100, _>(
                &flow,
                None,
                &plus_one()?,
                &Worker::default(),
                Some(strategy),
                client.wait(&id, LIMIT),
            )
            .await?;
            assert_eq!(state.orchestration_status, i32::from(Failed));
            assert!(!invoked.get());
            let details = state.failure_details.context("missing version failure")?;
            assert_eq!(details.error_type, "VersionMismatch");
            assert!(details.is_non_retriable);
            assert!(details.error_message.contains(reason));
            assert!(details.error_message.contains(requested));
            assert!(details.error_message.contains("1.0.0"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn invalid_result_commits_python_object_details() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let flow = |ctx: &mut Context<'_>, _: Value| {
        // A compound key cannot be represented as a JSON object key.
        let output = std::collections::BTreeMap::from([((1, 2), "This is not JSON serializable")]);
        ctx.complete_python_with(
            || Ok(serde_json::to_value(&output)?),
            || format!("{output:?}"),
        )
    };
    let id = start(&mut client, MAIN, None, None).await?;
    let state = serve(&flow, &Activities::default(), client.wait(&id, LIMIT)).await?;
    assert_eq!(state.name, MAIN);
    assert_eq!(state.instance_id, id);
    assert_eq!(state.orchestration_status, i32::from(Failed));
    let details = state.failure_details.context("missing encoding failure")?;
    assert_eq!(
        details.error_type,
        "durabletask.internal.json_encode_output_exception.JsonEncodeOutputException"
    );
    assert!(
        details
            .error_message
            .starts_with("The orchestration result could not be encoded. Object details:")
    );
    assert!(
        details
            .error_message
            .contains("This is not JSON serializable")
    );
    Ok(())
}

#[tokio::test]
async fn unexpected_exit_preserves_single_slot_for_next_dispatch() -> Result<()> {
    use durabletask::{dispatch_recovery::Exception, python_runtime::ConcurrencyOptions};
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let worker = Worker::new(Arc::new(ConcurrencyOptions {
        orchestrations: 1,
        threads: 1,
        ..Default::default()
    }))?;
    for (encoding, message) in [
        (false, "deterministic teardown failure"),
        (true, "output serialization exited"),
    ] {
        let exit =
            || Exception::unexpected("workflows.TeardownExit", message, "workflow callback").into();
        let failing = |ctx: &mut Context<'_>, _: Value| {
            if encoding {
                ctx.complete_python_with(
                    || Err(exit()),
                    || panic!("unexpected exit should retain its identity"),
                )
            } else {
                call(ctx, "noop", None, None)
            }
        };
        let healthy = |_: &mut Context<'_>, _: Value| Ok(json!("healthy"));
        let mut activities = Activities::default();
        let calls = counter(&mut activities, "noop")?;
        let id = start(&mut client, MAIN, None, None).await?;
        drive_with_close::<0, _>(
            &failing,
            Some(&healthy),
            &activities,
            &worker,
            None,
            || {
                if encoding { Ok(()) } else { Err(exit()) }
            },
            async {
                let failed = client.wait(&id, LIMIT).await?;
                assert_eq!(failed.orchestration_status, i32::from(Failed));
                let details = failed.failure_details.context("unexpected exit lost")?;
                assert!(details.error_type.ends_with(".TeardownExit"));
                assert_eq!(details.error_message, message);
                let next = start(&mut client, OTHER, None, None).await?;
                let result = completed(&mut client, &next, OTHER).await?;
                assert_eq!(result.output.as_deref(), Some(r#""healthy""#));
                assert_eq!(*calls.lock().unwrap(), 0);
                Ok(())
            },
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn retry_timeout_preserves_four_attempts_and_original_failure() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let mut activities = Activities::default();
    let count = Arc::new(Mutex::new(0));
    let observed = count.clone();
    activities.register("throw", move |_, _| {
        *observed.lock().unwrap() += 1;
        bail!(BOOM)
    })?;
    let flow = |ctx: &mut Context<'_>, _: Value| {
        call(
            ctx,
            "throw",
            None,
            Some(&PythonRetryPolicy {
                first_interval: Duration::from_secs(1),
                max_attempts: 5,
                backoff_coefficient: 2.0,
                max_interval: Some(Duration::from_secs(10)),
                timeout: Some(Duration::from_secs(14)),
            }),
        )
    };
    let id = start(&mut client, MAIN, None, None).await?;
    let state = serve(&flow, &activities, client.wait(&id, LIMIT)).await?;
    assert_eq!(state.orchestration_status, i32::from(Failed));
    let failure = state.failure_details.context("missing retry failure")?;
    assert_eq!(failure.error_type, "durabletask.task.TaskFailedError");
    assert!(
        failure
            .error_message
            .ends_with("Activity task #1 failed: Kah-BOOOOM!!!")
    );
    assert!(failure.stack_trace.is_some());
    assert_eq!(*count.lock().unwrap(), 4);
    Ok(())
}

#[tokio::test]
async fn ten_children_fan_out_and_complete_thirty_activities() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let parent = |ctx: &mut Context<'_>, input: Value| {
        let mut group = Group::new();
        let mut children = Vec::new();
        for index in 0..input.as_u64().context("child count")? {
            children.push(group.schedule_child(
                OTHER,
                &format!("{}-{index}", ctx.instance_id),
                json!(3),
                None,
            )?);
        }
        let root = group.when_all(&children)?;
        group.wait(ctx, &root)?;
        Ok(Value::Null)
    };
    let child = |ctx: &mut Context<'_>, input: Value| {
        for _ in 0..input.as_u64().context("activity count")? {
            call(ctx, "noop", None, None)?;
        }
        Ok(Value::Null)
    };
    let mut activities = Activities::default();
    let calls = counter(&mut activities, "noop")?;
    let id = start(&mut client, MAIN, None, Some(json!(10))).await?;
    drive::<0, _>(
        &parent,
        Some(&child),
        &activities,
        &Worker::default(),
        None,
        completed(&mut client, &id, MAIN),
    )
    .await?;
    let events = history(&mut client, &id).await?;
    let mut launched = std::collections::HashSet::new();
    let mut finished = 0;
    for event in events {
        match event {
            Event::SubOrchestrationInstanceCreated(start) => {
                assert!(launched.insert(start.instance_id));
            }
            Event::SubOrchestrationInstanceCompleted(_) => {
                assert_eq!(launched.len(), 10);
                finished += 1;
            }
            _ => {}
        }
    }
    assert_eq!(finished, 10);
    assert_eq!(*calls.lock().unwrap(), 30);
    Ok(())
}

#[tokio::test]
async fn either_external_event_can_win_and_cancel_its_competitor() -> Result<()> {
    let _guard = isolate().await;
    let mut client = emulator().await?;
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let (winner, waits) = ctx.race_external_events(&["Approve", "Reject"])?;
        ensure!(waits[1 - winner].cancel(), "losing wait already consumed");
        Ok(if winner == 0 {
            json!("approved")
        } else {
            json!("rejected")
        })
    };
    for (event, expected) in [("Approve", r#""approved""#), ("Reject", r#""rejected""#)] {
        let id = start(&mut client, MAIN, None, None).await?;
        client.raise_event(&id, event, None).await?;
        let state = serve(
            &flow,
            &Activities::default(),
            completed(&mut client, &id, MAIN),
        )
        .await?;
        assert_eq!(state.output.as_deref(), Some(expected));
    }
    Ok(())
}
