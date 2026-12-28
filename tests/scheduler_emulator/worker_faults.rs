//! A faulty executor in a reconnecting `Session` against the real scheduler.
//!
//! Failure modes:
//!
//! 1. An executor error completes or loses the item. The scheduler must send
//!    the same item again, not before the one second that the worker waits.
//! 2. The error stops the worker, or the host never learns about it.
//! 3. A panic stops the worker, or a panicked turn or activity comes back.
//!    A panicked entity batch does come back, as in Go: the scheduler retries
//!    a failure of the whole batch. Its signal must not be lost, and other
//!    work must complete while the executor still panics.
//! 4. The panic of one kind of work fails another kind, or the panic text
//!    reaches the stored instance.
//! 5. The next instance on the same worker does not complete.
//!
//! 6. A workflow whose code changed stops the worker, comes back without end,
//!    or stays open. It must fail, and the other instances must complete.
//! 7. A permanent refusal runs again under a retry policy, or loses its marker
//!    when the workflow passes it on.
//!
//! A failed token refresh has no case here: the emulator takes no token. The
//! managed proof injects that failure on the Azure service.
use super::{Status, Uuid, WAIT, WorkerExit, check, emulator, isolate, timeout, worker_run};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, EntityId, SignalEntityOptions,
    failure_properties::PermanentError,
    retry_policy::RetryPolicy,
    session_recovery::{Session, SessionObserver},
    start_request,
    streamed_history::WorkerLimits,
    task_registry::TaskRegistry,
    wire::{WorkItem, work_item::Request},
    worker_filters::{Admission, Settlement},
    worker_options::{Registry, Selection, WorkerOptions},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const FLOW: &str = "FaultFlow";
const WORK: &str = "FaultWork";
const OTHER: &str = "FaultOther";
const REFUSE: &str = "FaultRefuse";
const ENTITY: &str = "faultentity";
const SECRET: &str = "client 4711";

#[derive(Clone, Default)]
struct Errors(Arc<Mutex<Vec<String>>>);
impl SessionObserver for Errors {
    fn executor_error(&self, error: &anyhow::Error) {
        self.0.lock().expect("errors").push(error.to_string());
    }
}

fn registry() -> Result<TaskRegistry> {
    let mut tasks = TaskRegistry::default();
    tasks.add_orchestrator(
        FLOW,
        "",
        &[WORK],
        Some(Box::new(|ctx, input| ctx.call_activity(WORK, &input, None))),
    )?;
    tasks.add_activity(WORK, "", Some(Box::new(|_, input| Ok(input))))?;
    tasks.add_entity(
        ENTITY,
        Some(Box::new(|ctx| {
            ctx.set_state(&json!("alive"))?;
            Ok(None)
        })),
    )?;
    Ok(tasks)
}

fn execute(tasks: &TaskRegistry, item: WorkItem) -> Result<Settlement> {
    match item.request {
        Some(Request::OrchestratorRequest(request)) => Ok(Settlement::Orchestration(
            tasks.executor().orchestrate(request)?,
        )),
        Some(Request::ActivityRequest(request)) => {
            Ok(Settlement::Activity(tasks.executor().activity(request)?))
        }
        _ => Settlement::execute_entity(item, &tasks.entities),
    }
}

/// The host's own executor panics, outside the handler guards of the registry.
fn explode(item: &WorkItem, broken: &AtomicBool) {
    let hit = match &item.request {
        Some(Request::OrchestratorRequest(r)) => {
            format!("{:?}{:?}", r.past_events, r.new_events).contains("workflow panic")
        }
        Some(Request::ActivityRequest(r)) => r
            .input
            .as_deref()
            .is_some_and(|v| v.contains("activity panic")),
        other => broken.load(Ordering::SeqCst) && format!("{other:?}").contains("entity panic"),
    };
    assert!(!hit, "{SECRET}");
}

async fn serve(
    execute: impl Fn(WorkItem) -> Result<Settlement> + Send + Sync + 'static,
    errors: Errors,
    case: impl AsyncFnOnce(&mut Client) -> Result<()>,
) -> Result<()> {
    let mut client = timeout(WAIT, emulator()).await??;
    let options = WorkerOptions {
        selection: Selection::Automatic,
        ..Default::default()
    };
    let names = Registry {
        orchestrations: &[(FLOW, "")],
        activities: &[(WORK, ""), (OTHER, ""), (REFUSE, "")],
        entities: &[ENTITY],
    };
    let admission = Admission::new(options, names, None)?.with_limits(WorkerLimits::default());
    let session = Session::new(emulator().await?, &Uuid::new_v4().to_string(), admission)?
        .with_observer(errors);
    let (run, handle) = worker_run();
    let execute = Arc::new(execute);
    let drive = session.run(run, 1, move |item| {
        let execute = Arc::clone(&execute);
        async move { execute(item) }
    });
    let manage = async {
        let result = timeout(WAIT, case(&mut client)).await;
        handle.stop();
        result?
    };
    let (worker, result) = timeout(WAIT * 2, async { tokio::join!(drive, manage) }).await?;
    result?;
    worker?;
    ensure!(handle.wait().await == WorkerExit::Drained);
    Ok(())
}

async fn start(client: &mut Client, input: &str) -> Result<String> {
    let id = format!("fault-{}", Uuid::new_v4());
    client
        .schedule(start_request(&id, FLOW, None, Some(json!(input)))?)
        .await
}

async fn completes(client: &mut Client, input: &str) -> Result<()> {
    let id = start(client, input).await?;
    let row = client.wait(&id, WAIT).await?;
    check(&row, &id, Status::Completed)?;
    ensure!(row.decode_output::<Value>()? == Some(json!(input)));
    client.purge_orchestration_state(&id, None).await
}

#[tokio::test]
async fn an_executor_error_gives_the_item_back_and_the_worker_goes_on() -> Result<()> {
    let _guard = isolate().await;
    let tasks = registry()?;
    // Refuse the first turn and the first activity one time each.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let deliveries = Arc::clone(&seen);
    let errors = Errors::default();
    serve(
        move |item| {
            let kind = match item.request {
                Some(Request::OrchestratorRequest(_)) => "turn",
                Some(Request::ActivityRequest(_)) => "activity",
                _ => bail!("unexpected work"),
            };
            let mut seen = seen.lock().expect("deliveries");
            let first = !seen.iter().any(|(k, _)| *k == kind);
            seen.push((kind, Instant::now()));
            drop(seen);
            ensure!(!first, "refused {kind}");
            execute(&tasks, item)
        },
        errors.clone(),
        async |client| {
            completes(client, "first").await?;
            completes(client, "second").await
        },
    )
    .await?;
    ensure!(*errors.0.lock().expect("errors") == ["refused turn", "refused activity"]);
    let deliveries = deliveries.lock().expect("deliveries");
    for (kind, wanted) in [("turn", 5), ("activity", 3)] {
        let times: Vec<_> = deliveries.iter().filter(|d| d.0 == kind).collect();
        ensure!(times.len() == wanted, "{kind} came {} times", times.len());
        ensure!(
            times[1].1 - times[0].1 >= Duration::from_secs(1),
            "{kind} came back at once"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_panic_ends_only_its_own_work_on_the_real_scheduler() -> Result<()> {
    let _guard = isolate().await;
    let tasks = registry()?;
    let errors = Errors::default();
    let seen = errors.clone();
    let broken = Arc::new(AtomicBool::new(true));
    let repair = Arc::clone(&broken);
    serve(
        move |item| {
            explode(&item, &broken);
            execute(&tasks, item)
        },
        errors.clone(),
        async |client| {
            for (place, error) in [
                ("workflow panic", "OrchestratorPanic"),
                ("activity panic", "TaskActivityPanic"),
            ] {
                let id = start(client, place).await?;
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Failed)?;
                let details = row.failure_details.context("missing failure")?;
                let text = format!("{details:?}");
                ensure!(text.contains(error), "{place}: {text}");
                ensure!(!text.contains(SECRET), "the panic text left the worker");
                client.purge_orchestration_state(&id, None).await?;
                completes(client, "after").await?;
            }
            let entity = EntityId::new(ENTITY, &Uuid::new_v4().to_string())?;
            client
                .signal_entity_with_options(&entity, "entity panic", SignalEntityOptions::default())
                .await?;
            // One report for the turn, one for the activity, two for the batch.
            while seen.0.lock().expect("errors").len() < 4 {
                tokio::task::yield_now().await;
            }
            completes(client, "meanwhile").await?;
            ensure!(
                client
                    .get_entity(&entity, true)
                    .await?
                    .is_none_or(|r| r.serialized_state.is_none_or(|state| state.is_empty())),
                "a panicked batch changed the entity"
            );
            repair.store(false, Ordering::SeqCst);
            loop {
                let row = client.get_entity(&entity, true).await?;
                if row.is_some_and(|r| r.serialized_state.as_deref() == Some(r#""alive""#)) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            completes(client, "last").await
        },
    )
    .await?;
    let errors = errors.0.lock().expect("errors");
    ensure!(
        errors[..2]
            == [
                "orchestration executor panicked",
                "activity executor panicked"
            ]
            && errors[2..].iter().all(|e| e == "entity executor panicked"),
        "the host saw {errors:?}"
    );
    Ok(())
}

/// One release of the program. The next one calls another activity first.
fn release(first: &'static str, calls: &Arc<AtomicUsize>) -> Result<TaskRegistry> {
    let mut tasks = TaskRegistry::default();
    tasks.add_orchestrator(
        FLOW,
        "",
        &[WORK, OTHER, REFUSE],
        Some(Box::new(move |ctx, input| {
            assert!(input != "workflow panic", "{SECRET}");
            if input == "permanent" {
                let policy = RetryPolicy {
                    max_attempts: 5,
                    initial_retry_interval_ns: 10_000_000,
                    max_retry_interval_ns: 10_000_000,
                    backoff_coefficient: 1.0,
                    retry_timeout_ns: 10_000_000_000,
                    handle: None,
                };
                return ctx.call_activity(REFUSE, &input, Some(&policy));
            }
            let done = ctx.call_activity(first, &input, None)?;
            if input == "waits" {
                ctx.context.wait_event("release")?;
            }
            Ok(done)
        })),
    )?;
    for name in [WORK, OTHER] {
        let calls = Arc::clone(calls);
        tasks.add_activity(
            name,
            "",
            Some(Box::new(move |_, input| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert!(input != "activity panic", "{SECRET}");
                Ok(input)
            })),
        )?;
    }
    let calls = Arc::clone(calls);
    tasks.add_activity(
        REFUSE,
        "",
        Some(Box::new(move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(PermanentError::new(anyhow::Error::msg("unknown account")).into())
        })),
    )?;
    Ok(tasks)
}

async fn serve_registry(
    tasks: &TaskRegistry,
    case: impl AsyncFnOnce(&mut Client) -> Result<()>,
) -> Result<()> {
    let mut client = timeout(WAIT, emulator()).await??;
    let mut worker = emulator().await?;
    let options = WorkerOptions {
        selection: Selection::Automatic,
        ..Default::default()
    };
    let (run, handle) = worker_run();
    let id = Uuid::new_v4().to_string();
    let drive = tasks.run_worker(&mut worker, &id, options, run, |_| true);
    let manage = async {
        let result = timeout(WAIT, case(&mut client)).await;
        handle.stop();
        result?
    };
    let (worker, result) = timeout(WAIT * 2, async { tokio::join!(drive, manage) }).await?;
    // A worker that ended is the fault under test. Name it first.
    worker?;
    result?;
    ensure!(handle.wait().await == WorkerExit::Drained);
    Ok(())
}

#[tokio::test]
async fn one_broken_instance_never_stops_a_worker_for_the_others() -> Result<()> {
    for in_session in [false, true] {
        // Both releases must use the same hub across the worker restart.
        let _guard = isolate().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let mut waiting = String::new();
        serve_registry(&release(WORK, &calls)?, async |client| {
            waiting = start(client, "waits").await?;
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
        .await?;

        let next = release(OTHER, &calls)?;
        let case = async |client: &mut Client| {
            // The scheduler has no instance for an event before its first turn is stored.
            client.wait_started(&waiting, WAIT).await?;
            client.raise_event(&waiting, "release", None).await?;
            let row = client.wait(&waiting, WAIT).await?;
            check(&row, &waiting, Status::Failed)?;
            client.purge_orchestration_state(&waiting, None).await?;
            completes(client, "after the changed code").await?;
            for input in ["workflow panic", "activity panic", "permanent"] {
                calls.store(0, Ordering::SeqCst);
                let id = start(client, input).await?;
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Failed)?;
                let details = row.failure_details.context("missing failure")?;
                let permanent = input == "permanent";
                ensure!(
                    details.is_non_retriable == permanent,
                    "{input}: {details:?}"
                );
                if permanent {
                    let ran = calls.load(Ordering::SeqCst);
                    ensure!(ran == 1, "a permanent refusal ran {ran} times");
                    ensure!(details.error_message.contains("unknown account"));
                }
                client.purge_orchestration_state(&id, None).await?;
                completes(client, "after").await?;
            }
            Ok(())
        };
        if in_session {
            let run = move |item| execute(&next, item);
            serve(run, Errors::default(), case).await?;
        } else {
            serve_registry(&next, case).await?;
        }
    }
    Ok(())
}
