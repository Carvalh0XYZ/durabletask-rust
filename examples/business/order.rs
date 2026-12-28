//! The made-up order process and the worker that serves it.

use crate::access::Target;
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    EntityId,
    activity_context::ActivityCall,
    failure_properties::DurableError,
    retry_policy::RetryPolicy,
    rollover::ContinueAsNew,
    session_recovery::{Recovery, Session, SessionObserver},
    streamed_history::WorkerLimits,
    task_cancel::Scopes,
    task_registry::{ChildOptions, Orchestration, TaskRegistry},
    wire::{WorkItem, work_item::Request},
    worker_drain::{WorkerExit, worker_run},
    worker_filters::{Admission, Settlement},
    worker_options::{Registry, Selection, WorkerOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{io::Write as _, sync::Arc, time::Duration};

pub const ORDER: &str = "ProofOrder";
pub const PAYMENT: &str = "ProofPayment";
pub const LEDGER: &str = "prooforderledger";
pub const APPROVE: &str = "Approve";
pub const HOLDING: &str = "holding";
pub const WAITING: &str = "awaiting-approval";

/// A second program on the same hub, with other names.
pub const REVIEW: &str = "ProofReview";
pub const NOTE: &str = "Note";
const STEP: &str = "ReviewStep";
/// The number of generations that wait for one note each.
pub const ROUNDS: usize = 3;

const CHECK: &str = "CheckOrder";
const RESERVE: &str = "ReserveStock";
pub const CHARGE: &str = "ChargePayment";
const SHIP: &str = "ShipOrder";
const REFUND: &str = "RefundPayment";
const RELEASE: &str = "ReleaseStock";
const ACTIVITIES: &[&str] = &[CHECK, RESERVE, CHARGE, SHIP, REFUND, RELEASE];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Order {
    /// The last step fails, so the order must roll back.
    pub fail: bool,
    pub hold_ms: u64,
    pub work_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerSpec {
    pub name: String,
    /// Serve the review program in place of the orders.
    pub review: bool,
    pub versions: Vec<String>,
    /// Start this activity and never finish it. The controller kills the process.
    pub stall: Option<String>,
    pub fail_refresh: bool,
    pub target: Target,
}

/// One line for each fact, so that a killed process leaves its log behind.
fn report(fact: Value) {
    let mut out = std::io::stdout().lock();
    // The controller owns the pipe. Without it nobody can judge this worker.
    if writeln!(out, "{fact}").and_then(|()| out.flush()).is_err() {
        std::process::exit(3);
    }
}

/// Record a business effect in the entity. It outlives each worker.
fn ledger(ctx: &mut Orchestration<'_, '_>, operation: &str, effect: Value) -> Result<Value> {
    let id = EntityId::new(LEDGER, ctx.context.instance_id)?;
    ctx.context.call_entity(&id, operation, Some(&effect))
}

fn order(ctx: &mut Orchestration<'_, '_>, input: Value) -> Result<Value> {
    let order: Order = serde_json::from_value(input.clone())?;
    let version = ctx.identity().version;
    let id = ctx.context.instance_id.to_owned();
    if version == "2" {
        ctx.call_activity(CHECK, &input, None)?;
    }
    ctx.call_activity(RESERVE, &input, None)?;
    ledger(ctx, "apply", json!("stock"))?;
    let child = ChildOptions {
        instance_id: Some(format!("{id}-payment")),
        version: Some(version.clone()),
        input: Some(input.to_string()),
        ..Default::default()
    };
    let paid = ctx.call_child(PAYMENT, &child, None)?;
    ensure!(paid == json!(format!("{id}-payment")), "wrong child result");
    ledger(ctx, "apply", json!("payment"))?;
    ctx.set_status_value(&HOLDING)?;
    ctx.context.timer(Duration::from_millis(order.hold_ms))?;
    ctx.set_status_value(&WAITING)?;
    let approval = ctx.wait_event(APPROVE)?;
    ensure!(approval == json!({"order": id}), "wrong approval");
    let retry = RetryPolicy {
        max_attempts: 2,
        initial_retry_interval_ns: 1_000_000_000,
        ..Default::default()
    };
    let result = match ctx.call_activity(SHIP, &input, Some(&retry)) {
        Ok(_) => {
            ledger(ctx, "apply", json!("shipment"))?;
            "shipped"
        }
        // Only a recorded failure starts the rollback. A suspension must pass.
        Err(error) if error.is::<DurableError>() => {
            ctx.call_activity(REFUND, &input, None)?;
            ledger(ctx, "undo", json!("payment"))?;
            ctx.call_activity(RELEASE, &input, None)?;
            ledger(ctx, "undo", json!("stock"))?;
            "rolled-back"
        }
        Err(error) => return Err(error),
    };
    let ledger = ledger(ctx, "read", Value::Null)?;
    Ok(json!({"version": version, "result": result, "ledger": ledger}))
}

fn payment(ctx: &mut Orchestration<'_, '_>, input: Value) -> Result<Value> {
    ctx.call_activity(CHARGE, &input, None)?;
    Ok(json!(ctx.context.instance_id))
}

/// Read one note in each generation, then race a slow step with a timer.
fn review(ctx: &mut Orchestration<'_, '_>, input: Value) -> Result<Value> {
    ensure!(input != json!("fail"), "made-up review failed");
    let mut notes: Vec<Value> = serde_json::from_value(input)?;
    if notes.len() < ROUNDS {
        notes.push(ctx.wait_event(NOTE)?);
        ctx.context.continue_as_new(ContinueAsNew {
            input: Some(json!(notes)),
            keep_events: true,
            ..Default::default()
        })?;
        return Ok(Value::Null);
    }
    let mut scopes = Scopes::new(ctx.context)?;
    let root = scopes.root();
    let step = scopes.start_activity(&root, STEP, &ActivityCall::default())?;
    let timer = scopes.timer(&root, Duration::from_millis(500))?;
    let winner = scopes.when_any(&[step.clone(), timer])?;
    let late = scopes.wait(&step)?;
    let winner = ["step", "timer"][winner];
    Ok(json!({"notes": notes, "winner": winner, "late": late}))
}

fn review_registry(worker: &str) -> Result<TaskRegistry> {
    let mut tasks = TaskRegistry::default();
    let worker = worker.to_owned();
    tasks.add_orchestrator(REVIEW, "1", &[STEP], Some(Box::new(review)))?;
    tasks.add_activity(
        STEP,
        "1",
        Some(Box::new(move |ctx, _| {
            std::thread::sleep(Duration::from_secs(3));
            report(json!({
                "worker": worker, "fact": "review", "instance": ctx.activity.instance_id,
            }));
            Ok(json!("done"))
        })),
    )?;
    Ok(tasks)
}

fn registry(spec: &WorkerSpec) -> Result<TaskRegistry> {
    if spec.review {
        return review_registry(&spec.name);
    }
    let mut tasks = TaskRegistry::default();
    for version in &spec.versions {
        tasks.add_orchestrator(ORDER, version, ACTIVITIES, Some(Box::new(order)))?;
        tasks.add_orchestrator(PAYMENT, version, &[CHARGE], Some(Box::new(payment)))?;
        for &name in ACTIVITIES {
            let (worker, stall) = (
                spec.name.clone(),
                spec.stall.as_deref().is_some_and(|stall| stall == name),
            );
            tasks.add_activity(
                name,
                version,
                Some(Box::new(move |ctx, input| {
                    let order: Order = serde_json::from_value(input)?;
                    let fact = |state: &str| {
                        report(json!({
                            "worker": worker, "fact": state, "activity": name,
                            "instance": ctx.activity.instance_id, "task": ctx.activity.task_id,
                        }));
                    };
                    fact("start");
                    if stall {
                        std::thread::sleep(Duration::from_secs(3600));
                    }
                    std::thread::sleep(Duration::from_millis(order.work_ms));
                    fact("end");
                    if name == SHIP && order.fail {
                        bail!("made-up carrier refused the order");
                    }
                    Ok(json!(name))
                })),
            )?;
        }
    }
    tasks.add_entity(
        LEDGER,
        Some(Box::new(|ctx| {
            // Every accepted change stays visible, so a repeat cannot hide.
            let mut log: Vec<String> = ctx.state()?.unwrap_or_default();
            if ctx.operation() != "read" {
                log.push(format!("{} {}", ctx.operation(), ctx.input::<String>()?));
                ctx.set_state(&log)?;
            }
            Ok(Some(json!(log)))
        })),
    )?;
    Ok(tasks)
}

fn execute(tasks: &TaskRegistry, item: WorkItem) -> Result<Settlement> {
    match item.request {
        Some(Request::OrchestratorRequest(request)) => {
            let trace = request.orchestration_trace_context.clone();
            let mut reply = tasks.executor().orchestrate(request)?;
            reply.orchestration_trace_context = trace;
            Ok(Settlement::Orchestration(reply))
        }
        Some(Request::ActivityRequest(request)) => {
            Ok(Settlement::Activity(tasks.executor().activity(request)?))
        }
        _ => Settlement::execute_entity(item, &tasks.entities),
    }
}

struct Observer(String);
impl SessionObserver for Observer {
    fn settlement(&self, result: Result<bool, &anyhow::Error>) {
        if !matches!(result, Ok(true)) {
            report(json!({"worker": self.0, "fact": "unconfirmed"}));
        }
    }
    fn executor_error(&self, _: &anyhow::Error) {
        report(json!({"worker": self.0, "fact": "executor-error"}));
    }
    fn recovery(&self, _: Recovery<'_>) {
        report(json!({"worker": self.0, "fact": "reconnect"}));
    }
}

/// Serve the order process until standard input ends, then drain.
pub async fn work(spec: WorkerSpec) -> Result<()> {
    let tasks = Arc::new(registry(&spec)?);
    // One registration for the life of this process.
    let known = Box::leak(Box::new(tasks.snapshot()));
    let keys = |rows: &'static [durabletask::task_registry::Registration]| -> &'static [_] {
        Box::leak(
            rows.iter()
                .map(|key| (key.name.as_str(), key.version.as_str()))
                .collect::<Box<[_]>>(),
        )
    };
    let names = Registry {
        orchestrations: keys(&known.orchestrators),
        activities: keys(&known.activities),
        entities: Box::leak(
            known
                .entities
                .iter()
                .map(String::as_str)
                .collect::<Box<[_]>>(),
        ),
    };
    let options = WorkerOptions {
        orchestrations: 8,
        activities: 2,
        entities: 8,
        selection: Selection::Automatic,
        ..Default::default()
    };
    let admission = Admission::new(options, names, None)?.with_limits(WorkerLimits::default());
    let worker = spec.name.clone();
    let client = spec
        .target
        .connect(Some(&spec.name), spec.fail_refresh, move |ok| {
            report(json!({"worker": worker, "fact": if ok { "token" } else { "token-failure" }}));
        })
        .await?;
    let session =
        Session::new(client, &spec.name, admission)?.with_observer(Observer(spec.name.clone()));
    let (run, handle) = worker_run();
    let stop = handle.clone();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        stop.stop();
    });
    report(json!({"worker": spec.name, "fact": "up", "host": std::env::consts::OS}));
    session
        .run(run, 1, move |item| {
            let tasks = Arc::clone(&tasks);
            async move {
                tokio::task::spawn_blocking(move || execute(&tasks, item))
                    .await
                    .context("handler stopped")?
            }
        })
        .await?;
    ensure!(
        handle.wait().await == WorkerExit::Drained,
        "the worker did not drain"
    );
    report(json!({"worker": spec.name, "fact": "drained"}));
    Ok(())
}
