use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{Client, Context, Progress, Retry, Workflow, wire::OrchestrationStatus};
use serde_json::{Value, json};
use std::{io::ErrorKind, time::Duration};

#[path = "interop/wrapped_schedule.rs"]
mod wrapped_schedule;

struct Synthetic {
    delay: Duration,
    activity: &'static str,
}

impl Workflow for Synthetic {
    const NAME: &'static str = "RustProof";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["record", "renamed"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        ctx.set_status(json!("recording"));
        let result = ctx.activity(
            self.activity,
            input,
            Retry {
                attempts: 2,
                delay: self.delay,
            },
        )?;
        ctx.set_status(json!("recorded"));
        Ok(result)
    }

    fn activity(&self, instance: &str, task_id: i32, _: &str, input: Value) -> Result<Value> {
        ensure!(
            instance == "synthetic" && input["key"] == "demo",
            "unexpected effect key"
        );
        // The unique directory itself is the synthetic effect. No check-then-write.
        match std::fs::create_dir("synthetic-demo") {
            Ok(()) => bail!("injected error after commit"),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                ensure!(input["exhaust"] != true, "injected permanent failure");
                Ok(json!({"key":"demo","task":task_id}))
            }
            Err(e) => Err(e.into()),
        }
    }
}

struct WorkflowOnly;

impl Workflow for WorkflowOnly {
    const NAME: &'static str = "WorkflowOnly";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, _: &mut Context<'_>, input: Value) -> Result<Value> {
        Ok(json!({"worker":"rust-only", "input":input}))
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("workflow-only worker invoked an activity")
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let mut client = Client::emulator(args[2].parse()?, &args[3]).await?;
    let mode = &args[1];
    if mode == "recurrence" {
        ensure!(args[3] == "scheduleproof");
        // One limit for both proofs, below the caller's 40-second process limit.
        return tokio::time::timeout(Duration::from_secs(32), async {
            let mut evidence = recurrence(client).await?;
            let fresh = Client::emulator(args[2].parse()?, &args[3]).await?;
            evidence["wrapper"] = wrapped_schedule::prove(fresh)
                .await
                .context("wrapper proof")?;
            println!("{evidence}");
            Ok(())
        })
        .await
        .context("schedule proofs exceeded 32 seconds")?;
    }
    if mode == "workflow-only" {
        client
            .work("synthetic-workflow-only", &WorkflowOnly, |progress| {
                println!("{progress:?}");
                !matches!(progress, Progress::Completed)
            })
            .await?;
    } else if mode == "client" {
        let id = client
            .start("synthetic", "PythonProof", "1", json!({"items":[2,5,8]}))
            .await?;
        ensure!(id == "synthetic");
        let state = client.wait(&id, Duration::from_secs(30)).await?;
        ensure!(
            state.orchestration_status == i32::from(OrchestrationStatus::Completed),
            "{:?}",
            state.failure_details
        );
        let result: Value = serde_json::from_str(state.output.as_deref().unwrap_or(""))?;
        ensure!(result == json!({"total":15}));
        println!("{result}");
    } else {
        let worker = format!("synthetic-{}", std::process::id());
        let workflow = Synthetic {
            // Replay does not compare the delay of a recorded timer, as in Go.
            delay: Duration::from_secs(if mode == "before" { 3 } else { 4 }),
            activity: if mode == "drift" { "renamed" } else { "record" },
        };
        client
            .work(&worker, &workflow, |progress| {
                println!("{progress:?}");
                !matches!(progress, Progress::Completed)
                    && !(mode == "before" && matches!(progress, Progress::Timer))
            })
            .await?;
    }
    Ok(())
}

// Dedicated hub in the disposable DTS emulator. Wait on acknowledged completions,
// then read the actual target instances back from the service.
async fn recurrence(mut client: Client) -> Result<Value> {
    use durabletask::{
        OrchestrationQuery,
        entity_dispatch::EntityRegistry,
        entity_worker::EntityWorker,
        scheduled_models::{ScheduleCreationOptions, ScheduleStatus},
        schedules::{ScheduleOperation, register_schedule_entity},
        worker_drain::worker_run,
    };
    let mut registry = EntityRegistry::default();
    register_schedule_entity(&mut registry, "1")?;
    let entity = EntityWorker::new(registry)?;
    let (er, es) = worker_run();
    let (or, os) = worker_run();
    let (tr, ts) = worker_run();
    let mut entities = client.clone();
    let mut operations = client.clone();
    let mut targets = client.clone();
    let (ack, mut done) = tokio::sync::mpsc::unbounded_channel();
    let driver = async {
        let mut tasks = client
            .scheduled_tasks()
            .with_operation_timeout(Duration::from_secs(10));
        let mut options = ScheduleCreationOptions::new("recurring", "WorkflowOnly", 2.0)?;
        options.orchestration_input = Some(json!({"key":"synthetic"}));
        options.start_immediately_if_late = true;
        let mut schedule = tasks.create(options).await?;
        for _ in 0..2 {
            ensure!(done.recv().await.is_some(), "target worker stopped");
        }
        schedule.pause().await?;
        let state = schedule.describe().await?;
        ensure!(
            state.status == ScheduleStatus::Paused
                && state.next_run_at.is_none()
                && state.last_run_at.is_some(),
            "pause did not persist"
        );
        schedule.delete().await?;
        ensure!(
            tasks.get("recurring").await?.is_none(),
            "schedule still present"
        );
        let page = client
            .query_instances(&OrchestrationQuery {
                instance_id_prefix: Some("recurring-".into()),
                fetch_inputs_and_outputs: true,
                runtime_status: vec![OrchestrationStatus::Completed],
                ..Default::default()
            })
            .await?;
        let mut ids = std::collections::BTreeSet::new();
        for row in page.orchestration_state {
            ensure!(row.name == "WorkflowOnly" && row.instance_id.starts_with("recurring-"));
            ensure!(
                serde_json::from_str::<Value>(row.output.as_deref().unwrap_or(""))?
                    == json!({"worker":"rust-only","input":{"key":"synthetic"}})
            );
            ids.insert(row.instance_id);
        }
        ensure!(ids.len() >= 2, "missing distinct completed targets");
        es.stop();
        os.stop();
        ts.stop();
        Ok::<_, anyhow::Error>(ids)
    };
    let (ids, _, _, _) = tokio::try_join!(
        driver,
        entity.run(
            &mut entities,
            "schedule-entities",
            Default::default(),
            Default::default(),
            er,
            || true
        ),
        operations.work_with_control(
            "schedule-operations",
            &ScheduleOperation,
            Default::default(),
            None,
            or,
            |_| true
        ),
        targets.work_with_control(
            "schedule-targets",
            &WorkflowOnly,
            Default::default(),
            None,
            tr,
            |progress| {
                if matches!(progress, Progress::Completed) {
                    let _ = ack.send(());
                }
                true
            }
        )
    )?;
    Ok(json!({"completed":ids,"paused":true,"deleted":true}))
}
