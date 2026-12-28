//! Microsoft durabletask-go TestDTSEmulatorScheduledTasksAndHistory.
use super::{
    Arc, AtomicUsize, Duration, Event, HistoryQuery, OrchestrationQuery, Result, SeqCst, Status,
    SystemTime, Uuid, WAIT, WorkerExit, bail, check, emulator, ensure, isolate, json, mpsc,
    timeout, worker_run,
};
use anyhow::Context as _;
use durabletask::{
    VersionMatch, Workflow, context_fields,
    retry_policy::RetryPolicy,
    scheduled_models::{
        ScheduleCreationOptions, ScheduleQuery, ScheduleRetryPolicy, ScheduleStatus,
    },
    scheduler_client::register_scheduled_tasks,
    schedules::{ScheduleOperation, ScheduledTask},
    task_registry::TaskRegistry,
    user_tags,
    worker_options::{Selection, VersionPolicy, WorkerOptions},
};
use std::collections::HashMap;

#[tokio::test]
async fn scheduled_retry_preserves_tags_and_pinned_context() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(Duration::from_secs(60), async {
        let mut client = emulator().await?;
        let mut worker = emulator().await?;
        let mut registry = TaskRegistry::default();
        let target = format!("RustSchedule{}", Uuid::new_v4().simple());
        let id = format!("rust-schedule-{}", Uuid::new_v4());
        let tag = Uuid::new_v4().to_string();
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        let (tx, mut rx) = mpsc::unbounded_channel();
        registry.add_orchestrator(
            &target,
            "1.0",
            &[],
            Some(Box::new(move |ctx, input| {
                ensure!(input == json!("scheduled") && ctx.identity().version == "1.0");
                let attempt = count.fetch_add(1, SeqCst);
                tx.send(ctx.identity().instance_id)?;
                if attempt == 0 {
                    bail!("retry scheduled target");
                }
                Ok(input)
            })),
        )?;
        register_scheduled_tasks(&mut registry, "1.0")?;
        let mut policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "1.0");
        policy.allow_orchestrations(&[ScheduleOperation::NAME, ScheduledTask::NAME])?;
        let options = WorkerOptions {
            policy,
            selection: Selection::Automatic,
            ..Default::default()
        };
        let (run, handle) = worker_run();
        let worker_id = Uuid::new_v4().to_string();
        let drive = registry.run_worker(&mut worker, &worker_id, options, run, |_| true);
        let manage = async {
            let from = prost_types::Timestamp::from(SystemTime::now() - Duration::from_secs(1));
            let mut creation = ScheduleCreationOptions::new(&id, &target, 3600.0)?;
            creation.orchestration_input = Some(json!("scheduled"));
            creation.start_immediately_if_late = true;
            creation.tags.insert("source".into(), tag.clone());
            creation
                .context_fields
                .insert("tenant".into(), "north".into());
            creation.retry_policy = Some(ScheduleRetryPolicy::try_from(&RetryPolicy {
                max_attempts: 2,
                initial_retry_interval_ns: 1_000_000_000,
                backoff_coefficient: 1.0,
                max_retry_interval_ns: 1_000_000_000,
                retry_timeout_ns: 10_000_000_000,
                handle: None,
            })?);
            let mut admin = client.clone();
            let mut tasks = admin.scheduled_tasks();
            let mut schedule = tasks.create(creation).await?;
            let result = async {
                ensure!(schedule.describe().await?.status == ScheduleStatus::Active);
                let first = timeout(WAIT, rx.recv())
                    .await?
                    .context("no first attempt")?;
                let second = timeout(WAIT, rx.recv()).await?.context("no retry")?;
                ensure!(first != second);
                check(&client.wait(&first, WAIT).await?, &first, Status::Failed)?;
                check(
                    &client.wait(&second, WAIT).await?,
                    &second,
                    Status::Completed,
                )?;
                let rows = client
                    .get_all_orchestration_states(&OrchestrationQuery {
                        created_time_from: Some(from),
                        page_size: 100,
                        fetch_inputs_and_outputs: true,
                        ..Default::default()
                    })
                    .await?;
                let row = rows
                    .iter()
                    .find(|r| r.name == target && r.instance_id == second)
                    .context("completed target missing from query")?;
                check(row, &second, Status::Completed)?;
                ensure!(
                    user_tags(&row.tags) == HashMap::from([("source".to_owned(), tag.clone())])
                );
                ensure!(attempts.load(SeqCst) == 2);
                let pin = row
                    .execution_id
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .context("missing target execution ID")?;
                let history = client
                    .history(&second, &HistoryQuery::new(pin, 0, 0)?)
                    .await?;
                let start = history
                    .events
                    .iter()
                    .find_map(|record| match &record.event_type {
                        Some(Event::ExecutionStarted(e)) => Some(e),
                        _ => None,
                    })
                    .context("execution start missing")?;
                ensure!(
                    context_fields(&start.tags)
                        == HashMap::from([("tenant".to_owned(), "north".to_owned())])
                );
                let page = client
                    .scheduled_tasks()
                    .list(
                        &ScheduleQuery {
                            schedule_id_prefix: Some(id.clone()),
                            page_size: Some(10),
                            ..Default::default()
                        },
                        None,
                    )
                    .await?;
                ensure!(
                    page.schedules.len() == 1
                        && page.schedules[0].to_description().schedule_id == id
                );
                schedule.pause().await?;
                ensure!(schedule.describe().await?.status == ScheduleStatus::Paused);
                schedule.resume().await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let deleted = schedule.delete().await;
            result?;
            deleted?;
            ensure!(client.scheduled_tasks().get(&id).await?.is_none());
            handle.stop();
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(drive, manage)?;
        ensure!(handle.wait().await == WorkerExit::Drained);
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
