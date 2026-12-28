//! Prove one scheduled run through the registered `ScheduledTask` wrapper.
//!
//! Failure modes this proof must reject:
//!
//! 1. The entity starts the target directly, so no wrapper instance exists.
//! 2. No worker owns the wrapper. The run stays pending until the time limit.
//! 3. A run of the direct recurrence proof satisfies a wrapper check.
//! 4. The wrapper drops or changes the input, version, tags or context fields,
//!    on the first attempt or only on the retry.
//! 5. The wrapper completes without a retry, or skips the durable retry timer.
//! 6. A retry reuses the first instance ID, or a third attempt starts.
//! 7. The target succeeds but the wrapper fails, or the reverse.
//! 8. The schedule, the wrapper or a target remains after cleanup.
//!
//! The target fails only for the instance ID of the first attempt. That ID is
//! replay input, so redelivery cannot change the outcome.

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, Context, HistoryQuery, OrchestrationQuery, Progress, Workflow,
    entity_dispatch::EntityRegistry,
    entity_worker::EntityWorker,
    retry_policy::RetryPolicy,
    scheduled_models::{ScheduleCreationOptions, ScheduleRetryPolicy, ScheduleStatus},
    schedules::{ScheduleOperation, ScheduledTask, register_schedule_entity},
    user_tags,
    wire::{OrchestrationState, OrchestrationStatus, history_event::EventType},
    worker_drain::worker_run,
};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

const SCHEDULE: &str = "wrapped";
const LIMIT: Duration = Duration::from_secs(10);
// The wrapper names each attempt after its action ID. The retry timer uses 1.
const ATTEMPTS: [(i32, &str); 2] = [(0, ":0000"), (2, ":0002")];

/// Shares no name or version with the target of the direct recurrence proof.
struct Target;

impl Workflow for Target {
    const NAME: &'static str = "WrappedTarget";
    const VERSION: &'static str = "2";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let seen = json!({
            "version": ctx.version(),
            "context": ctx.context_fields(),
            "input": input,
        });
        // The failure carries what the first attempt received.
        ensure!(!ctx.instance_id.ends_with(ATTEMPTS[0].1), "{seen}");
        Ok(seen)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("wrapped target invoked an activity")
    }
}

async fn named(client: &mut Client, name: &str) -> Result<Vec<OrchestrationState>> {
    let mut rows = client
        .get_all_orchestration_states(&OrchestrationQuery::default())
        .await?;
    rows.retain(|row| row.name == name);
    Ok(rows)
}

async fn check_wrapper(client: &mut Client, id: &str) -> Result<()> {
    let state = client.wait(id, LIMIT).await?;
    ensure!(
        state.orchestration_status == i32::from(OrchestrationStatus::Completed),
        "wrapper failed: {:?}",
        state.failure_details
    );
    let (mut started, mut failed, mut timers, mut completed) = (vec![], vec![], vec![], vec![]);
    let history = client.history(id, &HistoryQuery::new("", 0, 0)?).await?;
    for event in history.events {
        match event.event_type {
            Some(EventType::SubOrchestrationInstanceCreated(e)) => {
                ensure!(
                    e.name == Target::NAME && e.version.as_deref() == Some(Target::VERSION),
                    "wrapper started {} version {:?}",
                    e.name,
                    e.version
                );
                started.push((event.event_id, e.instance_id));
            }
            Some(EventType::SubOrchestrationInstanceFailed(e)) => failed.push(e.task_scheduled_id),
            Some(EventType::TimerFired(e)) => timers.push(e.timer_id),
            Some(EventType::SubOrchestrationInstanceCompleted(e)) => {
                completed.push(e.task_scheduled_id);
            }
            _ => (),
        }
    }
    let expected = ATTEMPTS.map(|(action, suffix)| (action, format!("{id}{suffix}")));
    ensure!(
        started == expected && failed == [0] && timers == [1] && completed == [2],
        "unexpected wrapper history: {started:?} {failed:?} {timers:?} {completed:?}"
    );
    Ok(())
}

async fn check_attempt(
    client: &mut Client,
    id: &str,
    status: OrchestrationStatus,
    options: &ScheduleCreationOptions,
) -> Result<()> {
    let state = client.wait(id, LIMIT).await?;
    ensure!(
        state.name == Target::NAME && state.orchestration_status == i32::from(status),
        "unexpected attempt state: {} {:?}",
        state.orchestration_status,
        state.failure_details
    );
    let seen = match status {
        OrchestrationStatus::Failed => {
            &state
                .failure_details
                .as_ref()
                .context("missing attempt failure")?
                .error_message
        }
        _ => state.output.as_ref().context("missing attempt output")?,
    };
    let seen: Value = serde_json::from_str(seen).context("unexpected attempt result")?;
    ensure!(
        seen == json!({
            "version": Target::VERSION,
            "context": options.context_fields,
            "input": options.orchestration_input,
        }),
        "target received {seen}"
    );

    // Compare the service's own record of the start, not only the target's view.
    let tags: HashMap<_, _> = options.tags.clone().into_iter().collect();
    let fields: HashMap<_, _> = options.context_fields.clone().into_iter().collect();
    let history = client.history(id, &HistoryQuery::new("", 0, 0)?).await?;
    let (event, start) = history
        .events
        .iter()
        .find_map(|event| match &event.event_type {
            Some(EventType::ExecutionStarted(start)) => Some((event, start)),
            _ => None,
        })
        .context("attempt has no start record")?;
    ensure!(
        start.version.as_deref() == Some(Target::VERSION)
            && event.user_tags() == tags
            && event.context_fields() == fields
            && user_tags(&state.tags) == tags,
        "attempt metadata differs: {:?} {:?} {:?}",
        start.version,
        start.tags,
        state.tags
    );
    Ok(())
}

async fn drive(
    client: &mut Client,
    wrapped: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
) -> Result<Value> {
    // The direct proof used this hub. It must leave nothing that could pass here.
    for name in [ScheduledTask::NAME, Target::NAME] {
        ensure!(
            named(client, name).await?.is_empty(),
            "{name} ran before its proof"
        );
    }
    // The interval leaves exactly one due run, at creation.
    let mut options = ScheduleCreationOptions::new(SCHEDULE, Target::NAME, 3600.0)?;
    options.start_immediately_if_late = true;
    options.orchestration_input = Some(json!({"key":"wrapped"}));
    options.tags = [("source".into(), "schedule".into())].into();
    options.context_fields = [("tenant".into(), "synthetic".into())].into();
    options.retry_policy = Some(ScheduleRetryPolicy::try_from(&RetryPolicy {
        max_attempts: 3,
        initial_retry_interval_ns: 1_000_000_000,
        ..Default::default()
    })?);

    let mut tasks = client.scheduled_tasks().with_operation_timeout(LIMIT);
    let mut schedule = tasks.create(options.clone()).await?;
    wrapped.recv().await.context("wrapper worker stopped")?;
    let state = schedule.describe().await?;
    ensure!(
        state.status == ScheduleStatus::Active
            && state.last_run_at.is_some()
            && state.next_run_at.is_some(),
        "scheduled run was not recorded"
    );
    // Stop new runs first, so the counts below are final.
    schedule.delete().await?;
    ensure!(tasks.get(SCHEDULE).await?.is_none(), "schedule remains");

    let runs = named(client, ScheduledTask::NAME).await?;
    ensure!(runs.len() == 1, "expected one wrapper, got {}", runs.len());
    let wrapper = &runs[0].instance_id;
    check_wrapper(client, wrapper).await?;

    let ids = ATTEMPTS.map(|(_, suffix)| format!("{wrapper}{suffix}"));
    let mut targets: Vec<_> = named(client, Target::NAME)
        .await?
        .into_iter()
        .map(|row| row.instance_id)
        .collect();
    targets.sort_unstable();
    ensure!(targets == ids, "unexpected target instances: {targets:?}");
    let [first, second] = &ids;
    check_attempt(client, first, OrchestrationStatus::Failed, &options).await?;
    check_attempt(client, second, OrchestrationStatus::Completed, &options).await?;

    // Purge by exact ID. Keep the instances of the direct proof.
    for id in [first, second, wrapper] {
        let purge = client.purge(id, false).await?;
        ensure!(
            purge.deleted_instance_count == 1
                && purge.is_complete != Some(false)
                && client.get(id, false).await?.is_none(),
            "purge unconfirmed"
        );
    }
    // Generated IDs vary between runs. Report only their fixed suffixes.
    Ok(json!({
        "wrapper": ScheduledTask::NAME,
        "runs": runs.len(),
        "target": {"name": Target::NAME, "version": Target::VERSION},
        "input": options.orchestration_input,
        "tags": options.tags,
        "context": options.context_fields,
        "attempts": [
            {"id": ATTEMPTS[0].1, "status": "failed"},
            {"id": ATTEMPTS[1].1, "status": "completed"},
        ],
        "deleted": true,
        "purged": ids.len() + runs.len(),
    }))
}

/// Run on a fresh connection, after the direct proof has closed its workers.
pub async fn prove(mut client: Client) -> Result<Value> {
    let mut registry = EntityRegistry::default();
    register_schedule_entity(&mut registry, Target::VERSION)?;
    let entity = EntityWorker::new(registry)?;
    let (entity_run, entity_stop) = worker_run();
    let (operation_run, operation_stop) = worker_run();
    let (wrapper_run, wrapper_stop) = worker_run();
    let (target_run, target_stop) = worker_run();
    let mut entities = client.clone();
    let mut operations = client.clone();
    let mut wrappers = client.clone();
    let mut targets = client.clone();
    let (ack, mut wrapped) = tokio::sync::mpsc::unbounded_channel();
    let driver = async {
        let evidence = drive(&mut client, &mut wrapped).await?;
        for worker in [&entity_stop, &operation_stop, &wrapper_stop, &target_stop] {
            worker.stop();
        }
        Ok::<_, anyhow::Error>(evidence)
    };
    let (evidence, _, _, _, _) = tokio::try_join!(
        driver,
        entity.run(
            &mut entities,
            "wrapped-entities",
            Default::default(),
            Default::default(),
            entity_run,
            || true
        ),
        operations.work_with_control(
            "wrapped-operations",
            &ScheduleOperation,
            Default::default(),
            None,
            operation_run,
            |_| true
        ),
        wrappers.work_with_control(
            "wrapped-wrappers",
            &ScheduledTask,
            Default::default(),
            None,
            wrapper_run,
            |progress| {
                // Only the wrapper's own stream can release the driver.
                if matches!(progress, Progress::Completed) {
                    let _ = ack.send(());
                }
                true
            }
        ),
        targets.work_with_control(
            "wrapped-targets",
            &Target,
            Default::default(),
            None,
            target_run,
            |_| true
        )
    )?;
    Ok(evidence)
}
