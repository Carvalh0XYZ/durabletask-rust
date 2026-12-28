//! CI-only equivalents of durabletask-python/tests/durabletask/scheduled/test_scheduled_e2e.py.
//! Requires a disposable DTS emulator at 127.0.0.1:8080 with the default hub.
//! The test process never accepts a service endpoint or credentials.

use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, Utc};
use durabletask::{
    Client, EntityId, OrchestrationQuery, VersionMatch,
    python_schedules::ScheduleWorker,
    scheduled_models::{
        ScheduleCreationOptions, ScheduleQuery, ScheduleState, ScheduleStatus, ScheduleTime,
        ScheduleUpdateOptions,
    },
    schedules::{ScheduleBackend, ScheduleWorker as Protocol, ScheduledTaskClient},
    start_request,
    task_registry::TaskRegistry,
    wire::{
        CreateInstanceRequest, EntityMetadata, OrchestrationState, OrchestrationStatus,
        QueryEntitiesRequest, QueryEntitiesResponse, WorkItem, work_item::Request,
    },
    worker_drain::worker_run,
    worker_filters::{Admission, Mismatch, Settlement, TaskVersions},
    worker_options::{Registry, Selection, VersionPolicy, WorkerOptions},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    time::{Duration, SystemTime},
};
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

const RPC: Duration = Duration::from_secs(15);
const BARRIER: &str = "PythonScheduleObservationTimer";

struct Hub {
    client: Client,
    prefix: String,
    target: String,
    runs: mpsc::UnboundedReceiver<(String, Value)>,
    owned: BTreeSet<String>,
}

impl Hub {
    fn id(&self, suffix: &str) -> String {
        format!("{}-{suffix}", self.prefix)
    }
    fn tasks(&mut self) -> ScheduledTaskClient<'_> {
        self.client
            .scheduled_tasks()
            .with_worker(Protocol::Python)
            .with_operation_timeout(RPC)
    }
    async fn create(
        &mut self,
        suffix: &str,
        immediate: bool,
        input: Option<Value>,
    ) -> Result<String> {
        let id = self.id(suffix);
        let mut options =
            ScheduleCreationOptions::new(&id, &self.target, if immediate { 1.0 } else { 30.0 })?;
        let delay = if immediate {
            Duration::ZERO
        } else {
            Duration::from_secs(3600)
        };
        let start = DateTime::<Utc>::from(SystemTime::now() + delay);
        options.start_at = Some(ScheduleTime::Aware(start.fixed_offset()));
        options.start_immediately_if_late = immediate;
        options.orchestration_input = input;
        ensure!(
            self.tasks().get(&id).await?.is_none(),
            "schedule ID collision: {id}"
        );
        self.owned.insert(id.clone());
        self.tasks().create(options).await?;
        Ok(id)
    }
    async fn remove(&mut self, id: &str) -> Result<()> {
        ensure!(self.owned.contains(id), "unowned schedule {id}");
        self.tasks().schedule(id)?.delete().await?;
        ensure!(
            self.tasks().get(id).await?.is_none(),
            "schedule {id} still visible after delete"
        );
        self.owned.remove(id);
        Ok(())
    }
    async fn cleanup(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        for id in self.owned.clone() {
            if let Err(error) = self.remove(&id).await {
                errors.push(format!("{id}: {error:#}"));
            }
        }
        ensure!(errors.is_empty(), "schedule cleanup failed: {errors:?}");
        Ok(())
    }
    async fn completed_run(&mut self, schedule: &str, expected: Value) -> Result<String> {
        let (id, input) = timeout(RPC, self.runs.recv())
            .await
            .context("scheduled target never ran")?
            .context("target worker stopped")?;
        ensure!(
            id.starts_with(&format!("{schedule}-")) && input == expected,
            "unexpected target {id} input {input}"
        );
        let state = self.client.wait(&id, RPC).await?;
        ensure!(
            state.name == self.target
                && state.orchestration_status == i32::from(OrchestrationStatus::Completed),
            "target did not complete: {:?}",
            state.failure_details
        );
        ensure!(
            state.decode_output::<Value>()? == Some(expected),
            "target output differs from input"
        );
        Ok(id)
    }
    // Wait on a separate durable workflow. The scheduler must deliver its timer
    // and the target worker must accept and settle its replay during each window.
    async fn barrier(&mut self, label: &str) -> Result<()> {
        let id = self.id(label);
        let accepted = self
            .client
            .schedule(start_request(&id, BARRIER, None, Some(json!(label)))?)
            .await?;
        ensure!(accepted == id, "wrong timer instance");
        let row = self.client.wait(&id, RPC).await?;
        ensure!(
            row.orchestration_status == i32::from(OrchestrationStatus::Completed)
                && row.decode_output::<String>()?.as_deref() == Some(label),
            "observation timer failed: {:?}",
            row.failure_details
        );
        Ok(())
    }
    async fn starts(&mut self, schedule: &str) -> Result<BTreeSet<String>> {
        let rows = self
            .client
            .get_all_orchestration_states(&OrchestrationQuery {
                instance_id_prefix: Some(format!("{schedule}-")),
                page_size: 100,
                ..Default::default()
            })
            .await?;
        ensure!(
            rows.iter().all(|row| row.name == self.target
                && row.instance_id.starts_with(&format!("{schedule}-"))),
            "unrelated orchestration returned for schedule"
        );
        Ok(rows.into_iter().map(|row| row.instance_id).collect())
    }
}

async fn exercise(case: impl AsyncFnOnce(&mut Hub) -> Result<()>) -> Result<()> {
    ensure!(
        std::env::var("DTS_ISOLATED_RUNNER").is_ok_and(|v| v.eq_ignore_ascii_case("true")),
        "requires isolated CI emulator job (DTS_ISOLATED_RUNNER=True)"
    );
    timeout(Duration::from_secs(90), async {
        let client = Client::emulator(8080, "default")
            .await
            .context("required DTS emulator unavailable at 127.0.0.1:8080")?;
        let mut system_io = client.clone();
        let mut target_io = client.clone();
        let mut schedules = ScheduleWorker::default();
        schedules.configure_scheduled_tasks()?;
        schedules.start()?;
        let prefix = format!("pysched-{}", Uuid::new_v4().simple());
        let target = format!("Target{prefix}");
        let (observed, runs) = mpsc::unbounded_channel();
        let mut registry = TaskRegistry::default();
        registry.add_orchestrator(
            &target,
            "",
            &[],
            Some(Box::new(move |ctx, input| {
                if !ctx.context.is_replaying() {
                    observed
                        .send((ctx.context.instance_id.to_owned(), input.clone()))
                        .context("run observer closed")?;
                }
                Ok(input)
            })),
        )?;
        registry.add_orchestrator(
            BARRIER,
            "",
            &[],
            Some(Box::new(|ctx, input| {
                ctx.context.timer(Duration::from_secs(2))?;
                Ok(input)
            })),
        )?;
        let snapshot = registry.snapshot();
        let names: Vec<_> = snapshot
            .orchestrators
            .iter()
            .map(|r| (r.name.as_str(), r.version.as_str()))
            .collect();
        let targets = Registry {
            orchestrations: &names,
            ..Default::default()
        };
        let admission = Admission::new(
            WorkerOptions {
                selection: Selection::Explicit(targets.project(&VersionPolicy::default())),
                ..Default::default()
            },
            targets,
            Some(TaskVersions {
                strategy: VersionMatch::Strict,
                worker: "",
                failure: Mismatch::Reject,
            }),
        )?;
        let mut hub = Hub {
            client,
            prefix,
            target,
            runs,
            owned: BTreeSet::new(),
        };
        let (system_run, system_stop) = worker_run();
        let (target_run, target_stop) = worker_run();
        let driver = async {
            let result = tokio::select! {
                result = case(&mut hub) => result,
                exit = system_stop.wait() => bail!("schedule stream ended early: {exit:?}"),
                exit = target_stop.wait() => bail!("target stream ended early: {exit:?}"),
            };
            let cleanup = hub.cleanup().await;
            system_stop.stop();
            target_stop.stop();
            match (result, cleanup) {
                (Err(error), Err(cleanup)) => {
                    Err(error.context(format!("additional cleanup failure: {cleanup:#}")))
                }
                (result, cleanup) => result.and(cleanup),
            }
        };
        tokio::try_join!(
            schedules.run(&mut system_io, "python-schedule-system", system_run),
            admission.run(
                &mut target_io,
                "python-schedule-targets",
                target_run,
                async |item: WorkItem| {
                    let Some(Request::OrchestratorRequest(request)) = item.request else {
                        bail!("unexpected target delivery")
                    };
                    Ok(Settlement::Orchestration(
                        registry.executor().orchestrate(request)?,
                    ))
                },
                |_| true
            ),
            driver
        )?;
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("schedule emulator case exceeded its deadline")?
}

#[tokio::test]
async fn create_describe_and_run() -> Result<()> {
    exercise(async |hub| {
        let id = hub.create("run", true, Some(json!("hello"))).await?;
        hub.completed_run(&id, json!("hello")).await?;
        let state = hub.tasks().schedule(&id)?.describe().await?;
        let description = state.to_description();
        ensure!(
            description.schedule_id == id
                && description.status == ScheduleStatus::Active
                && description.orchestration_name == Some(hub.target.as_str())
                && description.last_run_at.is_some(),
            "unexpected description {description:?}"
        );
        hub.remove(&id).await
    })
    .await
}

#[tokio::test]
async fn get_nonexistent_returns_none() -> Result<()> {
    exercise(async |hub| {
        let id = hub.id("does-not-exist");
        ensure!(
            hub.tasks().get(&id).await?.is_none(),
            "absent schedule returned state"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn async_client_create_list_and_delete() -> Result<()> {
    exercise(async |hub| {
        let id = hub.create("async-schedule", false, None).await?;
        ensure!(
            hub.tasks().get(&id).await?.is_some(),
            "created schedule missing"
        );
        let prefix = hub.id("async-");
        let rows = hub
            .tasks()
            .list_all(&ScheduleQuery {
                schedule_id_prefix: Some(prefix),
                ..Default::default()
            })
            .await?;
        ensure!(
            rows.len() == 1 && rows[0].to_description().schedule_id == id,
            "unexpected async listing {rows:?}"
        );
        let mut tasks = hub.tasks();
        let mut schedule = tasks.schedule(&id)?;
        schedule.pause().await?;
        ensure!(
            schedule.describe().await?.status == ScheduleStatus::Paused,
            "pause not persisted"
        );
        schedule.resume().await?;
        ensure!(
            schedule.describe().await?.status == ScheduleStatus::Active,
            "resume not persisted"
        );
        hub.remove(&id).await
    })
    .await
}

#[tokio::test]
async fn delete_removes_schedule() -> Result<()> {
    exercise(async |hub| {
        let id = hub.create("delete", false, None).await?;
        ensure!(hub.tasks().get(&id).await?.is_some(), "nothing to delete");
        hub.remove(&id).await
    })
    .await
}

#[tokio::test]
async fn update_interval_and_input() -> Result<()> {
    exercise(async |hub| {
        let id = hub.create("update", false, Some(json!("before"))).await?;
        let mut tasks = hub.tasks();
        let mut schedule = tasks.schedule(&id)?;
        schedule
            .update(ScheduleUpdateOptions {
                interval: Some(2.0.try_into()?),
                orchestration_input: Some(json!("after")),
                ..Default::default()
            })
            .await?;
        let state = schedule.describe().await?;
        let description = state.to_description();
        ensure!(
            description.interval == Some(Duration::from_secs(2))
                && description.orchestration_input == Some(&json!("after"))
                && description.last_run_at.is_none(),
            "incorrect update {description:?}"
        );
        hub.remove(&id).await
    })
    .await
}

fn keys(rows: &[ScheduleState]) -> BTreeSet<String> {
    rows.iter()
        .map(|state| state.to_description().schedule_id.to_owned())
        .collect()
}

#[tokio::test]
async fn list_schedules_with_prefix_and_status() -> Result<()> {
    exercise(async |hub| {
        let mut group = BTreeSet::new();
        for i in 0..3 {
            group.insert(hub.create(&format!("group-a-{i}"), false, None).await?);
        }
        let other = hub.create("group-b-0", false, None).await?;
        let all = hub.tasks().list_all(&ScheduleQuery::default()).await?;
        let ids = keys(&all);
        ensure!(
            group.is_subset(&ids) && ids.contains(&other),
            "incomplete schedule list {ids:?}"
        );
        let prefix = hub.id("group-a-");
        let selected = hub
            .tasks()
            .list_all(&ScheduleQuery {
                schedule_id_prefix: Some(prefix),
                page_size: Some(2),
                ..Default::default()
            })
            .await?;
        ensure!(
            selected.len() == 3 && keys(&selected) == group,
            "incorrect paged prefix result {selected:?}"
        );
        let query = ScheduleQuery {
            status: Some(ScheduleStatus::Active),
            ..Default::default()
        };
        let active = hub.tasks().list_all(&query).await?;
        ensure!(
            active.iter().all(|s| s.status == ScheduleStatus::Active)
                && hub.owned.is_subset(&keys(&active)),
            "missing active schedule or incorrect status"
        );
        hub.tasks().schedule(&other)?.pause().await?;
        let filtered = hub.tasks().list_all(&query).await?;
        ensure!(
            !keys(&filtered).contains(&other) && group.is_subset(&keys(&filtered)),
            "status filter included paused row or dropped active rows"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn pause_and_resume() -> Result<()> {
    exercise(async |hub| {
        let id = hub.create("pause", true, None).await?;
        let first = hub.completed_run(&id, Value::Null).await?;
        hub.tasks().schedule(&id)?.pause().await?;
        let paused = hub.tasks().schedule(&id)?.describe().await?;
        ensure!(
            paused.status == ScheduleStatus::Paused && paused.next_run_at.is_none(),
            "pause did not disarm the schedule"
        );
        hub.barrier("settle").await?;
        let before = hub.starts(&id).await?;
        ensure!(
            before.contains(&first),
            "first target missing from service history"
        );
        let pending = hub.runs.len();
        hub.barrier("observe").await?;
        ensure!(
            hub.runs.len() == pending && hub.starts(&id).await? == before,
            "target ran while paused"
        );
        // Drain only starts already present before the observation window.
        for _ in 0..pending {
            let (prior, _) = hub.runs.try_recv()?;
            ensure!(before.contains(&prior), "unexpected prior execution");
        }
        hub.tasks().schedule(&id)?.resume().await?;
        ensure!(
            hub.tasks().schedule(&id)?.describe().await?.status == ScheduleStatus::Active,
            "resume did not persist"
        );
        let resumed = hub.completed_run(&id, Value::Null).await?;
        ensure!(!before.contains(&resumed), "resume reused a prior target");
        hub.remove(&id).await
    })
    .await
}

// Start system operations as a Python client with default_version does.
struct Versioned<'a> {
    client: &'a mut Client,
    version: &'a str,
    completed: usize,
}
impl ScheduleBackend for Versioned<'_> {
    async fn start_schedule_operation(&mut self, request: CreateInstanceRequest) -> Result<String> {
        ensure!(request.version.is_none(), "schedule client set a version");
        self.client
            .with_default_version(self.version)
            .schedule(request)
            .await
    }
    async fn wait_schedule_operation(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> Result<OrchestrationState> {
        let state = self.client.wait(id, timeout).await?;
        ensure!(
            state.version.as_deref() == Some(self.version),
            "DTS lost the operation version: {:?}",
            state.version
        );
        self.completed += 1;
        Ok(state)
    }
    async fn read_schedule_entity(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.client.read_schedule_entity(id).await
    }
    async fn query_schedule_entities(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        self.client.query_schedule_entities(request).await
    }
}

#[tokio::test]
async fn default_version_client_manages_and_runs_a_schedule() -> Result<()> {
    exercise(async |hub| {
        let id = hub.id("versioned");
        hub.owned.insert(id.clone());
        let mut options = ScheduleCreationOptions::new(&id, &hub.target, 1.0)?;
        options.start_immediately_if_late = true;
        options.orchestration_input = Some(json!("versioned"));
        let mut backend = Versioned {
            client: &mut hub.client,
            version: "2.0",
            completed: 0,
        };
        let mut tasks = ScheduledTaskClient::new(&mut backend)
            .with_worker(Protocol::Python)
            .with_operation_timeout(RPC);
        let mut schedule = tasks.create(options).await?;
        schedule.pause().await?;
        ensure!(schedule.describe().await?.status == ScheduleStatus::Paused);
        schedule.resume().await?;
        ensure!(schedule.describe().await?.status == ScheduleStatus::Active);
        ensure!(backend.completed == 3, "missing versioned operation");
        hub.completed_run(&id, json!("versioned")).await?;
        // An unversioned client shares the same worker.
        hub.remove(&id).await
    })
    .await
}
