//! Live DTS and Azurite contracts from Microsoft durabletask-go (Apache-2.0).
use super::{
    Azurite, Client, Duration, HUB, OrchestrationStatus, PayloadCodec, Registry, Request,
    Settlement, Store, Uuid, isolated, json, start_request, store,
};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    HistoryQuery, VersionMatch,
    activity_context::ActivityCall,
    streamed_history::WorkerLimits,
    task_registry::TaskRegistry,
    wire::{
        ActivityFilter, HistoryEvent, OrchestrationFilter, WorkItem, WorkItemFilters,
        WorkerCapability, history_event::EventType as Event,
    },
    worker_completion::{self, Delivery},
    worker_drain::{WorkerExit, worker_run},
    worker_filters::{Admission, Mismatch, Outcome, TaskVersions},
    worker_options::{Filters, Selection, VersionPolicy, WorkerOptions},
    worker_sessions::{cleanup_owned, finish_cleanup},
};
use std::{collections::HashSet, time::SystemTime};
use tokio::time::timeout;

#[tokio::test]
async fn v2_fan_out_externalizes_both_echoes_before_completion_limit() -> Result<()> {
    let _guard = HUB.lock().await;
    let input = "blob-v2-large-payload-".repeat(100_000);
    ensure!(2 * input.len() > WorkerLimits::default().completion_bytes());
    let mut tasks = TaskRegistry::default();
    tasks.add_activity(
        ECHO,
        VERSION,
        Some(Box::new(|_, input| {
            ensure!(input.is_string(), "expected a hydrated string");
            Ok(input)
        })),
    )?;
    tasks.add_orchestrator(
        FAN,
        VERSION,
        &[ECHO],
        Some(Box::new(|o, input| {
            let mut call = ActivityCall::default();
            call.input = Some(input.to_string());
            let mut group = o.concurrent_tasks()?;
            let first = group.activity(ECHO, &call)?;
            let second = group.activity(ECHO, &call)?;
            let left = group.wait(first)?;
            let right = group.wait(second)?;
            ensure!(left == right, "echo results diverged");
            Ok(left)
        })),
    )?;
    Case {
        name: FAN,
        activity: ECHO,
        count: 2,
        input: &input,
        output: &input,
        threshold: 0,
        maximum: 0,
        scheduled: false,
    }
    .run(&tasks)
    .await
}

#[tokio::test]
async fn scheduled_version_filtered_worker_preserves_tags_and_transformed_payload() -> Result<()> {
    let _guard = HUB.lock().await;
    let input = "large-payload-".repeat(128);
    let output = format!("{input}-activity");
    let mut tasks = TaskRegistry::default();
    tasks.add_activity(
        TRANSFORM,
        VERSION,
        Some(Box::new(|_, input| {
            let text = input.as_str().context("activity input missing")?;
            Ok(json!(format!("{text}-activity")))
        })),
    )?;
    tasks.add_orchestrator(
        SCHEDULED,
        VERSION,
        &[TRANSFORM],
        Some(Box::new(|o, input| {
            o.call_activity(TRANSFORM, &input, None)
        })),
    )?;
    Case {
        name: SCHEDULED,
        activity: TRANSFORM,
        count: 1,
        input: &input,
        output: &output,
        threshold: 16,
        maximum: 1024 * 1024,
        scheduled: true,
    }
    .run(&tasks)
    .await
}

const FAN: &str = "DTSBlobV2";
const ECHO: &str = "DTSBlobV2Echo";
const SCHEDULED: &str = "DTSLargePayload";
const TRANSFORM: &str = "DTSLargePayloadEcho";
const VERSION: &str = "2.0";
const WAIT: Duration = Duration::from_secs(45);

struct Case<'a> {
    name: &'static str,
    activity: &'static str,
    count: usize,
    input: &'a str,
    output: &'a str,
    threshold: usize,
    maximum: usize,
    scheduled: bool,
}

impl Case<'_> {
    fn codec<'a>(&self, blobs: &'a Store) -> Result<PayloadCodec<'a, Store>> {
        Ok(PayloadCodec::new(
            Some(blobs),
            self.threshold,
            self.maximum,
        )?)
    }

    fn options(&self) -> WorkerOptions {
        let mut options = WorkerOptions {
            policy: VersionPolicy::new(VersionMatch::Strict, VERSION, VERSION),
            selection: Selection::Automatic,
            retry_attempts: 1,
            orchestrations: 1,
            activities: 2,
            entities: 1,
            ..Default::default()
        };
        if self.scheduled {
            options
                .capabilities
                .push(WorkerCapability::ScheduledTasks.into());
            options.selection = Selection::Explicit(Filters {
                named: WorkItemFilters {
                    orchestrations: vec![OrchestrationFilter::new(self.name, &[VERSION])],
                    activities: vec![ActivityFilter::new(self.activity, &[VERSION])],
                    ..Default::default()
                },
                reject_entities: true,
                ..Default::default()
            });
        }
        options
    }

    async fn run(&self, tasks: &TaskRegistry) -> Result<()> {
        let mut container = None;
        isolated(async |storage: &Azurite| {
            container = Some(storage.clone());
            self.run_worker(storage, tasks).await
        })
        .await?;
        let storage = container.context("missing Azurite fixture")?;
        ensure!(
            storage.blob_names().await?.is_empty(),
            "payloads survived container disposal"
        );
        Ok(())
    }

    async fn run_worker(&self, storage: &Azurite, tasks: &TaskRegistry) -> Result<()> {
        let blobs = store(storage, None)?;
        let codec = self.codec(&blobs)?;
        let id = format!("rust-blob-{}", Uuid::new_v4());
        let worker_id = Uuid::new_v4().to_string();
        let mut client = timeout(WAIT, Client::emulator(8080, "default")).await??;
        let mut connection = timeout(WAIT, Client::emulator(8080, "default")).await??;
        let options = self.options();
        let mut executor = tasks.executor();
        executor.policy = options.policy.clone();
        let orchestrations = [(self.name, VERSION)];
        let activities = [(self.activity, VERSION)];
        let admission = Admission::with_payloads(
            options,
            Registry {
                orchestrations: &orchestrations,
                activities: &activities,
                entities: &[],
            },
            Some(TaskVersions {
                strategy: VersionMatch::Strict,
                worker: VERSION,
                failure: Mismatch::Fail,
            }),
            &codec,
        )?;
        let (owner, handle) = worker_run();
        let drive = admission.run(
            &mut connection,
            &worker_id,
            owner,
            async |item: WorkItem| match item.request.context("missing work item")? {
                Request::OrchestratorRequest(req) => {
                    ensure!(req.instance_id == id, "foreign workflow");
                    match worker_completion::orchestration(
                        &codec,
                        req,
                        item.completion_token,
                        WorkerLimits::default(),
                        |req| executor.orchestrate(req),
                    )
                    .await
                    {
                        Delivery::Orchestration(done) => {
                            Ok(Settlement::Orchestration(done.response))
                        }
                        Delivery::Abandon(_, error) => Err(error),
                        _ => bail!("unexpected completion kind"),
                    }
                }
                Request::ActivityRequest(mut req) => {
                    ensure!(
                        req.orchestration_instance
                            .as_ref()
                            .is_some_and(|instance| instance.instance_id == id),
                        "foreign activity"
                    );
                    codec.hydrate_async(&mut req).await?;
                    let mut reply = executor.activity(req)?;
                    codec.externalize_async(&mut reply, Some(&id)).await?;
                    Ok(Settlement::Activity(reply))
                }
                _ => bail!("unexpected work on isolated hub"),
            },
            |outcome| matches!(outcome, Outcome::Heartbeat | Outcome::Executed),
        );
        tokio::pin!(drive);
        let result = tokio::select! {
            worker = &mut drive => worker.and_then(|()| Err(anyhow::anyhow!("worker stopped early"))),
            observed = timeout(WAIT + WAIT, self.observe(storage, &blobs, &mut client, &id)) => {
                handle.stop();
                let drain = async {
                    timeout(WAIT, &mut drive).await??;
                    ensure!(handle.wait().await == WorkerExit::Drained, "worker did not drain");
                    Ok(())
                }.await;
                finish_cleanup(observed.context("service scenario deadline").and_then(|r| r), drain)
            }
        };
        if result.is_err() {
            let cleanup = cleanup_owned(
                &mut client,
                std::slice::from_ref(&id),
                &[],
                WAIT,
                async || {},
            )
            .await;
            return finish_cleanup(result, cleanup);
        }
        result
    }

    async fn observe(
        &self,
        storage: &Azurite,
        blobs: &Store,
        client: &mut Client,
        id: &str,
    ) -> Result<()> {
        let mut start = start_request(id, self.name, Some(VERSION), Some(json!(self.input)))?;
        if self.scheduled {
            start.scheduled_start_timestamp =
                Some((SystemTime::now() + Duration::from_millis(250)).into());
            start.add_tags(&[("scenario".into(), "large-payload".into())].into())?;
        }
        let query = HistoryQuery::new("", 0, 0)?;
        let hydrated = {
            let mut external = self.codec(blobs)?.client(client);
            ensure!(
                external.schedule(start).await? == id,
                "wrong instance accepted"
            );
            let state = external.wait(id, WAIT).await?;
            ensure!(
                state.orchestration_status == i32::from(OrchestrationStatus::Completed),
                "workflow did not complete: {:?}",
                state.failure_details
            );
            ensure!(
                state.output.as_deref() == Some(serde_json::to_string(self.output)?.as_str()),
                "workflow output differs from the expected JSON"
            );
            if self.scheduled {
                ensure!(
                    state
                        .tags
                        .get("scenario")
                        .is_some_and(|tag| tag == "large-payload"),
                    "scenario tag lost"
                );
            }
            external.history(id, &query).await?
        };
        let raw = client.history(id, &query).await?;
        ensure!(
            raw.execution_id == hydrated.execution_id && raw.events.len() == hydrated.events.len(),
            "history identity or length changed"
        );
        self.verify(storage, &raw.events, &hydrated.events).await?;
        ensure!(
            client.purge(id, false).await?.deleted_instance_count == 1,
            "purge did not delete one workflow"
        );
        ensure!(
            client.get(id, false).await?.is_none(),
            "purged workflow still exists"
        );
        Ok(())
    }

    async fn verify(
        &self,
        storage: &Azurite,
        raw: &[HistoryEvent],
        hydrated: &[HistoryEvent],
    ) -> Result<()> {
        let input = serde_json::to_string(self.input)?;
        let output = serde_json::to_string(self.output)?;
        let mut pending = HashSet::new();
        let mut completed = 0;
        let mut starts = 0;
        let mut ends = 0;
        let mut objects = HashSet::new();
        for (record, resolved) in raw.iter().zip(hydrated) {
            ensure!(record.event_id == resolved.event_id, "history IDs changed");
            let (token, bytes, expected) = match (&record.event_type, &resolved.event_type) {
                (Some(Event::ExecutionStarted(a)), Some(Event::ExecutionStarted(b))) => {
                    starts += 1;
                    ensure!(
                        a.name == self.name && a.version.as_deref() == Some(VERSION),
                        "wrong workflow registration"
                    );
                    (&a.input, &b.input, &input)
                }
                (Some(Event::TaskScheduled(a)), Some(Event::TaskScheduled(b))) => {
                    ensure!(
                        completed == 0 && pending.insert(record.event_id),
                        "activities were serialized or duplicated"
                    );
                    ensure!(
                        a.name == self.activity && a.version.as_deref() == Some(VERSION),
                        "wrong activity registration"
                    );
                    (&a.input, &b.input, &input)
                }
                (Some(Event::TaskCompleted(a)), Some(Event::TaskCompleted(b))) => {
                    ensure!(
                        pending.remove(&a.task_scheduled_id),
                        "unmatched activity completion"
                    );
                    completed += 1;
                    (&a.result, &b.result, &output)
                }
                (Some(Event::ExecutionCompleted(a)), Some(Event::ExecutionCompleted(b))) => {
                    ends += 1;
                    ensure!(
                        completed == self.count && pending.is_empty(),
                        "workflow finished before fan-in"
                    );
                    (&a.result, &b.result, &output)
                }
                _ => continue,
            };
            let token = token.as_deref().context("missing persisted payload")?;
            ensure!(
                token.starts_with("blob:v2:"),
                "payload was not a V2 reference"
            );
            ensure!(
                bytes.as_ref() == Some(expected),
                "resolved history JSON differs"
            );
            let object = token.rsplit('/').next().context("missing object name")?;
            objects.insert(object.to_owned());
            ensure!(
                storage
                    .raw_blob(token, super::LIMIT)
                    .await?
                    .starts_with(&[31, 139]),
                "expected a compressed blob"
            );
        }
        ensure!(
            starts == 1 && ends == 1 && completed == self.count && pending.is_empty(),
            "incomplete service history"
        );
        let listed: HashSet<_> = storage.blob_names().await?.into_iter().collect();
        ensure!(listed == objects, "missing or unreferenced Azurite objects");
        Ok(())
    }
}
