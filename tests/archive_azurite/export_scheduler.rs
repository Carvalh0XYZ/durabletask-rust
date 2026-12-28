//! Microsoft durabletask-go/tests/durabletaskscheduler/dts_export_history_test.go.
//! Requires exclusive use of an empty DTS hub and the archive Azurite fixture.
use super::{Fixture, fetch};
use anyhow::{Context as _, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use durabletask::{
    Client, Context, HistoryQuery, InstanceIdQuery, Retry, Workflow,
    archive_delivery::decode_history_object,
    export_client::{
        ExportJobQuery, ExportJobSnapshot,
        options::{GoExportDefaults, GoExportOptions},
        snapshot::ExportConfigSnapshot,
        worker::{ExportHistoryWorker, ExportProgress},
    },
    export_models::{ExportFormatKind, ExportJobStatus, ExportMode},
    resilience::WorkerPolicy,
    start_request,
    wire::OrchestrationStatus as Status,
    worker_drain::{WorkerExit, worker_run},
};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::HashSet,
    time::{Duration, SystemTime},
};
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(60);
const JOB_WAIT: Duration = Duration::from_secs(240);

#[tokio::test]
async fn scheduler_exports_two_generations_to_azurite() -> Result<()> {
    let fixture = Fixture::new()?;
    let mut client = timeout(WAIT, Client::emulator(8080, "default")).await??;
    let mut app = client.clone();
    let mut system = client.clone();
    let mut exporter = ExportHistoryWorker::new(fixture.sink(&[])?, HistoryQuery::new("", 0, 0)?)?;
    let (app_run, stop_app) = worker_run();
    let (export_run, stop_export) = worker_run();
    let name = format!("dts-export-{}", Uuid::new_v4().simple());
    let mut owned = Owned {
        job: name.clone(),
        subjects: Vec::new(),
        first: None,
        submitted: false,
    };
    let app_id = format!("{name}-app");
    let system_id = format!("{name}-system");
    let activity_count = Cell::new(0usize);
    let policy = WorkerPolicy::new(30.0, 0.0, 5, 1.0, 30.0)?;
    let serve = app.work_with_control(&app_id, &Subject, policy, None, app_run, |_| true);
    let export = exporter.run(
        &mut system,
        &system_id,
        policy,
        Default::default(),
        export_run,
        |progress| {
            if progress == ExportProgress::Activity {
                activity_count.set(activity_count.get() + 1);
            }
            true
        },
    );
    let manage = async {
        let result = timeout(Duration::from_secs(300), async {
            let from = SystemTime::now();
            for index in 0..3 {
                let id = format!("{name}-subject-{index}");
                let input = format!("subject-{index}");
                let request = start_request(
                    &id,
                    Subject::NAME,
                    Some(Subject::VERSION),
                    Some(json!(input)),
                )?;
                owned.subjects.push(id.clone());
                ensure!(
                    client.schedule(request).await? == id,
                    "unexpected subject ID"
                );
                let state = client.wait(&id, WAIT).await?;
                ensure!(
                    state.orchestration_status() == Status::Completed
                        && state.decode_output::<String>()? == Some(format!("echo:{input}")),
                    "subject {id} failed"
                );
            }
            require_indexed(&mut client, from, &owned.subjects).await?;
            let prefix = format!("{name}/");
            let defaults = GoExportDefaults::new(&fixture.primary, &prefix)?;
            let mut options = GoExportOptions {
                job_id: name.clone(),
                mode: Some(ExportMode::Batch),
                completed_time_from: Some(DateTime::<Utc>::from(from)),
                completed_time_to: Some(SystemTime::now().into()),
                max_instances_per_batch: 2,
                ..Default::default()
            };
            owned.submitted = true;
            client
                .export_history()
                .job(&name)?
                .create_go(&options, &defaults)
                .await?;
            let first = completed(&mut client, &name).await?;
            let first_id = driver(&first, &name)?;
            owned.first = Some(first_id.to_owned());
            let Some(ExportConfigSnapshot::Go(config)) = first.config.as_ref() else {
                anyhow::bail!("missing Go export configuration")
            };
            let destination = config.destination.as_ref().context("missing destination")?;
            ensure!(
                destination.container.as_deref() == Some(fixture.primary.as_str())
                    && destination.prefix.as_deref() == Some(prefix.as_str()),
                "destination changed"
            );
            ensure!(
                config.max_instances_per_batch == Some(2),
                "batch size changed"
            );
            let page = client
                .export_history()
                .list_all(&ExportJobQuery {
                    job_id_prefix: name.clone(),
                    ..Default::default()
                })
                .await?;
            ensure!(
                page.unreadable.is_empty()
                    && page.jobs.len() == 1
                    && page.jobs[0].job_id == name
                    && page.jobs[0].status == ExportJobStatus::Completed,
                "listed job does not match completed job"
            );
            ensure!(
                client.wait(first_id, WAIT).await?.orchestration_status() == Status::Completed,
                "first driver failed"
            );
            let ids = read_archive(fixture.primary.clone(), prefix.clone()).await?;
            ensure!(
                owned.subjects.iter().all(|id| ids.contains(id)),
                "missing subject archive"
            );
            ensure!(
                i64::try_from(ids.len())? == first.exported_instances,
                "archive count disagrees with entity"
            );
            let previous = activity_count.get();
            options.completed_time_to = Some(SystemTime::now().into());
            options.max_instances_per_batch = 0;
            client
                .export_history()
                .job(&name)?
                .create_go(&options, &defaults)
                .await?;
            let recreated = client.export_history().job(&name)?.describe().await?;
            let second_id = driver(&recreated, &name)?;
            ensure!(
                second_id != first_id
                    && first.created_at.is_some()
                    && recreated.created_at == first.created_at,
                "recreation lost generation or creation time"
            );
            let retained = client
                .get(first_id, false)
                .await?
                .context("first generation disappeared")?;
            ensure!(
                retained.orchestration_status() == Status::Completed,
                "first generation changed"
            );
            let second = completed(&mut client, &name).await?;
            ensure!(
                driver(&second, &name)? == second_id,
                "second generation changed"
            );
            ensure!(
                second
                    .last_modified_at
                    .context("missing second modification")?
                    > first
                        .last_modified_at
                        .context("missing first modification")?,
                "recreation made no progress"
            );
            ensure!(
                client.wait(second_id, WAIT).await?.orchestration_status() == Status::Completed,
                "second driver failed"
            );
            ensure!(
                activity_count.get() > previous,
                "second generation ran no activities"
            );
            Ok::<_, anyhow::Error>(())
        })
        .await;
        let cleanup = timeout(WAIT, owned.cleanup(&mut client)).await;
        stop_app.stop();
        stop_export.stop();
        (result, cleanup)
    };
    let (app_result, export_result, (outcome, cleanup)) =
        timeout(Duration::from_secs(390), async {
            tokio::join!(Box::pin(serve), Box::pin(export), Box::pin(manage))
        })
        .await?;
    app_result.context("subject worker")?;
    export_result.context("export worker")?;
    ensure!(
        stop_app.wait().await == WorkerExit::Drained
            && stop_export.wait().await == WorkerExit::Drained,
        "worker drain failed"
    );
    cleanup.context("scheduler cleanup deadline")??;
    outcome.context("scheduler export deadline")?
}

struct Subject;
impl Workflow for Subject {
    const NAME: &'static str = "DTSExportSubject";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["DTSExportEcho"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        ctx.activity(
            "DTSExportEcho",
            input,
            Retry {
                attempts: 1,
                delay: Duration::ZERO,
            },
        )
    }
    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        ensure!(name == "DTSExportEcho", "unexpected activity");
        Ok(json!(format!(
            "echo:{}",
            input.as_str().context("subject input")?
        )))
    }
}

// Scan the same terminal index used by the activity. A missing row fails the
// precondition rather than allowing a successful but empty batch.
async fn require_indexed(client: &mut Client, from: SystemTime, ids: &[String]) -> Result<()> {
    let mut query = InstanceIdQuery {
        runtime_status: vec![Status::Completed, Status::Failed, Status::Terminated],
        completed_time_from: Some(from.into()),
        page_size: 100,
        ..Default::default()
    };
    let mut listed = HashSet::new();
    let mut cursors = HashSet::new();
    for _ in 0..100 {
        let page = client.list_instance_ids(&query).await?;
        listed.extend(page.instance_ids);
        if ids.iter().all(|id| listed.contains(id)) {
            return Ok(());
        }
        let Some(key) = page.last_instance_key else {
            break;
        };
        ensure!(cursors.insert(key.clone()), "terminal index cursor cycle");
        query.continuation_token = Some(key);
    }
    anyhow::bail!("completed subjects are missing from the scheduler's terminal index")
}

async fn completed(client: &mut Client, name: &str) -> Result<ExportJobSnapshot> {
    let job = client
        .export_history()
        .job(name)?
        .wait(JOB_WAIT, Duration::from_secs(1))
        .await?;
    ensure!(
        job.status == ExportJobStatus::Completed
            && job.last_error.as_deref().unwrap_or_default().is_empty(),
        "export failed: {:?}",
        job.last_error
    );
    ensure!(
        job.scanned_instances >= 3 && job.scanned_instances == job.exported_instances,
        "incomplete export counts"
    );
    Ok(job)
}
fn driver<'a>(job: &'a ExportJobSnapshot, name: &str) -> Result<&'a str> {
    let id = job
        .orchestrator_instance_id
        .as_deref()
        .context("missing driver ID")?;
    let token = id
        .strip_prefix(&format!("ExportJob-{name}-"))
        .context("foreign driver")?;
    ensure!(
        token.len() == 32
            && token
                .bytes()
                .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f')),
        "invalid generation token"
    );
    Ok(id)
}

struct Owned {
    job: String,
    subjects: Vec<String>,
    first: Option<String>,
    submitted: bool,
}
impl Owned {
    async fn cleanup(&self, client: &mut Client) -> Result<()> {
        let mut errors = Vec::new();
        if self.submitted
            && let Err(error) = client.export_history().job(&self.job)?.delete().await
        {
            errors.push(format!("delete job: {error:#}"));
        }
        for id in self.first.iter().chain(&self.subjects) {
            let cleanup = async {
                if let Some(state) = client.get(id, false).await? {
                    if !state.orchestration_status().is_complete() {
                        client.terminate(id, None, false).await?;
                        client.wait(id, WAIT).await?;
                    }
                    client.purge(id, false).await?;
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = cleanup {
                errors.push(format!("clean {id}: {error:#}"));
            }
        }
        ensure!(errors.is_empty(), "{}", errors.join(", "));
        Ok(())
    }
}

// The isolated container holds only generated ASCII names. Reject extra
// pages, encoded names and foreign prefixes before using a name in a GET.
async fn read_archive(container: String, prefix: String) -> Result<HashSet<String>> {
    tokio::task::spawn_blocking(move || {
        let response = fetch(
            "GET",
            &format!("{container}?restype=container&comp=list&include=metadata"),
        )?;
        ensure!(
            response.status() == 200,
            "container listing failed: {}",
            response.status()
        );
        let xml = std::str::from_utf8(response.body())?;
        ensure!(
            xml.contains("<EnumerationResults")
                && xml.trim_end().ends_with("</EnumerationResults>"),
            "incomplete container listing"
        );
        ensure!(
            !xml.split_once("<NextMarker>")
                .is_some_and(|(_, rest)| !rest.starts_with("</NextMarker>")),
            "unexpected additional page in isolated container"
        );
        let mut ids = HashSet::new();
        for entry in xml.split("<Blob>").skip(1) {
            let (blob, _) = entry
                .split_once("</Blob>")
                .context("incomplete blob record")?;
            let (_, raw) = blob
                .split_once("<Name>")
                .or_else(|| blob.split_once("<Name Encoded=\"false\">"))
                .context("missing blob name")?;
            let (name, _) = raw.split_once("</Name>").context("invalid blob name")?;
            let hash = name
                .strip_prefix(&prefix)
                .and_then(|tail| tail.strip_suffix(".jsonl.gz"))
                .context("unexpected blob path")?;
            ensure!(
                hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit()),
                "invalid history file name"
            );
            let response = fetch("GET", &format!("{container}/{name}"))?;
            ensure!(
                response.status() == 200,
                "download failed: {}",
                response.status()
            );
            let headers = response.headers();
            ensure!(
                headers
                    .get("content-type")
                    .is_some_and(|v| v == "application/gzip")
                    && !headers.contains_key("content-encoding"),
                "opaque gzip properties missing"
            );
            let encoded = headers
                .get("x-ms-meta-instanceidbase64")
                .context("missing instance ID metadata")?
                .to_str()?;
            let id = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded)?)?;
            ensure!(!id.is_empty(), "empty instance ID");
            let xml_lower = blob.to_ascii_lowercase();
            let tag = "<instanceidbase64>";
            let pos = xml_lower
                .find(tag)
                .context("missing listed instance metadata")?
                + tag.len();
            ensure!(
                blob[pos..]
                    .split_once('<')
                    .is_some_and(|(text, _)| text == encoded),
                "listed and downloaded metadata differ"
            );
            let events =
                decode_history_object(response.body(), ExportFormatKind::JsonlGzip, 64 << 20)?;
            ensure!(
                events.iter().any(|e| e["type"] == "ExecutionStarted"
                    && e["executionStarted"]["instanceId"] == id)
                    && events.iter().any(|e| e["type"] == "ExecutionCompleted"),
                "missing workflow boundaries for {id}"
            );
            ensure!(ids.insert(id), "duplicate instance archive");
        }
        Ok::<_, anyhow::Error>(ids)
    })
    .await?
}
