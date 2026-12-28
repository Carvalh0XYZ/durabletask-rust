//! Microsoft durabletask-go/tests/durabletaskscheduler/dts_payload_routing_review_test.go.
use super::{HUB, isolated, store};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client,
    payload::{AsyncPayloadStore, FileStore, MemoryStore, PayloadCodec},
    rollover::ContinueAsNew,
    start_request,
    task_registry::TaskRegistry,
    wire::{
        OrchestrationStatus as Status, RaiseEventRequest, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action, work_item::Request,
    },
    worker_completion::{self, Delivery, FilePayloads},
    worker_filters::{Settlement, WorkerIntake, WorkerIo},
    worker_options::{Registry, Selection, WorkerOptions},
};
use ring::digest::{SHA256, digest};
use serde_json::Value;
use std::{fs, time::Duration};
use tokio::time::timeout;
use uuid::Uuid;

const BYTES: usize = 5 * 1024 * 1024;
const EVENT_WAIT: Duration = Duration::from_secs(60);
const BUDGET: Duration = Duration::from_secs(90);
const CLEANUP: Duration = Duration::from_secs(30);

#[tokio::test]
async fn memory_retains_five_mib_across_executions() -> Result<()> {
    let _guard = HUB.lock().await;
    run(&MemoryStore::default()).await
}

#[tokio::test]
async fn file_retains_five_mib_across_executions() -> Result<()> {
    let _guard = HUB.lock().await;
    require_ci()?;
    let root = std::env::temp_dir().join(format!("dts-carryover-{}", Uuid::new_v4()));
    let mut directory = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root)?;
    let result = async {
        let files = FilePayloads::new(FileStore::new(&root, 0)?);
        run(&files).await?;
        ensure!(
            fs::read_dir(&root)?.next().transpose()?.is_some(),
            "no file published"
        );
        Ok(())
    }
    .await;
    fs::remove_dir_all(&root)?;
    result
}

#[tokio::test]
async fn blob_retains_five_mib_across_executions() -> Result<()> {
    let _guard = HUB.lock().await;
    isolated(async |storage| {
        let blobs = store(storage, None)?;
        run(&blobs).await?;
        ensure!(!storage.blob_names().await?.is_empty(), "no blob published");
        Ok(())
    })
    .await
}

fn require_ci() -> Result<()> {
    ensure!(
        std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
        "carryover tests require isolated CI"
    );
    Ok(())
}

fn sha256(content: &str) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(64);
    for byte in digest(&SHA256, content.as_bytes()).as_ref() {
        write!(hex, "{byte:02x}").expect("writing to a string is infallible");
    }
    hex
}

fn registry(name: &str) -> Result<TaskRegistry> {
    let mut tasks = TaskRegistry::default();
    tasks.add_orchestrator(
        name,
        "",
        &[],
        Some(Box::new(|turn, input| {
            let continued = input.as_bool().context("expected generation flag")?;
            let event = if continued { "large" } else { "continue" };
            let (_, value) = turn
                .context
                .wait_any_event(&[event], EVENT_WAIT)?
                .context("event timed out")?;
            if !continued {
                turn.context.continue_as_new(ContinueAsNew {
                    input: Some(Value::Bool(true)),
                    keep_events: true,
                    ..Default::default()
                })?;
                return Ok(Value::Null);
            }
            let content = value.as_str().context("large event is not a string")?;
            ensure!(content.len() == BYTES, "unexpected event size");
            Ok(Value::String(sha256(content)))
        })),
    )?;
    Ok(tasks)
}

async fn send_events<S: AsyncPayloadStore>(
    connection: &mut Client,
    store: &S,
    id: &str,
    name: &str,
) -> Result<()> {
    let mut client = PayloadCodec::new(Some(store), 0, 0)?.client(connection);
    let scheduled = client
        .schedule(start_request(id, name, None, Some(Value::Bool(false)))?)
        .await?;
    ensure!(scheduled == id, "unexpected scheduled instance");
    let started = client.wait_started(id, BUDGET).await?;
    let original = started
        .execution_id
        .filter(|v| !v.is_empty())
        .context("missing first execution ID")?;
    let content = "x".repeat(BYTES);
    let expected = sha256(&content);
    client
        .raise_event(RaiseEventRequest {
            instance_id: id.to_owned(),
            name: "large".into(),
            input: Some(serde_json::to_string(&content)?),
        })
        .await?;
    client
        .raise_event(RaiseEventRequest {
            instance_id: id.to_owned(),
            name: "continue".into(),
            input: None,
        })
        .await?;
    let completed = client.wait(id, BUDGET).await?;
    ensure!(
        completed.orchestration_status == i32::from(Status::Completed),
        "carryover failed: {:?}",
        completed.failure_details
    );
    let next = completed
        .execution_id
        .filter(|v| !v.is_empty())
        .context("missing next execution ID")?;
    ensure!(
        next != original,
        "instance did not advance to a new execution"
    );
    let actual: String = serde_json::from_str(
        completed
            .output
            .as_deref()
            .context("missing SHA-256 output")?,
    )?;
    ensure!(
        actual == expected,
        "the second execution received different content"
    );
    Ok(())
}
async fn exercise<S: AsyncPayloadStore>(
    connection: &mut Client,
    store: &S,
    id: &str,
) -> Result<()> {
    let name = format!("DTSReviewCarryover-{}", Uuid::new_v4());
    let tasks = registry(&name)?;
    let codec = PayloadCodec::new(Some(store), 0, 0)?;
    let subscription = WorkerOptions {
        selection: Selection::Automatic,
        orchestrations: 1,
        retry_attempts: 1,
        ..Default::default()
    }
    .prepare_with_payloads(
        Registry {
            orchestrations: &[(&name, "")],
            ..Default::default()
        },
        &codec,
    )?;
    let mut worker = Client::emulator(8080, "default").await?;
    let mut stream = worker
        .open(
            &Uuid::new_v4().to_string(),
            subscription.request(),
            Default::default(),
        )
        .await?;
    let scenario = send_events(connection, store, id, &name);
    tokio::pin!(scenario);
    let mut reference: Option<String> = None;
    let mut delivered = false;
    loop {
        // Listen only between settlements. Once accepted, the delivery owns
        // the stream through the final upload and completion acknowledgement.
        let item = tokio::select! {
            result=&mut scenario=>{
                result?;
                ensure!(delivered,"the next execution did not receive the retained reference");
                return Ok(())
            },
            item=Client::receive(&mut stream,Default::default())=>item?.context("carryover stream closed")?,
        };
        let request = match item.request.context("empty work item")? {
            Request::HealthPing(_) => continue,
            Request::OrchestratorRequest(request) => request,
            _ => bail!("unexpected work on filtered stream"),
        };
        ensure!(
            request.instance_id == id,
            "foreign instance on filtered stream"
        );
        let request = worker
            .prepare_orchestrator_request(request, Default::default(), Default::default())
            .await?;
        for record in request.past_events.iter().chain(&request.new_events) {
            if let Some(Event::EventRaised(event)) = &record.event_type
                && event.name == "large"
            {
                let wire = event
                    .input
                    .as_deref()
                    .context("missing external event payload")?;
                ensure!(wire.len() < BYTES, "large event arrived inline");
                if let Some(carried) = reference.as_deref() {
                    ensure!(wire == carried, "wrong reference delivered after rollover");
                    delivered = true;
                }
            }
        }
        let delivery = worker_completion::orchestration(
            &codec,
            request,
            item.completion_token,
            Default::default(),
            |turn| tasks.executor().orchestrate(turn),
        )
        .await;
        let completion = match delivery {
            Delivery::Orchestration(completion) => completion,
            Delivery::Abandon(_, error) => {
                return Err(error.context("carryover execution rejected"));
            }
            _ => bail!("wrong settlement route"),
        };
        for action in &completion.response.actions {
            let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
                continue;
            };
            if end.orchestration_status != i32::from(Status::ContinuedAsNew) {
                continue;
            }
            ensure!(reference.is_none(), "unexpected additional rollover");
            let [record] = end.carryover_events.as_slice() else {
                bail!("expected only the unmatched event")
            };
            let Some(Event::EventRaised(event)) = &record.event_type else {
                bail!("wrong carryover event type")
            };
            ensure!(event.name == "large", "consumed signal was retained");
            let wire = event
                .input
                .as_deref()
                .context("missing carryover reference")?;
            ensure!(wire.len() < BYTES, "carryover was not externalized");
            let mut restored = event.input.clone();
            codec.hydrate_async(&mut restored).await?;
            let content: String =
                serde_json::from_str(restored.as_deref().context("missing stored event")?)?;
            ensure!(
                content.len() == BYTES && content.bytes().all(|b| b == b'x'),
                "corrupt carryover bytes"
            );
            reference = Some(wire.to_owned());
        }
        worker
            .settle(Settlement::Orchestration(completion.response))
            .await?;
    }
}

async fn cleanup(client: &mut Client, id: &str) -> Result<()> {
    let Some(state) = client.get(id, false).await? else {
        return Ok(());
    };
    if !Status::try_from(state.orchestration_status)?.is_complete() {
        client.terminate(id, None, false).await?;
        client.wait(id, CLEANUP).await?;
    }
    client.purge_orchestration_state(id, None).await?;
    ensure!(
        client.get(id, false).await?.is_none(),
        "owned instance remains after purge"
    );
    Ok(())
}

async fn run<S: AsyncPayloadStore>(store: &S) -> Result<()> {
    require_ci()?;
    let mut client = timeout(CLEANUP, Client::emulator(8080, "default")).await??;
    let id = format!("go-review-carryover-{}", Uuid::new_v4());
    let result = timeout(BUDGET, exercise(&mut client, store, &id))
        .await
        .context("carryover scenario deadline")
        .and_then(std::convert::identity);
    let cleaned = timeout(CLEANUP, cleanup(&mut client, &id))
        .await
        .context("instance cleanup deadline")
        .and_then(std::convert::identity);
    match (result, cleaned) {
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("instance cleanup also failed: {cleanup:#}")))
        }
        (Err(error), _) | (_, Err(error)) => Err(error),
        _ => Ok(()),
    }
}
