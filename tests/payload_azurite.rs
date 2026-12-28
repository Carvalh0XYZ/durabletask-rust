//! Microsoft durabletask-go/payload and durabletask-python large payload scenarios.
//! Run only against the dedicated CI Azurite and DTS containers.
#![cfg(feature = "emulator-tests")]

#[path = "payload_azurite/blob_service.rs"]
mod blob_service;
#[path = "payload_azurite/carryover.rs"]
mod carryover;

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, Context, PythonExecutor, Workflow,
    blob_options::{BlobPolicy, BlobStore},
    executor_turns::Activities as Group,
    payload::{AsyncPayloadStore, PayloadCodec, PayloadError, PayloadPolicy},
    payload_transport::{
        BlobClient, Gzip, HttpBlobs, PythonOptions, PythonStore, azurite::Azurite,
    },
    python_runtime::{Activities, FilterMode, Worker},
    start_request,
    wire::{
        OrchestrationState, OrchestrationStatus, RaiseEventRequest, ScheduleTaskAction,
        TerminateRequest, orchestrator_action::OrchestratorActionType as Action,
        work_item::Request,
    },
    worker_filters::{Settlement, WorkerIntake, WorkerIo},
    worker_options::Registry,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

const LIMIT: usize = 10 * 1024 * 1024;
static HUB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn isolated(case: impl AsyncFnOnce(&Azurite) -> Result<()>) -> Result<()> {
    ensure!(
        std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
        "Azurite tests require CI"
    );
    let storage = Azurite::isolated();
    let result = case(&storage).await;
    let cleanup = storage.delete_container().await;
    result?;
    cleanup?;
    Ok(())
}

type Store = BlobStore<BlobClient<HttpBlobs<Azurite>, Gzip>>;
fn store(storage: &Azurite, compression: Option<bool>) -> Result<Store> {
    let mut options = storage.options();
    if let Some(value) = compression {
        options.compression_enabled = value;
    }
    Ok(BlobStore::new(
        BlobPolicy::new(options)?,
        BlobClient::new(HttpBlobs::new(storage.clone()), Gzip),
    ))
}

fn python(storage: &Azurite) -> Result<PythonStore<'_, HttpBlobs<Azurite>, Gzip>> {
    let mut options = PythonOptions::new("UseDevelopmentStorage=true");
    options.container_name = storage.container();
    options.threshold_bytes = 1024;
    Ok(options.open(HttpBlobs::new(storage.clone()), Gzip)?)
}

#[tokio::test]
async fn v2_and_legacy_tokens_read_the_same_azurite_object() -> Result<()> {
    isolated(async |storage| {
        let blobs = store(storage, None)?;
        let token = blobs.upload_async(b"Azure Blob payload", None).await?;
        let name = token.rsplit('/').next().context("blob name")?;
        ensure!(
            token.starts_with("blob:v2:")
                && name.len() == 32
                && name
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "invalid v2 location"
        );
        ensure!(
            blobs.download_async(&token, LIMIT).await? == b"Azure Blob payload",
            "v2 round trip"
        );
        let token = blobs.upload_async(b"legacy token payload", None).await?;
        let legacy = format!(
            "blob:v1:{}:{}",
            storage.container(),
            token.rsplit('/').next().context("legacy name")?
        );
        ensure!(
            blobs.download_async(&legacy, LIMIT).await? == b"legacy token payload",
            "legacy read"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn azurite_round_trips_each_compression_mode() -> Result<()> {
    for mode in [None, Some(false), Some(true)] {
        isolated(async |storage| {
            let blobs = store(storage, mode)?;
            let payload = b"Azure Blob payload ".repeat(512);
            let token = blobs.upload_async(&payload, None).await?;
            ensure!(token.starts_with("blob:v2:"), "expected v2 token");
            ensure!(
                blobs.download_async(&token, LIMIT).await? == payload,
                "compression round trip"
            );
            let data = storage.raw_blob(&token, LIMIT).await?;
            ensure!(
                data.starts_with(&[31, 139]) == mode.unwrap_or(true),
                "unexpected stored encoding"
            );
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn sixteen_uploaders_share_one_container_generation() -> Result<()> {
    isolated(async |storage| {
        let blobs = Arc::new(store(storage, None)?);
        let mut work = tokio::task::JoinSet::new();
        for count in 1..=16 {
            let blobs = Arc::clone(&blobs);
            work.spawn(async move {
                let data = vec![b'p'; count];
                let token = blobs.upload_async(&data, None).await?;
                ensure!(
                    blobs.download_async(&token, LIMIT).await? == data,
                    "wrong bytes for uploader {count}"
                );
                Ok::<_, anyhow::Error>(())
            });
        }
        let mut results = Vec::new();
        while let Some(result) = work.join_next().await {
            results.push(result);
        }
        for result in results {
            result??;
        }
        ensure!(storage.create_attempts() == 1, "duplicate initialization");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn deleted_container_is_recreated_and_missing_blob_rejected() -> Result<()> {
    isolated(async |storage| {
        let blobs = store(storage, None)?;
        blobs.upload_async(b"first", None).await?;
        ensure!(
            storage.delete_container().await?,
            "expected existing container"
        );
        let token = blobs.upload_async(b"second", None).await?;
        ensure!(
            blobs.download_async(&token, LIMIT).await? == b"second",
            "recreation failed"
        );
        let missing = blobs.upload_async(b"payload", None).await?;
        storage.delete_blob(&missing).await?;
        ensure!(
            matches!(
                blobs.download_async(&missing, LIMIT).await,
                Err(PayloadError::InvalidReference)
            ),
            "missing payload not classified as a reference error"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn python_async_tokens_round_trip_scoped_and_compressed_objects() -> Result<()> {
    for (bytes, owner) in [
        (b"async round-trip payload ".repeat(200), Some("async-1")),
        (vec![b'Z'; 5000], None),
        (b"scoped payload".to_vec(), Some("inst-42")),
    ] {
        isolated(async |storage| {
            let blobs = python(storage)?;
            let token = blobs.upload_async(&bytes, owner).await?;
            ensure!(blobs.recognizes(&token), "unrecognized Python token");
            if let Some(id) = owner {
                ensure!(
                    token.starts_with(&format!("blob:v1:{}:{id}/", storage.container())),
                    "missing instance prefix"
                );
            }
            ensure!(
                storage
                    .raw_blob(&token, LIMIT)
                    .await?
                    .starts_with(&[31, 139]),
                "missing gzip member"
            );
            ensure!(
                blobs.download_async(&token, LIMIT).await? == bytes,
                "Python blob round trip"
            );
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Echo,
    Transform,
    Activity,
    FanOut,
    Event,
    Terminate,
    Small,
}

impl Workflow for Scenario {
    const NAME: &'static str = "payload_azurite";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["produce_large", "make_large"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        match self {
            Self::Echo | Self::Small => Ok(input),
            Self::Transform => Ok(json!({"echo":input["data"],"extra":"A".repeat(3000)})),
            Self::Activity => {
                let action = Action::ScheduleTask(ScheduleTaskAction {
                    name: "produce_large".into(),
                    input: Some(input.to_string()),
                    ..Default::default()
                });
                durabletask::python_task_site!(ctx.python_call::<Value>(action, None, None, None))?
                    .context("activity interrupted")
            }
            Self::FanOut => {
                let mut group = Group::new();
                let tasks = (0..input.as_u64().context("count")?)
                    .map(|i| group.schedule("make_large", json!(i), None))
                    .collect::<Vec<_>>();
                let all = group.when_all(&tasks)?;
                group.wait(ctx, &all)
            }
            Self::Event => ctx.wait_event("big_event"),
            Self::Terminate => ctx.wait_event("never_arrives"),
        }
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("expected Python dispatcher")
    }
}

async fn drive(
    storage: &Azurite,
    scenario: Scenario,
    id: &str,
    waiter: impl Future<Output = Result<OrchestrationState>>,
) -> Result<OrchestrationState> {
    let blobs = python(storage)?;
    let codec = PayloadCodec::new(Some(&blobs), 0, 0)?;
    let mut activities = Activities::default();
    activities.register("produce_large", |_, value| {
        let kb = value.and_then(|v| v.as_u64()).context("missing size")?;
        ensure!(kb == 10, "unexpected activity size");
        Ok(Some(json!("Z".repeat(10 * 1024))))
    })?;
    activities.register("make_large", |_, value| {
        let i = value.and_then(|v| v.as_u64()).context("activity index")?;
        Ok(Some(json!(format!("result-{i}-{}", "D".repeat(2000)))))
    })?;
    let worker = Worker::default();
    worker.set_filters(FilterMode::Automatic)?;
    let run = worker.start(
        Registry {
            orchestrations: &[(Scenario::NAME, "")],
            activities: &[("produce_large", ""), ("make_large", "")],
            entities: &[],
        },
        None,
    )?;
    let mut request = run.request().clone();
    codec.configure_worker(&mut request);
    let mut connection = Client::emulator(8080, "default").await?;
    let mut stream = connection
        .open(&Uuid::new_v4().to_string(), request, Default::default())
        .await?;
    tokio::pin!(waiter);
    loop {
        let item = tokio::select! {
            result=&mut waiter=>return result,
            next=Client::receive(&mut stream,Default::default())=>next?.context("payload worker stream closed")?,
        };
        let token = item.completion_token;
        match item.request.context("missing work")? {
            Request::HealthPing(_) => continue,
            Request::ActivityRequest(mut req) => {
                ensure!(
                    req.orchestration_instance
                        .as_ref()
                        .is_some_and(|instance| instance.instance_id == id),
                    "foreign activity"
                );
                codec.hydrate_async(&mut req).await?;
                activities
                    .dispatch(
                        &req,
                        token,
                        |_, _| {},
                        async |mut response| {
                            codec.externalize_async(&mut response, Some(id)).await?;
                            ensure!(
                                response
                                    .result
                                    .as_deref()
                                    .is_some_and(|s| s.starts_with("blob:v1:")),
                                "activity output was not externalized"
                            );
                            connection.settle(Settlement::Activity(response)).await
                        },
                    )
                    .await?;
            }
            Request::OrchestratorRequest(req) => {
                ensure!(req.instance_id == id, "foreign orchestration");
                let mut req = connection
                    .prepare_orchestrator_request(req, Default::default(), Default::default())
                    .await?;
                codec.hydrate_async(&mut req).await?;
                let mut response = PythonExecutor::default().execute(&scenario, req)?;
                response.completion_token = token;
                codec.externalize_async(&mut response, Some(id)).await?;
                connection
                    .settle(Settlement::Orchestration(response))
                    .await?;
            }
            _ => bail!("unexpected work on isolated hub"),
        }
    }
}

async fn run_case(storage: &Azurite, scenario: Scenario) -> Result<()> {
    let blobs = python(storage)?;
    let mut connection = Client::emulator(8080, "default").await?;
    let id = Uuid::new_v4().to_string();
    let large = "X".repeat(5 * 1024);
    let input = match scenario {
        Scenario::Echo => Some(json!(large)),
        Scenario::Transform => Some(json!({"data":"Y".repeat(5*1024)})),
        Scenario::Small => Some(json!("hello")),
        Scenario::Activity => Some(json!(10)),
        Scenario::FanOut => Some(json!(5)),
        _ => None,
    };
    let mut client = PayloadCodec::new(Some(&blobs), 0, 0)?.client(&mut connection);
    let scheduled = client
        .schedule(start_request(&id, Scenario::NAME, None, input)?)
        .await?;
    ensure!(scheduled == id, "unexpected instance");
    let waiter = async {
        if matches!(scenario, Scenario::Event | Scenario::Terminate) {
            client.wait_started(&id, Duration::from_secs(10)).await?;
            if scenario == Scenario::Event {
                client
                    .raise_event(RaiseEventRequest {
                        instance_id: id.clone(),
                        name: "big_event".into(),
                        input: Some(json!(large).to_string()),
                    })
                    .await?;
            } else {
                client
                    .terminate(TerminateRequest {
                        instance_id: id.clone(),
                        output: Some(json!("X".repeat(3072)).to_string()),
                        ..Default::default()
                    })
                    .await?;
            }
        }
        client
            .wait(
                &id,
                Duration::from_secs(if scenario == Scenario::FanOut { 60 } else { 30 }),
            )
            .await
    };
    let state = tokio::time::timeout(
        Duration::from_secs(75),
        drive(storage, scenario, &id, waiter),
    )
    .await??;
    ensure!(
        connection.purge(&id, false).await?.deleted_instance_count == 1,
        "purge failed"
    );
    if scenario == Scenario::Terminate {
        ensure!(
            state.orchestration_status == i32::from(OrchestrationStatus::Terminated),
            "termination failed"
        );
    } else {
        ensure!(
            state.orchestration_status == i32::from(OrchestrationStatus::Completed),
            "workflow failed"
        );
        let output: Value =
            serde_json::from_str(state.output.as_deref().context("missing output")?)?;
        let expected = match scenario {
            Scenario::Echo | Scenario::Event => json!(large),
            Scenario::Transform => json!({"echo":"Y".repeat(5120),"extra":"A".repeat(3000)}),
            Scenario::Activity => json!("Z".repeat(10240)),
            Scenario::FanOut => Value::Array(
                (0..5)
                    .map(|i| json!(format!("result-{i}-{}", "D".repeat(2000))))
                    .collect(),
            ),
            Scenario::Small => json!("hello"),
            Scenario::Terminate => unreachable!(),
        };
        ensure!(output == expected, "unexpected orchestration output");
    }
    let names = storage.blob_names().await?;
    ensure!(
        names.is_empty() == (scenario == Scenario::Small),
        "unexpected externalization"
    );
    for name in names {
        let token = format!("blob:v1:{}:{name}", storage.container());
        ensure!(
            storage
                .raw_blob(&token, LIMIT)
                .await?
                .starts_with(&[31, 139]),
            "non-gzip object"
        );
    }
    Ok(())
}

#[tokio::test]
async fn dts_externalizes_large_inputs_and_outputs_but_keeps_small_inputs_inline() -> Result<()> {
    let _guard = HUB.lock().await;
    for scenario in [Scenario::Echo, Scenario::Transform, Scenario::Small] {
        isolated(async |storage| run_case(storage, scenario).await).await?;
    }
    Ok(())
}

#[tokio::test]
async fn dts_hydrates_activity_results_and_ordered_fan_in() -> Result<()> {
    let _guard = HUB.lock().await;
    for scenario in [Scenario::Activity, Scenario::FanOut] {
        isolated(async |storage| run_case(storage, scenario).await).await?;
    }
    Ok(())
}

#[tokio::test]
async fn dts_transfers_large_external_events_and_termination_output() -> Result<()> {
    let _guard = HUB.lock().await;
    for scenario in [Scenario::Event, Scenario::Terminate] {
        isolated(async |storage| run_case(storage, scenario).await).await?;
    }
    Ok(())
}
