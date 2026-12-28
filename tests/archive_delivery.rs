// Adapted from durabletask-python/tests/durabletask/extensions/history_export.
use anyhow::Result;
use durabletask::{
    archive_delivery::{ArchiveRequest, LocalArchive, blob_name, register},
    entity_dispatch::EntityRegistry,
    export_client::ExportJobQuery,
    export_models::{
        ExportDestination, ExportFilter, ExportFormat, ExportFormatKind as Kind,
        ExportJobCreationOptions, ExportJobStatus as Status, ExportMode, ExportTime,
    },
    memory_rewind::RewindStore,
    wire::{
        EntityBatchRequest, EntityBatchResult, ExecutionCompletedEvent, ExecutionStartedEvent,
        OperationRequest, OrchestrationInstance, OrchestrationStatus as S,
        operation_action::OperationActionType as Action, operation_result::ResultType as Outcome,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::time::Duration;

fn options(kind: Kind) -> ExportJobCreationOptions {
    let mut config = ExportJobCreationOptions::new(
        ExportMode::Batch,
        ExportFilter::new(
            "2025-01-01T00:00:00Z".parse().unwrap(),
            Some("2025-01-02T00:00:00Z".parse().unwrap()),
        ),
        ExportDestination::new("exports", Some("run-1/".into())).unwrap(),
    );
    config.max_instances_per_batch = 2;
    config.format.kind = kind;
    config
}
fn history() -> RewindStore {
    let mut hub = RewindStore::default();
    for id in ["v1/x", "v1_x", "third", "running", "outside"] {
        hub.insert(ExecutionStartedEvent {
            name: "echo".into(),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: id.into(),
                execution_id: Some(format!("exec-{id}")),
            }),
            input: Some(json!(id).to_string()),
            ..Default::default()
        })
        .unwrap();
        hub.commit_pending(id);
        if id != "running" {
            hub.finish(
                id,
                ExecutionCompletedEvent {
                    orchestration_status: S::Completed.into(),
                    result: Some(json!(id).to_string()),
                    failure_details: None,
                },
                Timestamp {
                    seconds: if id == "outside" {
                        1735776000
                    } else {
                        1735689601
                    },
                    nanos: 0,
                },
            );
        }
    }
    hub
}

fn dispatch(
    registry: &EntityRegistry,
    state: Option<String>,
    ops: &[(&str, Value)],
) -> EntityBatchResult {
    let result = registry
        .execute(
            EntityBatchRequest {
                instance_id: "@exportjobentity@one".into(),
                entity_state: state,
                operations: ops
                    .iter()
                    .enumerate()
                    .map(|(index, (name, value))| OperationRequest {
                        request_id: format!("request-{index}"),
                        operation: (*name).into(),
                        input: (!value.is_null()).then(|| value.to_string()),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            "delivery".into(),
        )
        .unwrap();
    assert!(result.failure_details.is_none());
    assert_eq!(result.results.len(), ops.len());
    result
}
fn state(result: &EntityBatchResult) -> Value {
    serde_json::from_str(result.entity_state.as_deref().unwrap()).unwrap()
}
fn create() -> (&'static str, Value) {
    ("create", json!({"config":options(Kind::Json)}))
}
fn failure(id: &str) -> Value {
    json!({"instance_id":id,"reason":"timeout","attempt_count":3,"last_attempt":"2026-01-01T00:00:00Z"})
}

#[test]
fn scheduled_creation_progress_and_revival() -> Result<()> {
    let mut registry = EntityRegistry::default();
    register(&mut registry)?;
    let first = dispatch(&registry, None, &[create()]);
    let fresh = state(&first);
    assert_eq!(fresh["schema_version"], "1.0");
    assert_eq!(fresh["status"], "Active");
    assert_eq!(fresh["config"]["destination"]["container"], "exports");
    assert_eq!(fresh["failures"], json!([]));
    assert_eq!(first.actions.len(), 1);
    let Some(Action::StartNewOrchestration(action)) = &first.actions[0].operation_action_type
    else {
        panic!("missing driver")
    };
    assert_eq!(action.name, "export_job_orchestrator");
    assert_eq!(action.instance_id, "export-job-one");
    assert_eq!(
        serde_json::from_str::<Value>(action.input.as_deref().unwrap())?["config"],
        fresh["config"]
    );
    let progress = dispatch(
        &registry,
        first.entity_state,
        &[
            (
                "commit_checkpoint",
                json!({"scanned_delta":10,"exported_delta":8,"failed_delta":2,"last_instance_key":"ts|inst-9","failures":[failure("x")]}),
            ),
            (
                "commit_checkpoint",
                json!({"scanned_delta":5,"exported_delta":5}),
            ),
            create(),
            ("commit_checkpoint", json!({"exported_delta":-1})),
        ],
    );
    assert!(progress.actions.is_empty());
    for outcome in &progress.results[2..] {
        assert!(matches!(outcome.result_type, Some(Outcome::Failure(_))));
    }
    let saved = state(&progress);
    assert_eq!(saved["status"], "Active");
    assert_eq!(saved["scanned_instances"], 15);
    assert_eq!(saved["exported_instances"], 13);
    assert_eq!(saved["failed_instances"], 2);
    assert_eq!(saved["checkpoint"]["last_instance_key"], "ts|inst-9");
    assert!(saved["last_checkpoint_time"].is_string());
    assert_eq!(saved["failures"].as_array().unwrap().len(), 1);
    let failed = dispatch(
        &registry,
        progress.entity_state,
        &[
            ("mark_failed", json!({"reason":"boom"})),
            ("mark_failed", json!({"reason":"lost"})),
            ("commit_checkpoint", json!({"scanned_delta":1})),
        ],
    );
    assert_eq!(state(&failed)["status"], "Failed");
    assert_eq!(state(&failed)["last_error"], "boom");
    assert!(matches!(
        failed.results[2].result_type,
        Some(Outcome::Failure(_))
    ));
    let revived = dispatch(&registry, failed.entity_state, &[create()]);
    assert_eq!(revived.actions.len(), 1);
    for key in [
        "status",
        "checkpoint",
        "scanned_instances",
        "exported_instances",
        "failed_instances",
        "last_checkpoint_time",
        "last_error",
        "failures",
        "orchestrator_instance_id",
    ] {
        assert_eq!(state(&revived)[key], fresh[key], "{key}");
    }
    assert_eq!(
        state(&revived)["orchestrator_instance_id"],
        "export-job-one"
    );
    let done = dispatch(
        &registry,
        revived.entity_state,
        &[("mark_completed", Value::Null)],
    );
    assert_eq!(state(&done)["status"], "Completed");
    assert!(state(&done)["last_error"].is_null());
    Ok(())
}

#[test]
fn batch_failure_and_late_delivery() -> Result<()> {
    let mut registry = EntityRegistry::default();
    register(&mut registry)?;
    let batch = dispatch(
        &registry,
        None,
        &[
            create(),
            (
                "commit_checkpoint",
                json!({"failed_delta":2,"failures":[failure("inst-a"),failure("inst-b")],"mark_failed_on_batch":true}),
            ),
        ],
    );
    let saved = state(&batch);
    assert_eq!(saved["status"], "Failed");
    assert_eq!(saved["failed_instances"], 2);
    assert_eq!(saved["failures"].as_array().unwrap().len(), 2);
    assert!(
        saved["last_error"]
            .as_str()
            .unwrap()
            .contains("inst-a: timeout")
    );
    let late = dispatch(
        &registry,
        batch.entity_state,
        &[
            ("delete", Value::Null),
            ("commit_checkpoint", json!({"scanned_delta":1})),
            ("mark_completed", Value::Null),
        ],
    );
    assert!(late.entity_state.is_none() && late.actions.is_empty());
    assert!(
        late.results
            .iter()
            .all(|r| matches!(r.result_type, Some(Outcome::Success(_))))
    );
    Ok(())
}

#[test]
fn stable_names_distinguish_identity_and_time() -> Result<()> {
    let at: ExportTime = "2026-06-04T17:09:09.420990Z".parse()?;
    let format = options(Kind::Json).format;
    let expected = ring::digest::digest(
        &ring::digest::SHA256,
        b"2026-06-04T17:09:09.4209900+00:00|inst-1",
    );
    use std::fmt::Write as _;
    let mut hex = String::new();
    for byte in expected.as_ref() {
        write!(hex, "{byte:02x}")?;
    }
    assert_eq!(
        blob_name("inst-1", at, None, &format),
        format!("{hex}.json")
    );
    assert_eq!(
        blob_name(
            "inst-1",
            at,
            Some("exports/run-1/"),
            &ExportFormat::default()
        ),
        format!("exports/run-1/{hex}.jsonl.gz")
    );
    assert_ne!(
        blob_name("v1/x", at, None, &format),
        blob_name("v1_x", at, None, &format)
    );
    assert_ne!(
        blob_name("inst-1", at, None, &format),
        blob_name("inst-1", "2026-06-04T18:00:00Z".parse()?, None, &format)
    );
    Ok(())
}

#[test]
fn invalid_format_and_ineligible_sources_do_not_publish() -> Result<()> {
    let hub = history();
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    for (id, reason) in [
        ("running", "no longer terminal"),
        ("purged", "no longer exists"),
    ] {
        let mut input = json!({"instance_id":id,"destination":{"container":"exports"},"format":{"kind":"Json"}});
        let request: ArchiveRequest = serde_json::from_value(input.clone())?;
        let result = archive.deliver(&hub, &request);
        assert!(!result.success);
        let message = result.error.unwrap();
        assert!(message.contains(reason));
        if id == "running" {
            assert!(message.contains("RUNNING"));
        }
        input["format"]["kind"] = "bogus".into();
        assert!(serde_json::from_value::<ArchiveRequest>(input).is_err());
    }
    assert!(archive.objects().is_empty());
    Ok(())
}

#[tokio::test]
async fn paged_gzip_delivery_and_client_lifecycle() -> Result<()> {
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    let source = history();
    assert!(archive.client().get_job("unknown").await?.is_none());
    let first = archive
        .client()
        .create_job(None, options(Kind::JsonlGzip))
        .await?
        .describe()
        .await?;
    assert_eq!(first.status, Status::Active);
    assert!(first.config.is_some());
    let id = first.job_id;
    assert_eq!(
        first.orchestrator_instance_id,
        Some(format!("export-job-{id}"))
    );
    archive.run_batch(&id, &source)?;
    let done = archive
        .client()
        .job(&id)?
        .wait(Duration::from_secs(1), Duration::from_millis(10))
        .await?;
    assert_eq!(done.status, Status::Completed);
    assert_eq!(
        (
            done.scanned_instances,
            done.exported_instances,
            done.failed_instances
        ),
        (3, 3, Some(0))
    );
    assert!(done.last_error.is_none() && done.failures.is_empty());
    assert_eq!(archive.objects().len(), 3);
    for (name, blob) in archive.objects() {
        assert!(name.starts_with("run-1/") && name.ends_with(".jsonl.gz"));
        assert_eq!(blob.content_type, "application/x-ndjson");
        assert_eq!(blob.content_encoding, Some("gzip"));
        // These small fixtures fit into a single final RFC 1951 stored block.
        let bytes = &blob.payload;
        assert_eq!(&bytes[..3], &[31, 139, 8]);
        assert_eq!(bytes[10], 1);
        let length = usize::from(u16::from_le_bytes([bytes[11], bytes[12]]));
        assert_eq!(length + 23, bytes.len());
        let rows = std::str::from_utf8(&bytes[15..15 + length])?
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["kind"], "metadata");
        assert_eq!(rows[0]["metadata"]["runtime_status"], "COMPLETED");
        let instance = rows[0]["instance_id"].as_str().unwrap();
        assert!(["v1/x", "v1_x", "third"].contains(&instance));
        assert_eq!(rows[0]["metadata"]["instance_id"], instance);
        assert_eq!(blob.metadata, json!({"instance_id":instance}));
    }
    archive.client().job(&id)?.delete().await?;
    assert!(archive.client().get_job(&id).await?.is_none());
    assert_eq!(archive.objects().len(), 3);
    Ok(())
}

#[tokio::test]
async fn json_handle_round_trip_and_filtered_pages() -> Result<()> {
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    let source = history();
    let mut ids = Vec::new();
    for _ in 0..3 {
        let id = archive
            .client()
            .create_job(None, options(Kind::Json))
            .await?
            .id()
            .to_owned();
        archive.run_batch(&id, &source)?;
        let mut client = archive.client();
        let mut handle = client.job(&id)?;
        assert_eq!(handle.id(), id);
        let done = handle
            .wait(Duration::from_secs(1), Duration::from_millis(10))
            .await?;
        assert_eq!(done.status, Status::Completed);
        assert_eq!(
            done.orchestrator_instance_id,
            Some(format!("export-job-{id}"))
        );
        assert_eq!(handle.describe().await?.status, Status::Completed);
        ids.push(id);
    }
    assert_eq!(archive.objects().len(), 3);
    for blob in archive.objects().values() {
        let body: Value = serde_json::from_slice(&blob.payload)?;
        assert_eq!(body["events"].as_array().unwrap().len(), 2);
        assert_eq!(body["instance_id"], blob.metadata["instance_id"]);
    }
    let mut query = ExportJobQuery {
        page_size: 1,
        ..Default::default()
    };
    for status in [vec![], vec![Status::Completed], vec![Status::Failed]] {
        query.status = status;
        let page = archive.client().list_all(&query).await?;
        assert!(page.unreadable.is_empty());
        if query.status == [Status::Failed] {
            assert!(page.jobs.is_empty());
        } else {
            assert_eq!(page.jobs.len(), 3);
            for job in page.jobs {
                assert!(ids.contains(&job.job_id));
                assert_eq!(job.status, Status::Completed);
            }
        }
    }
    for id in ids {
        archive.client().job(&id)?.delete().await?;
        assert!(archive.client().get_job(&id).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn exhausted_storage_preserves_checkpoint_and_failure() -> Result<()> {
    let source = history();
    let mut archive = LocalArchive::new("exports", 0)?;
    let request: ArchiveRequest = serde_json::from_value(
        json!({"instance_id":"third","destination":{"container":"exports"},"format":{"kind":"Json"}}),
    )?;
    let rejected = archive.deliver(&source, &request);
    assert!(!rejected.success && rejected.error.unwrap().contains("disk full"));
    archive
        .client()
        .create_job(Some("full"), options(Kind::Json))
        .await?;
    archive.run_batch("full", &source)?;
    let job = archive.client().job("full")?.describe().await?;
    assert_eq!(job.status, Status::Failed);
    assert!(job.last_error.unwrap().contains("disk full"));
    assert_eq!(job.scanned_instances, 0);
    assert_eq!(job.failed_instances, Some(2));
    assert_eq!(job.failures.len(), 2);
    assert!(
        job.failures
            .iter()
            .all(|f| f.attempt_count == 3 && f.reason.contains("disk full"))
    );
    assert!(archive.objects().is_empty());
    Ok(())
}

#[test]
fn single_container_policy_requires_explicit_authentication() -> Result<()> {
    use durabletask::{archive_delivery::writer_policy, export_delivery::ArchiveOptions};
    let settings = |container, account_url, token_credential| ArchiveOptions {
        container,
        connection_string: "",
        account_url,
        token_credential,
        allowed_containers: &[],
        allow_any_container: false,
        allow_insecure_http: false,
    };
    let account = "https://example.blob.core.windows.net";
    assert!(writer_policy(settings("", account, true)).is_err());
    assert!(writer_policy(settings("c", "", false)).is_err());
    assert!(writer_policy(settings("exports", "", false)).is_err());
    assert!(writer_policy(settings("exports", account, false)).is_err());
    let policy = writer_policy(settings("exports", account, true))?;
    assert_eq!(
        policy
            .authorize("blob:v1:exports:run/archive.json")?
            .container(),
        "exports"
    );
    assert!(policy.authorize("blob:v1:other:run/archive.json").is_err());
    Ok(())
}

#[test]
fn isolated_sample_scenarios() -> Result<()> {
    use durabletask::{archive_delivery::sample_plan, connection_options::ConnectionOptions};
    let options = ConnectionOptions::<()>::new("https://example.invalid", "sample-shared", None);
    for acknowledgement in [None, Some(""), Some("true")] {
        assert!(sample_plan(&options, acknowledgement, "all").is_err());
    }
    let all = sample_plan(&options, Some("1"), "all")?;
    assert_eq!(all.len(), 4);
    assert!(all[0].recreate);
    assert_eq!(all[0].kind, Kind::JsonlGzip);
    let only = sample_plan(&options, Some("1"), "continuous-json")?;
    assert_eq!(only.len(), 1);
    assert_eq!(only[0].name, "continuous-json");
    assert_eq!(only[0].mode, ExportMode::Continuous);
    assert_eq!(only[0].kind, Kind::Json);
    assert!(sample_plan(&options, Some("1"), "missing").is_err());
    Ok(())
}

#[path = "archive_delivery/blocks.rs"]
mod blocks;

#[tokio::test(start_paused = true)]
async fn missing_and_active_jobs_have_distinct_deadline_errors() -> Result<()> {
    use durabletask::{
        export_client::ExportError,
        export_encoding::{EXPORT_EXCEPTION_BASES, python_failure},
    };
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    let mut client = archive.client();
    client
        .create_job(Some("active"), options(Kind::Json))
        .await?;
    for id in ["never-created", "active"] {
        let err = client
            .job(id)?
            .wait(Duration::from_millis(500), Duration::from_millis(100))
            .await
            .unwrap_err();
        let cause = err.downcast_ref::<ExportError>().unwrap();
        if id == "never-created" {
            assert!(matches!(cause,ExportError::NotFound(key) if key==id));
            let failure = python_failure(cause);
            assert!(failure.error_type.ends_with(".ExportJobNotFoundError"));
            assert!(failure.is_python_exception("builtins.LookupError", EXPORT_EXCEPTION_BASES));
        } else {
            assert!(matches!(cause,ExportError::TimedOut(key) if key==id));
            assert_eq!(client.job(id)?.describe().await?.status, Status::Active);
        }
    }
    Ok(())
}

#[tokio::test]
async fn failed_context_resolution_reaches_driver_and_job() -> Result<()> {
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    archive
        .client()
        .create_job(Some("missing"), options(Kind::Json))
        .await?;
    let stores = std::collections::BTreeMap::<String, RewindStore>::new();
    archive
        .run_batch_with("missing", || {
            stores
                .get("exports")
                .ok_or_else(|| anyhow::anyhow!("test context not set"))
        })
        .unwrap_err();
    let driver = archive.driver("export-job-missing").unwrap();
    assert_eq!(driver.orchestration_status(), S::Failed);
    assert!(
        driver
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("test context not set")
    );
    let job = archive
        .client()
        .job("missing")?
        .wait(Duration::from_secs(1), Duration::from_millis(100))
        .await?;
    assert_eq!(job.status, Status::Failed);
    assert!(job.last_error.unwrap().contains("test context not set"));
    assert!(archive.objects().is_empty());
    Ok(())
}

#[tokio::test]
async fn continuous_pages_stop_on_external_delete() -> Result<()> {
    let mut archive = LocalArchive::new("exports", 1 << 20)?;
    let mut config = options(Kind::Json);
    config.mode = ExportMode::Continuous;
    config.filter.completed_time_to = None;
    archive.client().create_job(Some("live"), config).await?;
    let mut hub = history();
    for count in [2, 4, 4, 5] {
        if count == 5 {
            hub.finish(
                "running",
                ExecutionCompletedEvent {
                    orchestration_status: S::Completed.into(),
                    ..Default::default()
                },
                Timestamp {
                    seconds: 1735776001,
                    nanos: 0,
                },
            );
        }
        archive.run_continuous_page("live", &hub)?;
        let job = archive.client().job("live")?.describe().await?;
        assert_eq!(job.status, Status::Active);
        assert_eq!(job.exported_instances, count);
        assert_eq!(archive.objects().len() as i64, count);
        assert_eq!(
            archive
                .driver("export-job-live")
                .unwrap()
                .orchestration_status(),
            S::Running
        );
    }
    archive.client().job("live")?.delete().await?;
    assert!(archive.client().get_job("live").await?.is_none());
    assert!(archive.driver("export-job-live").is_none());
    assert!(archive.run_continuous_page("live", &hub).is_err());
    assert_eq!(archive.objects().len(), 5);
    Ok(())
}

#[path = "archive_delivery/local_go.rs"]
mod local_go;
