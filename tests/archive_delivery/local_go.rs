// Adapted from durabletask-go/exporthistory and samples/exporthistory.
use super::{history, options};
use anyhow::Result;
use durabletask::{
    HistoryQuery, VersionMatch,
    archive_delivery::{
        LocalArchive, decode_history_object,
        local_go::{LocalExports, schedule_sources},
    },
    converter_types::Converter,
    entity_dispatch::EntityRegistry,
    export_client::{
        ExportBackend, ExportError, ExportJobQuery,
        storage::EXPORT_INSTANCE_HISTORY_ACTIVITY as WRITE,
        worker::{
            EXPORT_JOB_ORCHESTRATOR as DRIVER, EXPORT_OPERATION_ORCHESTRATOR as OP,
            LIST_TERMINAL_INSTANCES_ACTIVITY as LIST,
        },
    },
    export_delivery::StatusCode,
    export_models::{ExportFormatKind as Kind, ExportJobStatus},
    local_host::LocalHost,
    start_request,
    wire::{OrchestrationStatus as Status, history_event::EventType as Event},
    worker_options::{Selection, VersionPolicy, WorkerOptions},
};
use serde_json::{Value, json};
use std::{any::TypeId, time::Duration};

fn host() -> LocalHost {
    LocalHost::from_store(
        history(),
        prost_types::Timestamp {
            seconds: 1735862400,
            nanos: 0,
        },
    )
}
fn store() -> LocalArchive {
    LocalArchive::new("exports", 1 << 20).unwrap()
}
fn configured() -> LocalExports {
    LocalExports::new(Some(host()), Some(store()), Some(EntityRegistry::default()))
}
fn validation(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref::<ExportError>(),
        Some(ExportError::Validation { .. })
    )
}

#[tokio::test]
async fn incomplete_services_reject_registration_and_activity_delivery() -> Result<()> {
    let input = json!({"InstanceId":"third","Destination":{"Container":"exports"},"Format":{"Kind":"Json","SchemaVersion":"1.0"}});
    let mut missing = LocalExports::new(None, Some(store()), Some(EntityRegistry::default()));
    assert!(validation(&missing.register(0, 0).unwrap_err()));
    for (name, data) in [(LIST, json!({})), (WRITE, input.clone())] {
        let error = missing.activity(name, data).await.unwrap_err();
        assert!(error.to_string().contains("no configured history source"));
    }
    let mut read_only = LocalExports::new(Some(host()), None, Some(EntityRegistry::default()));
    assert!(validation(&read_only.register(0, 0).unwrap_err()));
    assert!(
        read_only
            .activity(WRITE, input)
            .await
            .unwrap_err()
            .to_string()
            .contains("no configured store")
    );
    let page = read_only
        .activity(LIST, json!({"MaxInstancesPerBatch":2}))
        .await?;
    assert_eq!(page["InstanceIds"].as_array().unwrap().len(), 2);
    assert!(page["NextCheckpoint"]["LastInstanceKey"].is_string());
    let mut standalone = LocalExports::new(Some(host()), Some(store()), None);
    assert!(validation(&standalone.register(0, 0).unwrap_err()));
    let mut worker = configured();
    let error = worker.register(-1, 0).unwrap_err();
    assert!(error.to_string().contains("invalid export history query"));
    worker.register(0, 0)?;
    Ok(())
}

#[tokio::test]
async fn registered_worker_runs_paged_job_after_duplicate_rejection() -> Result<()> {
    let mut worker = configured();
    worker.register(50, 1 << 20)?;
    assert!(worker.register(1, 1).is_err());
    let job = worker
        .client()?
        .create_job(Some("pages"), options(Kind::Json))
        .await?
        .describe()
        .await?;
    let driver = job.orchestrator_instance_id.unwrap();
    worker.drive(&driver, 100).await?;
    let done = worker.client()?.job("pages")?.describe().await?;
    assert_eq!(done.status, ExportJobStatus::Completed);
    // Go includes completions exactly at the upper time bound.
    assert_eq!((done.scanned_instances, done.exported_instances), (4, 4));
    let objects = worker.store().unwrap().objects();
    assert_eq!(objects.len(), 4);
    let mut archived = Vec::new();
    for blob in objects.values() {
        let events = decode_history_object(&blob.payload, Kind::Json, 1 << 20)?;
        assert_eq!(events.last().unwrap()["type"], "ExecutionCompleted");
        archived.push(
            events[0]["executionStarted"]["instanceId"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    archived.sort();
    assert_eq!(archived, ["outside", "third", "v1/x", "v1_x"]);
    Ok(())
}

#[test]
fn automatic_strict_routing_requires_system_opt_in() -> Result<()> {
    let mut worker = configured();
    worker.register(0, 0)?;
    let mut policy = VersionPolicy::new(VersionMatch::Strict, "2.0", "");
    for allow in [false, true] {
        if allow {
            LocalExports::allow_unversioned(&mut policy)?;
        }
        let subscription = WorkerOptions {
            selection: Selection::Automatic,
            policy: policy.clone(),
            ..Default::default()
        }
        .prepare(worker.tasks()?)?;
        let filters = subscription.request().work_item_filters.unwrap();
        let expected = if allow { "" } else { "2.0" };
        for name in [DRIVER, OP] {
            assert_eq!(
                filters
                    .orchestrations
                    .iter()
                    .find(|v| v.name == name)
                    .unwrap()
                    .versions,
                [expected]
            );
            assert_eq!(subscription.routing.orchestration(name, ""), allow);
        }
        for name in [LIST, WRITE] {
            assert_eq!(
                filters
                    .activities
                    .iter()
                    .find(|v| v.name == name)
                    .unwrap()
                    .versions,
                [expected]
            );
            assert_eq!(subscription.routing.activity(name, ""), allow);
        }
        assert!(subscription.routing.entity("exportjob"));
    }
    Ok(())
}

#[tokio::test]
async fn list_rejects_unknown_wire_status_before_cursor_lookup() -> Result<()> {
    let mut worker = configured();
    worker.register(0, 0)?;
    let mut client = worker.client()?;
    client.create_job(Some("live"), options(Kind::Json)).await?;
    let query = ExportJobQuery::default();
    let err = client
        .list_go_jobs(&query, Some(StatusCode(99)), Some("invalid-cursor!"))
        .await
        .unwrap_err();
    assert!(validation(&err) && err.to_string().contains("invalid export job status"));
    assert_eq!(
        client
            .list_go_jobs(&query, Some(StatusCode(1)), None)
            .await?
            .jobs[0]
            .job_id,
        "live"
    );
    assert!(
        client
            .list_go_jobs(&query, Some(StatusCode(3)), None)
            .await?
            .jobs
            .is_empty()
    );
    Ok(())
}

fn typed(raw: &str) -> Result<String> {
    let strings = |ty: TypeId| Some(ty == TypeId::of::<String>());
    let codec = Converter::default().with_policy(&strings);
    assert!(codec.deserialize::<Value>(Some(raw))?.typed().is_err());
    codec.deserialize::<String>(Some(raw))?.typed()
}

#[tokio::test]
async fn replay_forwards_typed_delete_in_both_casings() -> Result<()> {
    for operation in ["Delete", "dElEtE"] {
        let mut worker = configured();
        worker.register(0, 0)?;
        let driver = worker
            .client()?
            .create_job(Some("job-1"), options(Kind::Json))
            .await?
            .describe()
            .await?
            .orchestrator_instance_id
            .unwrap();
        for (id, want) in [("first", driver.as_str()), ("again", "")] {
            let req = start_request(
                id,
                OP,
                Some(""),
                Some(json!({"EntityId":"@exportjob@job-1","OperationName":operation})),
            )?;
            let accepted = worker.start_export(req).await?;
            let result = worker
                .wait_export(&accepted, Duration::from_secs(1))
                .await?;
            assert_eq!(result.orchestration_status(), Status::Completed);
            assert_eq!(typed(result.output.as_deref().unwrap())?, want);
            let history = worker
                .host()
                .unwrap()
                .history(id, &HistoryQuery::new("", 0, 0)?)?;
            assert!(history.events.iter().any(|e| matches!(&e.event_type,Some(Event::EntityOperationCalled(c)) if c.operation==operation)));
        }
    }
    Ok(())
}

#[tokio::test]
async fn typed_delete_purges_only_the_returned_generation() -> Result<()> {
    let mut worker = configured();
    worker.register(0, 0)?;
    let job = worker
        .client()?
        .create_job(Some("job-1"), options(Kind::Json))
        .await?
        .describe()
        .await?;
    let driver = job.orchestrator_instance_id.unwrap();
    assert!(worker.host().unwrap().instance(&driver).is_some());
    let mut decoded = Vec::new();
    for _ in 0..2 {
        worker
            .client()?
            .job("job-1")?
            .delete_with_decoder(|raw| {
                let target = typed(raw)?;
                decoded.push(target.clone());
                Ok(target)
            })
            .await?;
        assert!(worker.host().unwrap().instance(&driver).is_none());
        assert!(worker.client()?.get_job("job-1").await?.is_none());
    }
    assert_eq!(decoded, [driver, String::new()]);
    Ok(())
}

#[tokio::test]
async fn lost_schedule_ack_preserves_cleanup_id() -> Result<()> {
    let mut hub = LocalHost::default();
    let mut attempts = Vec::new();
    let error = schedule_sources("cleanup", 3, &mut attempts, async |request| {
        let (receipt, wait) = tokio::sync::oneshot::channel::<String>();
        hub.start(request).unwrap();
        drop(receipt);
        Ok(wait
            .await
            .map_err(|_| tonic::Status::cancelled("schedule acknowledgement lost"))?)
    })
    .await
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Cancelled
    );
    assert_eq!(attempts.len(), 1);
    let id = &attempts[0];
    assert!(id.starts_with("sample-exporthistory-cleanup-"));
    assert_eq!(hub.metadata(id).unwrap().name, "ExportHistoryKnownSource");
    hub.terminate(id, None, true).unwrap();
    hub.purge(id).unwrap();
    assert!(hub.instance(id).is_none());
    Ok(())
}

#[test]
fn independent_local_histories_keep_their_event_counts() -> Result<()> {
    use durabletask::{
        memory_rewind::RewindStore,
        wire::{ExecutionStartedEvent, GenericEvent, HistoryEvent, OrchestrationInstance},
    };
    let mut source = RewindStore::default();
    for n in 0..3 {
        let id = format!("instance-{n}");
        source
            .insert(ExecutionStartedEvent {
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: id.clone(),
                    execution_id: Some(format!("execution-{n}")),
                }),
                ..Default::default()
            })
            .unwrap();
        for index in 0..n {
            source.deliver(
                &id,
                HistoryEvent {
                    event_id: index,
                    event_type: Some(Event::GenericEvent(GenericEvent {
                        data: Some(format!("{id}-{index}")),
                    })),
                    ..Default::default()
                },
            );
        }
        source.commit_pending(&id);
    }
    let local = LocalHost::from_store(source, Default::default());
    for n in 0..3 {
        let snapshot = local.history(&format!("instance-{n}"), &HistoryQuery::new("", 0, 0)?)?;
        assert_eq!(snapshot.events.len(), n + 1);
        assert_eq!(snapshot.execution_id, Some(format!("execution-{n}")));
    }
    Ok(())
}
