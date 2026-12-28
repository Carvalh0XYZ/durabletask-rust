//! Export client scenarios using scripted scheduler responses and the public wire contract.
use anyhow::{Result, bail};
use durabletask::{
    EntityId,
    export_client::{
        ExportBackend, ExportError, ExportHistoryClient, ExportJobQuery, ExportWorker,
        snapshot::ExportConfigSnapshot,
    },
    export_models::{
        ExportDestination, ExportFilter, ExportJobCreationOptions, ExportJobStatus, ExportMode,
        ExportTime,
    },
    wire::{
        CreateInstanceRequest, EntityMetadata, OrchestrationState, OrchestrationStatus as Status,
        QueryEntitiesRequest, QueryEntitiesResponse, TaskFailureDetails,
    },
};
use prost_types::{Value as Property, value::Kind};
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};

const RUN: &str = "ExportJob-trial-0123456789abcdef0123456789abcdef";
const DAY: &str = "2020-01-01T00:00:00Z";
const NEXT: &str = "2020-01-02T00:00:00Z";

#[derive(Default)]
struct Hub {
    starts: Vec<CreateInstanceRequest>,
    signals: Vec<(String, String, Option<Value>)>,
    calls: Vec<String>,
    queries: Vec<QueryEntitiesRequest>,
    pages: VecDeque<QueryEntitiesResponse>,
    reads: VecDeque<Option<EntityMetadata>>,
    completions: VecDeque<OrchestrationState>,
    fail: Option<(&'static str, tonic::Code)>,
    stall: bool,
}

impl Hub {
    fn step(&mut self, step: &str, id: &str) -> Result<()> {
        self.calls.push(format!("{step} {id}"));
        if let Some((name, code)) = self.fail
            && (name == step || name == "cleanup" && step != "signal")
        {
            return Err(tonic::Status::new(code, "scheduler error").into());
        }
        Ok(())
    }
}

impl ExportBackend for Hub {
    async fn start_export(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.step("start", &request.name)?;
        self.starts.push(request);
        Ok("operation".into())
    }
    async fn wait_export(&mut self, id: &str, timeout: Duration) -> Result<OrchestrationState> {
        assert!(!timeout.is_zero());
        self.step(
            if id == "operation" {
                "operation"
            } else {
                "settle"
            },
            id,
        )?;
        Ok(self
            .completions
            .pop_front()
            .unwrap_or_else(|| completed(None)))
    }
    async fn read_export(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.step("read", &id.to_string())?;
        if self.stall {
            return std::future::pending().await;
        }
        Ok(self.reads.pop_front().unwrap_or(None))
    }
    async fn query_exports(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        self.step("query", "page")?;
        self.queries.push(request);
        let Some(page) = self.pages.pop_front() else {
            bail!("unexpected extra page")
        };
        Ok(page)
    }
    async fn signal_export(
        &mut self,
        id: &EntityId,
        operation: &str,
        input: Option<Value>,
    ) -> Result<()> {
        self.step("signal", &id.to_string())?;
        self.signals.push((id.to_string(), operation.into(), input));
        Ok(())
    }
    async fn terminate_export(&mut self, id: &str, output: Option<Value>) -> Result<()> {
        if id.starts_with("ExportJob-") {
            assert_eq!(output, Some(json!("Export job deleted")));
        } else {
            assert_eq!(output, None);
        }
        self.step("terminate", id)
    }
    async fn purge_export(&mut self, id: &str) -> Result<()> {
        self.step("purge", id)
    }
}

fn completed(output: Option<&str>) -> OrchestrationState {
    OrchestrationState {
        orchestration_status: Status::Completed.into(),
        output: output.map(str::to_owned),
        ..Default::default()
    }
}

fn batch() -> ExportJobCreationOptions {
    ExportJobCreationOptions::new(
        ExportMode::Batch,
        ExportFilter::new(DAY.parse().unwrap(), Some(NEXT.parse().unwrap())),
        ExportDestination::new("archives", None).unwrap(),
    )
}
fn row(id: &str, body: Value) -> EntityMetadata {
    EntityMetadata {
        instance_id: id.into(),
        serialized_state: Some(body.to_string()),
        ..Default::default()
    }
}
fn python(status: &str) -> EntityMetadata {
    row(
        "@exportjobentity@trial",
        json!({
            "schema_version":"1.0","status":status,"created_at":DAY,"last_modified_at":NEXT,
            "orchestrator_instance_id":"export-job-trial","exported_instances":4,
            "config":{"mode":"Batch","filter":{"completed_time_from":DAY,"completed_time_to":NEXT},
            "destination":{"container":"archives","prefix":"reports/"}}
        }),
    )
}
fn go(id: &str, status: i32, time: &str) -> EntityMetadata {
    row(
        &format!("@exportjob@{id}"),
        json!({
            "Status":status,"CreatedAt":time,"LastModifiedAt":NEXT,"ScannedInstances":3,
            "ExportedInstances":2,"Checkpoint":{"LastInstanceKey":"last"},"OrchestratorInstanceId":RUN,
            "Config":{"Mode":1,"Destination":{"Container":"archives"},"Format":{"Kind":"Jsonl","SchemaVersion":"1.0"},
            "Filter":{"CompletedTimeFrom":DAY,"CompletedTimeTo":NEXT,"RuntimeStatus":[1,3]},
            "MaxInstancesPerBatch":100,"MaxParallelExports":32}
        }),
    )
}
fn send<T: Send>(value: T) -> T {
    value
}
fn body(request: &CreateInstanceRequest) -> Value {
    serde_json::from_str(request.input.as_deref().unwrap()).unwrap()
}

#[tokio::test]
async fn go_create_waits_for_the_accepted_operation_and_preserves_the_destination() -> Result<()> {
    let mut hub = Hub::default();
    let mut options = batch();
    options.destination = ExportDestination::new("other", Some("reports/".into()))?;
    let mut client = ExportHistoryClient::new(&mut hub);
    let job = send(client.create_job(None, options)).await?;
    let id = job.id().to_owned();
    assert_eq!(id.len(), 32);
    assert_eq!(
        hub.calls,
        [
            "start ExecuteExportJobOperationOrchestrator",
            "operation operation"
        ]
    );
    let req = &hub.starts[0];
    assert_eq!(req.version.as_deref(), Some(""));
    let message = body(req);
    assert_eq!(message["OperationName"], "Create");
    assert_eq!(message["EntityId"], format!("@exportjob@{id}"));
    let input = &message["Input"];
    assert_eq!(input["JobId"], id);
    assert_eq!(
        input["Destination"],
        json!({"Container":"other","Prefix":"reports/"})
    );
    assert_eq!(
        input["Format"],
        json!({"Kind":"Jsonl","SchemaVersion":"1.0"})
    );
    assert_eq!(input["Mode"], 1);
    assert_eq!(input["RuntimeStatus"], json!([1, 3, 5]));
    assert!(hub.signals.is_empty());
    Ok(())
}

#[tokio::test]
async fn go_prefix_depends_on_job_and_mode_and_never_requires_a_lookup() -> Result<()> {
    let mut hub = Hub {
        fail: Some(("read", tonic::Code::Unavailable)),
        ..Default::default()
    };
    let mut client = ExportHistoryClient::new(&mut hub);
    client.job("trial")?.create(batch()).await?;
    let mut tail = batch();
    tail.mode = ExportMode::Continuous;
    tail.filter.completed_time_to = None;
    client.job("trial")?.create(tail).await?;
    assert_eq!(hub.calls.len(), 4);
    let fixed = body(&hub.starts[0]);
    assert_eq!(
        fixed["Input"]["Destination"],
        json!({"Container":"archives","Prefix":"batch-trial/"})
    );
    let ongoing = body(&hub.starts[1]);
    assert_eq!(
        ongoing["Input"]["Destination"]["Prefix"],
        "continuous-trial/"
    );
    assert_eq!(ongoing["Input"]["CompletedTimeTo"], Value::Null);
    assert_eq!(ongoing["Input"]["Mode"], 2);
    Ok(())
}

#[tokio::test]
async fn bad_ids_windows_paths_and_unsupported_parallelism_never_dispatch() -> Result<()> {
    let mut hub = Hub::default();
    let mut client = ExportHistoryClient::new(&mut hub);
    for id in ["", " ", "a@b", "x\n"] {
        assert!(client.job(id).is_err());
    }
    let mut invalid = batch();
    invalid.filter.completed_time_to = None;
    let mut path = batch();
    path.destination = ExportDestination::new("archives", Some("../other".into()))?;
    let mut container = batch();
    container.destination = ExportDestination::new("Bad--name", None)?;
    let mut parallel = batch();
    parallel.max_parallel_exports = 9;
    for options in [invalid, path, container, parallel] {
        let error = client.job("trial")?.create(options).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<ExportError>(),
            Some(ExportError::Validation { .. })
        ));
    }
    assert!(client.with_worker(ExportWorker::Python).job("").is_err());
    assert!(hub.calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn start_and_wait_failures_retain_the_transport_cause_without_resubmission() -> Result<()> {
    for step in ["start", "operation"] {
        let mut hub = Hub {
            fail: Some((step, tonic::Code::Unavailable)),
            ..Default::default()
        };
        let error = ExportHistoryClient::new(&mut hub)
            .job("trial")?
            .create(batch())
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<tonic::Status>().unwrap().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            hub.calls.iter().filter(|s| s.starts_with("start ")).count(),
            1
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn python_signal_then_wait_crosses_absence_and_active_before_terminal_failure() -> Result<()>
{
    let mut hub = Hub::default();
    hub.reads
        .extend([None, Some(python("Active")), Some(python("Failed"))]);
    let mut client = ExportHistoryClient::new(&mut hub).with_worker(ExportWorker::Python);
    let mut options = batch();
    options.max_parallel_exports = 7;
    let mut job = client.create_job(Some("trial"), options).await?;
    let report = job
        .wait(Duration::from_secs(4), Duration::from_secs(1))
        .await?;
    assert_eq!(report.status, ExportJobStatus::Failed);
    assert_eq!(report.exported_instances, 4);
    assert_eq!(
        report.orchestrator_instance_id.as_deref(),
        Some("export-job-trial")
    );
    assert!(hub.starts.is_empty());
    let (target, op, input) = &hub.signals[0];
    assert_eq!(target, "@exportjobentity@trial");
    assert_eq!(op, "create");
    let payload = input.as_ref().unwrap();
    assert_eq!(payload["config"]["max_parallel_exports"], 7);
    assert_eq!(
        payload["config"]["destination"],
        json!({"container":"archives","prefix":null})
    );
    assert_eq!(payload["config"]["format"]["kind"], "JsonlGzip");
    assert!(
        payload["created_at"]
            .as_str()
            .unwrap()
            .parse::<ExportTime>()
            .is_ok()
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn wait_distinguishes_missing_active_and_stalled_reads() -> Result<()> {
    for scenario in ["absent", "active", "stalled"] {
        let mut hub = Hub {
            stall: scenario == "stalled",
            ..Default::default()
        };
        if scenario == "active" {
            hub.reads.extend([
                Some(python("Active")),
                Some(python("Active")),
                Some(python("Active")),
                Some(python("Active")),
            ]);
        }
        let error = ExportHistoryClient::new(&mut hub)
            .with_worker(ExportWorker::Python)
            .job("trial")?
            .wait(Duration::from_secs(3), Duration::from_secs(1))
            .await
            .unwrap_err();
        match error.downcast_ref::<ExportError>().unwrap() {
            ExportError::NotFound(id) => {
                assert_eq!(scenario, "absent");
                assert_eq!(id, "trial");
            }
            ExportError::TimedOut(_) => assert_ne!(scenario, "absent"),
            other => panic!("unexpected wait result {other}"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn describe_keeps_handle_identity_and_distinguishes_absent_corrupt_and_transport_errors()
-> Result<()> {
    let mut hub = Hub::default();
    let mut invalid = go("trial", 1, DAY);
    invalid.serialized_state = Some("not json".into());
    hub.reads.extend([
        Some(go("TRIAL", 1, DAY)),
        None,
        Some(EntityMetadata::default()),
        Some(invalid),
    ]);
    {
        let mut client = ExportHistoryClient::new(&mut hub);
        let mut job = client.job("trial")?;
        let state = job.describe().await?;
        assert_eq!(state.job_id, "trial");
        assert_eq!(state.status, ExportJobStatus::Active);
        assert_eq!(state.config.unwrap().mode(), Some(ExportMode::Batch));
        assert_eq!((state.scanned_instances, state.exported_instances), (3, 2));
        assert_eq!(
            state.checkpoint.unwrap().last_instance_key.as_deref(),
            Some("last")
        );
        for _ in 0..2 {
            let err = job.describe().await.unwrap_err();
            assert!(
                matches!(err.downcast_ref::<ExportError>(),Some(ExportError::NotFound(id)) if id=="trial")
            );
        }
        assert!(
            job.describe()
                .await
                .unwrap_err()
                .downcast_ref::<serde_json::Error>()
                .is_some()
        );
    }
    assert!(hub.calls.iter().all(|v| v == "read @exportjob@trial"));
    hub.fail = Some(("read", tonic::Code::Unavailable));
    let err = ExportHistoryClient::new(&mut hub)
        .get_job("trial")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    Ok(())
}

#[tokio::test]
async fn python_lookup_handles_empty_deleted_and_unknown_states() -> Result<()> {
    let mut hub = Hub::default();
    hub.reads.extend([
        Some(row("@exportjobentity@trial", json!({}))),
        Some(row("@exportjobentity@trial", Value::Null)),
        None,
    ]);
    let mut client = ExportHistoryClient::new(&mut hub).with_worker(ExportWorker::Python);
    for _ in 0..3 {
        assert!(client.get_job("trial").await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn filtered_pages_preserve_tokens_and_isolate_corrupt_or_foreign_rows() -> Result<()> {
    let mut hub = Hub::default();
    let mut bad = go("bad", 1, DAY);
    bad.serialized_state = Some("invalid".into());
    let rows = vec![
        go("older", 1, DAY),
        go("newer", 3, NEXT),
        bad,
        python("Active"),
        EntityMetadata::default(),
    ];
    for _ in 0..3 {
        hub.pages.push_back(QueryEntitiesResponse {
            entities: rows.clone(),
            continuation_token: Some("next".into()),
        });
    }
    let mut client = ExportHistoryClient::new(&mut hub);
    let mut query = ExportJobQuery::default();
    let page = client.list_jobs(&query, None).await?;
    assert_eq!(
        page.jobs
            .iter()
            .map(|j| j.job_id.as_str())
            .collect::<Vec<_>>(),
        ["older", "newer"]
    );
    assert_eq!(page.unreadable.len(), 1);
    assert_eq!(page.unreadable[0].job_id, "bad");
    assert!(
        page.unreadable[0]
            .error
            .downcast_ref::<serde_json::Error>()
            .is_some()
    );
    assert_eq!(page.continuation_token.as_deref(), Some("next"));
    query.status = vec![ExportJobStatus::Active];
    let active = client.list_jobs(&query, None).await?;
    assert_eq!(active.jobs.len(), 1);
    assert_eq!(active.jobs[0].job_id, "older");
    query.status.clear();
    query.created_from = Some(DAY.parse()?);
    let newer = client.list_jobs(&query, None).await?;
    assert_eq!(newer.jobs.len(), 1);
    assert_eq!(newer.jobs[0].job_id, "newer");
    let wire = hub.queries[0].query.as_ref().unwrap();
    assert_eq!(wire.instance_id_starts_with.as_deref(), Some("@exportjob@"));
    assert_eq!(wire.page_size, Some(100));
    assert!(wire.include_state);
    Ok(())
}

#[tokio::test]
async fn pagination_follows_empty_pages_and_rejects_cursor_cycles() -> Result<()> {
    let mut hub = Hub::default();
    let page = |token: &str, entities| QueryEntitiesResponse {
        continuation_token: Some(token.into()),
        entities,
    };
    hub.pages.extend([
        page(" opaque ", vec![]),
        page("0", vec![python("Completed")]),
        page("a", vec![]),
        page("b", vec![]),
        page("a", vec![]),
    ]);
    let query = ExportJobQuery {
        last_modified_from: Some(DAY.parse()?),
        ..Default::default()
    };
    let mut client = ExportHistoryClient::new(&mut hub).with_worker(ExportWorker::Python);
    let all = send(client.list_all(&query)).await?;
    assert_eq!(all.jobs.len(), 1);
    assert_eq!(all.jobs[0].job_id, "trial");
    assert!(client.list_all(&query).await.is_err());
    assert_eq!(hub.queries.len(), 5);
    let wire = hub.queries[1].query.as_ref().unwrap();
    assert_eq!(
        wire.instance_id_starts_with.as_deref(),
        Some("@exportjobentity@")
    );
    assert_eq!(wire.continuation_token.as_deref(), Some(" opaque "));
    assert_eq!(wire.last_modified_from.unwrap().seconds, 1_577_836_800);
    Ok(())
}

#[tokio::test]
async fn query_validation_and_service_failures_are_distinct() -> Result<()> {
    let mut hub = Hub::default();
    hub.pages.push_back(QueryEntitiesResponse::default());
    let mut client = ExportHistoryClient::new(&mut hub);
    for (page_size, prefix) in [(-1, ""), (1001, ""), (25, "bad@prefix")] {
        let query = ExportJobQuery {
            page_size,
            job_id_prefix: prefix.into(),
            ..Default::default()
        };
        let err = client.list_jobs(&query, None).await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<ExportError>(),
            Some(ExportError::Validation { .. })
        ));
    }
    let query = ExportJobQuery {
        page_size: 25,
        job_id_prefix: "nightly-".into(),
        ..Default::default()
    };
    client.list_jobs(&query, Some("token")).await?;
    assert_eq!(hub.queries.len(), 1);
    let wire = hub.queries[0].query.as_ref().unwrap();
    assert_eq!(
        wire.instance_id_starts_with.as_deref(),
        Some("@exportjob@nightly-")
    );
    assert_eq!(wire.page_size, Some(25));
    assert_eq!(wire.continuation_token.as_deref(), Some("token"));
    hub.fail = Some(("query", tonic::Code::PermissionDenied));
    let err = ExportHistoryClient::new(&mut hub)
        .list_jobs(&query, None)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::PermissionDenied
    );
    Ok(())
}

fn failed(kind: &str, props: &[(&str, Kind)]) -> OrchestrationState {
    let frame = TaskFailureDetails {
        error_type: format!("Example.{kind}"),
        error_message: "fallback".into(),
        properties: props
            .iter()
            .map(|(k, v)| {
                (
                    k.to_string(),
                    Property {
                        kind: Some(v.clone()),
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    OrchestrationState {
        orchestration_status: Status::Failed.into(),
        failure_details: Some(TaskFailureDetails {
            error_type: "Wrapper".into(),
            error_message: "boom".into(),
            inner_failure: Some(Box::new(frame)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn go_worker_failures_retain_typed_properties_and_unknown_causes() -> Result<()> {
    let mut hub = Hub::default();
    let mut generic = failed("Unknown", &[]);
    generic.orchestration_status = Status::Terminated.into();
    hub.completions.extend([
        failed(
            "ExportJobInvalidTransitionException",
            &[
                ("from", Kind::NumberValue(1.0)),
                ("to", Kind::NumberValue(1.0)),
                ("operation", Kind::StringValue("Create".into())),
            ],
        ),
        failed(
            "ExportJobClientValidationException",
            &[("message", Kind::StringValue("explicit".into()))],
        ),
        failed("ExportJobClientValidationException", &[]),
        failed("ExportJobNotFoundException", &[]),
        generic,
    ]);
    let mut client = ExportHistoryClient::new(&mut hub);
    let mut job = client.job("trial")?;
    let err = job.create(batch()).await.unwrap_err();
    assert!(matches!(err.downcast_ref::<ExportError>(),
        Some(ExportError::InvalidTransition {
            job_id, operation,
            from: Some(ExportJobStatus::Active),
            to: Some(ExportJobStatus::Active),
        }) if job_id == "trial" && operation == "Create"
    ));
    for expected in ["explicit", "fallback"] {
        let err = job.create(batch()).await.unwrap_err();
        assert!(
            matches!(err.downcast_ref::<ExportError>(),Some(ExportError::Validation{message,..}) if message==expected)
        );
    }
    let err = job.create(batch()).await.unwrap_err();
    assert!(
        matches!(err.downcast_ref::<ExportError>(),Some(ExportError::NotFound(id)) if id=="trial")
    );
    let err = job.create(batch()).await.unwrap_err();
    assert!(err.to_string().contains("boom"));
    assert!(matches!(err.downcast_ref::<ExportError>(),
        Some(ExportError::Operation { runtime_status, failure_details: Some(details), .. })
        if *runtime_status == i32::from(Status::Terminated) && details.inner_failure.is_some()
    ));
    Ok(())
}

fn deleting() -> Hub {
    let mut hub = Hub::default();
    hub.completions
        .push_back(completed(Some(&json!(RUN).to_string())));
    hub
}

#[tokio::test]
async fn go_delete_only_cleans_the_generation_returned_by_the_entity() -> Result<()> {
    let mut hub = deleting();
    ExportHistoryClient::new(&mut hub)
        .job("trial")?
        .delete()
        .await?;
    assert_eq!(
        body(&hub.starts[0]),
        json!({"EntityId":"@exportjob@trial","OperationName":"Delete"})
    );
    assert_eq!(
        hub.calls,
        [
            "start ExecuteExportJobOperationOrchestrator".to_owned(),
            "operation operation".to_owned(),
            format!("terminate {RUN}"),
            format!("settle {RUN}"),
            format!("purge {RUN}")
        ]
    );
    Ok(())
}

#[tokio::test]
async fn absent_failed_malformed_and_foreign_delete_results_never_trigger_cleanup() -> Result<()> {
    let outcomes = [
        completed(Some("\"\"")),
        failed("Unknown", &[]),
        completed(None),
        completed(Some("not json")),
        completed(Some("{}")),
        completed(Some("123")),
        completed(Some(
            "\"ExportJob-trial-other-0123456789abcdef0123456789abcdef\"",
        )),
    ];
    for (index, outcome) in outcomes.into_iter().enumerate() {
        let mut hub = Hub::default();
        hub.completions.push_back(outcome);
        let result = ExportHistoryClient::new(&mut hub)
            .job("trial")?
            .delete()
            .await;
        assert_eq!(result.is_ok(), index == 0);
        assert_eq!(
            hub.calls,
            [
                "start ExecuteExportJobOperationOrchestrator",
                "operation operation"
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn go_cleanup_tolerates_missing_and_stops_at_other_errors() -> Result<()> {
    for step in ["terminate", "settle", "purge"] {
        for code in [tonic::Code::NotFound, tonic::Code::Unavailable] {
            let mut hub = deleting();
            hub.fail = Some((step, code));
            let result = ExportHistoryClient::new(&mut hub)
                .job("trial")?
                .delete()
                .await;
            if code == tonic::Code::NotFound {
                result?;
            } else {
                assert_eq!(
                    result
                        .unwrap_err()
                        .downcast_ref::<tonic::Status>()
                        .unwrap()
                        .code(),
                    code
                );
            }
            assert_eq!(hub.calls.last(), Some(&format!("{step} {RUN}")));
        }
    }
    Ok(())
}

#[tokio::test]
async fn python_cancel_signals_first_and_handles_missing_or_slow_cleanup() -> Result<()> {
    for (step, code) in [
        ("cleanup", tonic::Code::NotFound),
        ("settle", tonic::Code::DeadlineExceeded),
        ("terminate", tonic::Code::PermissionDenied),
    ] {
        let mut hub = Hub {
            fail: Some((step, code)),
            ..Default::default()
        };
        let result = ExportHistoryClient::new(&mut hub)
            .with_worker(ExportWorker::Python)
            .job("trial")?
            .cancel()
            .await;
        assert_eq!(
            hub.signals,
            [(
                "@exportjobentity@trial".to_owned(),
                "delete".to_owned(),
                None
            )]
        );
        if code == tonic::Code::PermissionDenied {
            assert!(result.is_err());
            assert_eq!(hub.calls.len(), 2);
        } else {
            result?;
            assert_eq!(
                hub.calls,
                [
                    "signal @exportjobentity@trial",
                    "terminate export-job-trial",
                    "settle export-job-trial",
                    "purge export-job-trial"
                ]
            );
        }
    }
    Ok(())
}

const ZERO: &str = "0001-01-01T00:00:00Z";

#[tokio::test]
async fn partial_go_description_preserves_reported_values_without_create_defaults() -> Result<()> {
    let mut hub = Hub::default();
    hub.reads.extend([
        Some(row("@exportjob@JOB-1",json!({"Status":1}))),
        Some(row("@exportjob@job-1",json!({
            "Status":1,"CreatedAt":"2020-01-01T01:00:00.123456789+01:00","LastModifiedAt":NEXT,
            "ScannedInstances":3,"ExportedInstances":2,"OrchestratorInstanceId":"driver-other",
            "Config":{"Mode":1,"Filter":{"CompletedTimeFrom":ZERO,"CompletedTimeTo":null},
                "Destination":{"Container":"container"},"Format":{"Kind":"Jsonl","SchemaVersion":"1.0"},
                "MaxInstancesPerBatch":0,"MaxParallelExports":0}
        }))),
        Some(row("@exportjob@job-1",json!({"Status":2,"CreatedAt":ZERO,"LastError":"export failed",
            "Config":{"Filter":{"RuntimeStatus":[5,3,1]},"Format":{"Kind":1}},
            "Checkpoint":{"LastInstanceKey":"opaque"},"LastCheckpointTime":NEXT}))),
    ]);
    let mut client = ExportHistoryClient::new(&mut hub);
    let mut job = client.job("job-1")?;
    let bare = job.describe().await?;
    assert_eq!(bare.job_id, "job-1");
    assert_eq!(bare.status, ExportJobStatus::Active);
    assert_eq!((bare.scanned_instances, bare.exported_instances), (0, 0));
    assert!(bare.config.is_none() && bare.checkpoint.is_none());
    assert!(bare.created_at.is_none() && bare.last_modified_at.is_none());
    let state = job.describe().await?;
    assert_eq!(state.job_id, "job-1");
    assert_eq!(state.status, ExportJobStatus::Active);
    assert_eq!((state.scanned_instances, state.exported_instances), (3, 2));
    let created = state.created_at.unwrap();
    assert_eq!(created.timestamp(), 1_577_836_800);
    assert_eq!(created.timestamp_subsec_nanos(), 123_456_789);
    assert_eq!(
        state.orchestrator_instance_id.as_deref(),
        Some("driver-other")
    );
    let Some(ExportConfigSnapshot::Go(config)) = state.config else {
        panic!("expected Go config")
    };
    assert_eq!(config.mode, Some(ExportMode::Batch));
    assert_eq!(
        config.destination.unwrap().container.as_deref(),
        Some("container")
    );
    assert_eq!(config.max_parallel_exports, Some(0));
    assert_eq!(config.max_instances_per_batch, Some(0));
    let filter = config.filter.unwrap();
    assert_eq!(
        filter.completed_time_from.unwrap(),
        ZERO.parse::<ExportTime>()?.utc()
    );
    assert!(filter.completed_time_to.is_none());
    let failed = job.describe().await?;
    assert_eq!(failed.status, ExportJobStatus::Failed);
    assert_eq!(failed.last_error.as_deref(), Some("export failed"));
    assert_eq!(failed.created_at, Some(ZERO.parse::<ExportTime>()?.utc()));
    assert_eq!(
        failed.last_checkpoint_time,
        Some(NEXT.parse::<ExportTime>()?.utc())
    );
    assert_eq!(
        failed.checkpoint.unwrap().last_instance_key.as_deref(),
        Some("opaque")
    );
    let Some(ExportConfigSnapshot::Go(config)) = failed.config else {
        panic!("expected Go config")
    };
    assert_eq!(config.mode, None);
    assert_eq!(config.max_parallel_exports, None);
    assert_eq!(config.filter.unwrap().runtime_status, Some(vec![5, 3, 1]));
    assert_eq!(
        config.format.unwrap().kind,
        Some(durabletask::export_models::ExportFormatKind::Json)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn pending_go_state_is_visible_and_waits_for_a_terminal_transition() -> Result<()> {
    let mut hub = Hub::default();
    hub.reads.extend([
        Some(row("@exportjob@trial", json!({}))),
        Some(row("@exportjob@trial", json!({"Status":0,"Config":null}))),
        Some(row("@exportjob@trial", json!({"Status":1}))),
        Some(row(
            "@exportjob@trial",
            json!({"Status":3,"ExportedInstances":17}),
        )),
    ]);
    let mut exports = ExportHistoryClient::new(&mut hub);
    let mut job = exports.job("trial")?;
    assert_eq!(job.describe().await?.status, ExportJobStatus::Pending);
    let final_job = job
        .wait(Duration::from_secs(5), Duration::from_secs(1))
        .await?;
    assert_eq!(final_job.status, ExportJobStatus::Completed);
    assert_eq!(final_job.exported_instances, 17);
    assert_eq!(hub.calls.len(), 4);
    Ok(())
}

#[tokio::test]
async fn go_partial_pages_filter_by_status_and_exclusive_time_without_hiding_corruption()
-> Result<()> {
    let mut hub = Hub::default();
    let mut bad = row("@exportjob@bad", Value::Null);
    bad.serialized_state = Some("not json".into());
    let rows = vec![
        row("@exportjob@job-1", json!({"Status":1,"CreatedAt":DAY})),
        row("@exportjob@job-2", json!({"Status":3,"CreatedAt":NEXT})),
        EntityMetadata {
            instance_id: "@exportjob@deleted".into(),
            ..Default::default()
        },
        bad,
    ];
    for _ in 0..3 {
        hub.pages.push_back(QueryEntitiesResponse {
            entities: rows.clone(),
            continuation_token: Some("next".into()),
        });
    }
    let mut client = ExportHistoryClient::new(&mut hub);
    let mut query = ExportJobQuery::default();
    let page = client.list_jobs(&query, None).await?;
    assert_eq!(
        page.jobs
            .iter()
            .map(|j| j.job_id.as_str())
            .collect::<Vec<_>>(),
        ["job-1", "job-2"]
    );
    assert_eq!(page.continuation_token.as_deref(), Some("next"));
    assert_eq!(page.unreadable.len(), 1);
    assert_eq!(page.unreadable[0].job_id, "bad");
    assert!(
        page.unreadable[0]
            .error
            .downcast_ref::<serde_json::Error>()
            .is_some()
    );
    query.status = vec![ExportJobStatus::Active];
    let active = client.list_jobs(&query, None).await?;
    assert_eq!(active.jobs.len(), 1);
    assert_eq!(active.jobs[0].job_id, "job-1");
    query.status.clear();
    query.created_from = Some(DAY.parse()?);
    let filtered = client.list_jobs(&query, None).await?;
    assert_eq!(filtered.jobs.len(), 1);
    assert_eq!(filtered.jobs[0].job_id, "job-2");
    assert_eq!(filtered.unreadable.len(), 1);
    let wire = hub.queries[0].query.as_ref().unwrap();
    assert_eq!(wire.instance_id_starts_with.as_deref(), Some("@exportjob@"));
    assert_eq!(wire.page_size, Some(100));
    assert!(wire.include_state);
    Ok(())
}

#[tokio::test]
async fn go_zero_bounds_are_disabled_but_undated_rows_compare_as_zero() -> Result<()> {
    let mut hub = Hub::default();
    let rows = vec![
        row("@exportjob@pending", json!({"Status":0})),
        row("@exportjob@zero", json!({"Status":1,"CreatedAt":ZERO})),
        row("@exportjob@exact", json!({"Status":1,"CreatedAt":DAY})),
        row(
            "@exportjob@later",
            json!({"Status":1,"CreatedAt":"2020-01-01T00:00:00.000000001Z"}),
        ),
    ];
    for _ in 0..4 {
        hub.pages.push_back(QueryEntitiesResponse {
            entities: rows.clone(),
            continuation_token: None,
        });
    }
    let mut client = ExportHistoryClient::new(&mut hub);
    let mut query = ExportJobQuery {
        created_from: Some(ZERO.parse()?),
        created_to: Some(ZERO.parse()?),
        ..Default::default()
    };
    assert_eq!(client.list_jobs(&query, None).await?.jobs.len(), 4);
    query.created_to = Some(DAY.parse()?);
    assert_eq!(client.list_jobs(&query, None).await?.jobs.len(), 2);
    query.status = vec![ExportJobStatus::Pending];
    let pending = client.list_jobs(&query, None).await?;
    assert_eq!(pending.jobs.len(), 1);
    assert_eq!(pending.jobs[0].job_id, "pending");
    query.status.clear();
    query.created_to = None;
    query.created_from = Some(DAY.parse()?);
    let later = client.list_jobs(&query, None).await?;
    assert_eq!(later.jobs.len(), 1);
    assert_eq!(later.jobs[0].job_id, "later");
    Ok(())
}

#[tokio::test]
async fn broken_go_fields_never_turn_into_pending_jobs_or_destructive_actions() -> Result<()> {
    let mut hub = Hub::default();
    let bad = [
        json!(false),
        json!([]),
        json!(null),
        json!({"Status":-1}),
        json!({"Status":"Active"}),
        json!({"Status":1,"CreatedAt":"not a date"}),
        json!({"ScannedInstances":1.5}),
        json!({"Checkpoint":false}),
        json!({"Config":{"Filter":{"RuntimeStatus":["wrong"]}}}),
        json!({"Config":{"Mode":7}}),
        json!({"Config":{"Destination":"container"}}),
        json!({"Config":{"Format":{"Kind":"CSV"}}}),
        json!({"OrchestratorInstanceId":7}),
    ];
    for value in bad {
        hub.reads.push_back(Some(row("@exportjob@trial", value)));
        let err = ExportHistoryClient::new(&mut hub)
            .get_job("trial")
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<serde_json::Error>().is_some());
    }
    assert!(hub.calls.iter().all(|call| call == "read @exportjob@trial"));
    Ok(())
}

#[tokio::test]
async fn python_stays_strict_and_retains_failure_details_and_checkpoint() -> Result<()> {
    let mut hub = Hub::default();
    let mut valid: Value =
        serde_json::from_str(python("Failed").serialized_state.as_deref().unwrap())?;
    valid["failed_instances"] = json!(1);
    valid["failures"] =
        json!([{"instance_id":"one","reason":"unreadable","attempt_count":2,"last_attempt":DAY}]);
    valid["checkpoint"] = json!({"last_instance_key":"next"});
    for field in ["created_at", "last_modified_at", "config"] {
        let mut broken = valid.clone();
        broken.as_object_mut().unwrap().remove(field);
        hub.reads
            .push_back(Some(row("@exportjobentity@trial", broken)));
    }
    let mut pending = valid.clone();
    pending["status"] = json!("Pending");
    hub.reads.extend([
        Some(row("@exportjobentity@trial", pending)),
        Some(row("@exportjobentity@trial", valid)),
    ]);
    let mut exports = ExportHistoryClient::new(&mut hub).with_worker(ExportWorker::Python);
    for _ in 0..4 {
        assert!(exports.get_job("trial").await.is_err());
    }
    let state = exports.job("trial")?.describe().await?;
    assert_eq!(state.failed_instances, Some(1));
    assert_eq!(state.failures[0].attempt_count, 2);
    assert_eq!(
        state.checkpoint.unwrap().last_instance_key.as_deref(),
        Some("next")
    );
    assert!(matches!(
        state.config,
        Some(ExportConfigSnapshot::Python(_))
    ));
    Ok(())
}

#[tokio::test]
async fn handle_rejects_conflicting_job_id_before_dispatch_and_preserves_exact_key() -> Result<()> {
    let mut hub = Hub::default();
    let mut exports = ExportHistoryClient::new(&mut hub);
    let mut job = exports.job("Mixed-ID")?;
    let error = job.create_with_id("mixed-id", batch()).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<ExportError>(),Some(ExportError::Validation{job_id,..}) if job_id=="Mixed-ID")
    );
    job.create_with_id("Mixed-ID", batch()).await?;
    job.create_with_id("", batch()).await?;
    assert_eq!(hub.starts.len(), 2);
    for request in &hub.starts {
        let envelope = body(request);
        assert_eq!(envelope["EntityId"], "@exportjob@Mixed-ID");
        assert_eq!(envelope["Input"]["JobId"], "Mixed-ID");
    }
    Ok(())
}

#[tokio::test]
async fn zero_batch_bounds_fail_before_start_and_continuous_zero_uses_the_submission_time()
-> Result<()> {
    let mut hub = Hub::default();
    let mut exports = ExportHistoryClient::new(&mut hub);
    let mut job = exports.job("trial")?;
    let mut options = batch();
    options.filter.completed_time_from = ZERO.parse()?;
    for to in [Some(NEXT.parse()?), Some(ZERO.parse()?)] {
        options.filter.completed_time_to = to;
        let error = job.create(options.clone()).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<ExportError>(),
            Some(ExportError::Validation { .. })
        ));
    }
    options.filter.completed_time_from = DAY.parse()?;
    assert!(job.create(options.clone()).await.is_err());
    options.mode = ExportMode::Continuous;
    options.filter.completed_time_from = ZERO.parse()?;
    job.create(options).await?;
    assert_eq!(hub.starts.len(), 1);
    let input = &body(&hub.starts[0])["Input"];
    assert_eq!(input["Mode"], 2);
    assert!(input["CompletedTimeTo"].is_null());
    assert_ne!(
        input["CompletedTimeFrom"]
            .as_str()
            .unwrap()
            .parse::<ExportTime>()?,
        ZERO.parse::<ExportTime>()?
    );
    Ok(())
}

#[tokio::test]
async fn go_creation_normalizes_blank_ids_only_at_collection_scope() -> Result<()> {
    let mut hub = Hub::default();
    let mut exports = ExportHistoryClient::new(&mut hub);
    let mut ids = Vec::new();
    for key in ["", "", "   ", "custom-job-id"] {
        let job = exports.create_job(Some(key), batch()).await?;
        if key.trim().is_empty() {
            assert_eq!(job.id().len(), 32);
            assert!(job.id().bytes().all(|b| b.is_ascii_hexdigit()));
        } else {
            assert_eq!(job.id(), key);
        }
        ids.push(job.id().to_owned());
    }
    assert!(exports.job("").is_err());
    assert!(exports.job("   ").is_err());
    assert_ne!(ids[0], ids[1]);
    for (request, id) in hub.starts.iter().zip(ids) {
        let input = body(request);
        assert_eq!(input["EntityId"], format!("@exportjob@{id}"));
        assert_eq!(input["Input"]["JobId"], id);
    }
    Ok(())
}
