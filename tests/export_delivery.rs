//! Offline delivery through the real Go export client, registry and replay engine.
use anyhow::{Result, bail};
use durabletask::{
    EntityId,
    entity_dispatch::EntityRegistry,
    export_client::{
        ExportBackend, ExportError, ExportHistoryClient, entity,
        options::{GoExportDefaults, GoExportOptions},
        orchestration::replay_turn,
        storage::EXPORT_INSTANCE_HISTORY_ACTIVITY,
        worker::{
            EXPORT_JOB_ORCHESTRATOR, EXPORT_OPERATION_ORCHESTRATOR,
            LIST_TERMINAL_INSTANCES_ACTIVITY,
        },
    },
    export_delivery::{
        self as delivery, Checkpoint, CommitCheckpoint, DeliveryFailure, InstancePage,
        MarkAsFailed, Operation, OperationRequest as Envelope, RunRequest,
    },
    export_models::{ExportJobStatus as JobStatus, ExportMode},
    retry_policy::RetryOutcome,
    wire::{
        history_event::EventType as Event, operation_action::OperationActionType as Effect,
        operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::time::Duration;

const JOB: &str = "@exportjob@job-1";
fn batch() -> GoExportOptions {
    GoExportOptions {
        mode: Some(ExportMode::Batch),
        completed_time_from: Some("2024-05-05T05:07:08Z".parse().unwrap()),
        completed_time_to: Some("2024-05-05T06:07:08Z".parse().unwrap()),
        ..Default::default()
    }
}

#[test]
fn system_routes_and_operation_envelopes_match_the_scheduler() -> Result<()> {
    let id = delivery::entity_id("abc")?;
    assert_eq!(id.name(), "exportjob");
    assert_eq!(id.key(), "abc");
    assert_eq!(id.to_string(), "@exportjob@abc");
    assert_eq!(delivery::ENTITY_NAME, "ExportJob");
    assert_eq!(delivery::DRIVER_PREFIX, "ExportJob-");
    assert_eq!(EXPORT_JOB_ORCHESTRATOR, "ExportJobOrchestrator");
    assert_eq!(
        EXPORT_OPERATION_ORCHESTRATOR,
        "ExecuteExportJobOperationOrchestrator"
    );
    assert_eq!(
        LIST_TERMINAL_INSTANCES_ACTIVITY,
        "ListTerminalInstancesActivity"
    );
    assert_eq!(
        EXPORT_INSTANCE_HISTORY_ACTIVITY,
        "ExportInstanceHistoryActivity"
    );
    use delivery::Operation::{
        CommitCheckpoint, Create, Delete, Get, MarkAsCompleted, MarkAsFailed, Run,
    };
    assert_eq!(
        serde_json::to_value([
            Create,
            Get,
            Run,
            CommitCheckpoint,
            MarkAsCompleted,
            MarkAsFailed,
            Delete
        ])?,
        json!([
            "Create",
            "Get",
            "Run",
            "CommitCheckpoint",
            "MarkAsCompleted",
            "MarkAsFailed",
            "Delete"
        ])
    );
    let mut request = Envelope {
        entity_id: delivery::entity_id("job-1")?,
        operation_name: Create,
        input: Some(json!({"Mode":1})),
    };
    let encoded = serde_json::to_value(&request)?;
    assert_eq!(
        encoded,
        json!({"EntityId":JOB,"OperationName":"Create","Input":{"Mode":1}})
    );
    assert_eq!(serde_json::from_value::<Envelope>(encoded)?, request);
    request.operation_name = Get;
    request.input = None;
    assert_eq!(
        serde_json::to_value(request)?,
        json!({"EntityId":JOB,"OperationName":"Get"})
    );
    Ok(())
}

#[test]
fn resumed_runs_keep_the_generation_even_when_cycles_reset() -> Result<()> {
    for cycles in [0, 3] {
        let run = RunRequest {
            job_entity_id: delivery::entity_id("job-1")?,
            processed_cycles: cycles,
            run_token: "run-a".into(),
            continued_execution: true,
        };
        let wire = serde_json::to_value(&run)?;
        assert_eq!(
            wire,
            json!({"JobEntityId":JOB,"ProcessedCycles":cycles,"RunToken":"run-a","ContinuedExecution":true})
        );
        assert_eq!(serde_json::from_value::<RunRequest>(wire)?, run);
    }
    Ok(())
}

#[test]
fn failure_mutations_require_an_object_and_keep_the_reason() -> Result<()> {
    for invalid in [json!("boom"), json!([1, 2]), json!(["run-a", "boom"])] {
        assert!(serde_json::from_value::<MarkAsFailed>(invalid).is_err());
    }
    let empty: MarkAsFailed = serde_json::from_value(json!({}))?;
    assert!(empty.error.is_empty());
    let wire = json!({"RunToken":"run-a","Error":"boom"});
    let failure: MarkAsFailed = serde_json::from_value(wire.clone())?;
    assert_eq!(failure.run_token, "run-a");
    assert_eq!(failure.error, "boom");
    assert_eq!(serde_json::to_value(failure)?, wire);
    Ok(())
}

#[test]
fn a_failed_page_reports_attempts_without_advancing_the_cursor() -> Result<()> {
    let page = InstancePage {
        instance_ids: vec!["a".into(), "b".into()],
        next_checkpoint: Some(Checkpoint {
            last_instance_key: "cursor".into(),
        }),
    };
    let wire = serde_json::to_value(&page)?;
    assert_eq!(
        wire,
        json!({"InstanceIds":["a","b"],"NextCheckpoint":{"LastInstanceKey":"cursor"}})
    );
    assert_eq!(serde_json::from_value::<InstancePage>(wire)?, page);
    let mut commit = CommitCheckpoint {
        scanned_instances: 10,
        exported_instances: 9,
        checkpoint: page.next_checkpoint,
        failures: vec![DeliveryFailure {
            instance_id: "i1".into(),
            reason: "boom".into(),
            attempt_count: 3,
            last_attempt: chrono::DateTime::UNIX_EPOCH,
        }],
        ..Default::default()
    };
    let wire = serde_json::to_value(&commit)?;
    assert_eq!(
        wire["Failures"][0],
        json!({"InstanceId":"i1","Reason":"boom","AttemptCount":3,"LastAttempt":"1970-01-01T00:00:00Z"})
    );
    assert_eq!(serde_json::from_value::<CommitCheckpoint>(wire)?, commit);
    commit.checkpoint = None;
    assert!(serde_json::to_value(commit)?.get("Checkpoint").is_none());
    Ok(())
}

#[test]
fn summaries_bound_failure_details_and_keep_the_overflow_count() {
    assert_eq!(
        delivery::summarize_failures(&[]),
        "no failure details available"
    );
    let failures: Vec<_> = (0..12)
        .map(|i| DeliveryFailure {
            instance_id: format!("i{i}"),
            reason: "boom".into(),
            attempt_count: 3,
            last_attempt: chrono::DateTime::UNIX_EPOCH,
        })
        .collect();
    let summary = delivery::summarize_failures(&failures);
    assert!(summary.starts_with("InstanceId: i0, Reason: boom"));
    assert!(summary.ends_with("InstanceId: i9, Reason: boom ... and 2 more failures"));
    assert!(!summary.contains("InstanceId: i10"));
    assert_eq!(summary.matches("InstanceId: ").count(), 10);
}

#[test]
fn retries_double_until_the_activity_limit() -> Result<()> {
    let policy = delivery::activity_retry_policy().normalized()?;
    assert_eq!(policy.as_policy().max_attempts, 3);
    assert_eq!(policy.as_policy().max_retry_interval_ns, 60_000_000_000);
    let failure = TaskFailureDetails::default();
    for (attempt, seconds) in [(0, 15), (1, 30), (2, 60), (3, 60)] {
        let now = Timestamp::default();
        assert_eq!(
            policy.next_delay(now, attempt, now, RetryOutcome::Failed(&failure)),
            Duration::from_secs(seconds)
        );
    }
    Ok(())
}

#[test]
fn validation_and_missing_job_preserve_identity_across_failure_frames() {
    let error = ExportError::Validation {
        job_id: "job-1".into(),
        message: "bad input".into(),
    };
    let details = delivery::failure_details(&error);
    assert_eq!(details.error_type, "ExportJobClientValidationException");
    assert_eq!(
        details.error_message,
        r#"validation failed for export job "job-1": bad input"#
    );
    assert_eq!(
        details.to_json_properties(),
        Some(json!({"jobId":"job-1","message":"bad input"}))
    );
    let wrapped = anyhow::Error::new(error).context("wrapped");
    assert!(
        matches!(wrapped.downcast_ref::<ExportError>(),Some(ExportError::Validation{job_id,..}) if job_id=="job-1")
    );
    let bare = delivery::failure_details(&ExportError::Validation {
        job_id: String::new(),
        message: "bad input".into(),
    });
    assert_eq!(
        bare.error_message,
        "export job validation failed: bad input"
    );
    let missing = delivery::failure_details(&ExportError::NotFound("missing".into()));
    assert_eq!(missing.error_type, "ExportJobNotFoundException");
    assert_eq!(
        missing.error_message,
        r#"export history job with ID "missing" was not found"#
    );
    assert_eq!(
        missing.to_json_properties(),
        Some(json!({"jobId":"missing"}))
    );
    assert!(
        matches!(delivery::operation_failure("fallback","Get",Some(OrchestrationState{failure_details:Some(missing),..Default::default()})),ExportError::NotFound(id) if id=="missing")
    );
}

#[test]
fn qualified_nested_transitions_override_outer_errors() {
    let error = ExportError::InvalidTransition {
        job_id: "job-1".into(),
        operation: "Create".into(),
        from: Some(JobStatus::Active),
        to: Some(JobStatus::Active),
    };
    let mut inner = delivery::failure_details(&error);
    assert_eq!(inner.error_type, "ExportJobInvalidTransitionException");
    assert_eq!(
        inner.error_message,
        r#"invalid state transition attempted for export job "job-1": cannot transition from Active to Active during Create operation"#
    );
    let props = inner.to_json_properties().unwrap();
    assert_eq!(props["jobId"], "job-1");
    assert_eq!(props["operation"], "Create");
    assert_eq!(props["from"].as_f64(), Some(1.0));
    assert_eq!(props["to"].as_f64(), Some(1.0));
    inner.error_type = format!("Microsoft.DurableTask.ExportHistory.{}", inner.error_type);
    inner.error_message = "inner".into();
    let outer = TaskFailureDetails {
        error_type: "System.InvalidOperationException".into(),
        error_message: "outer".into(),
        inner_failure: Some(Box::new(inner)),
        ..Default::default()
    };
    let find = delivery::find_failure;
    assert_eq!(
        find(Some(&outer), "ExportJobInvalidTransitionException")
            .unwrap()
            .error_message,
        "inner"
    );
    assert!(find(Some(&outer), "ExportJobNotFoundException").is_none());
    assert!(find(None, "ExportJobNotFoundException").is_none());
    let state = OrchestrationState {
        failure_details: Some(outer),
        ..Default::default()
    };
    assert!(
        matches!(delivery::operation_failure("fallback","Get",Some(state)),ExportError::InvalidTransition{job_id,operation,from:Some(JobStatus::Active),to:Some(JobStatus::Active)} if job_id=="job-1" && operation=="Create")
    );
}

#[test]
fn missing_metadata_and_untyped_causes_retain_the_failed_operation() {
    let missing = delivery::operation_failure("job-1", "Create", None);
    assert!(matches!(missing,ExportError::Operation{ref job_id,..} if job_id=="job-1"));
    for (op, message) in [("Create", ""), ("Delete", "boom")] {
        let error = delivery::operation_failure(
            "job-1",
            op,
            Some(OrchestrationState {
                orchestration_status: OrchestrationStatus::Failed.into(),
                failure_details: (!message.is_empty()).then(|| TaskFailureDetails {
                    error_message: message.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let frame = delivery::failure_details(&error);
        assert_eq!(frame.error_type, "ExportJobOperationFailed");
        if message.is_empty() {
            assert!(
                frame
                    .error_message
                    .starts_with(r#"export job "job-1" operation Create failed with status"#)
            );
        } else {
            assert_eq!(
                frame.error_message,
                r#"export job "job-1" operation Delete failed: boom"#
            );
            assert_eq!(frame.inner_failure.unwrap().error_message, message);
        }
    }
}

// The transport controls delivery order. Entity transitions are executed by the SDK.
#[derive(Default)]
struct Hub {
    registry: EntityRegistry,
    state: Option<String>,
    calls: Vec<String>,
    pending: Option<Envelope>,
    run: Option<String>,
    replace: bool,
    malformed: bool,
    no_metadata: bool,
    not_started: bool,
    accepted_only: bool,
    winner: Option<String>,
    gate: Option<tokio::sync::oneshot::Receiver<String>>,
}

impl Hub {
    fn new() -> Result<Self> {
        let mut hub = Self::default();
        entity::register(&mut hub.registry)?;
        Ok(hub)
    }
    fn state(&self) -> Value {
        serde_json::from_str(self.state.as_deref().unwrap()).unwrap()
    }
    fn dispatch(&mut self, op: &str, input: Option<String>) -> Result<EntityBatchResult> {
        let result = self.registry.execute(
            EntityBatchRequest {
                instance_id: JOB.into(),
                entity_state: self.state.clone(),
                operations: vec![durabletask::wire::OperationRequest {
                    operation: op.into(),
                    request_id: "r".into(),
                    input,
                    ..Default::default()
                }],
                ..Default::default()
            },
            "delivery".into(),
        )?;
        assert!(result.failure_details.is_none());
        self.state.clone_from(&result.entity_state);
        if let Some(Effect::SendSignal(signal)) = result
            .actions
            .first()
            .and_then(|a| a.operation_action_type.as_ref())
        {
            assert_eq!(signal.name, "Run");
            self.run.clone_from(&signal.input);
        }
        Ok(result)
    }
    fn call(&mut self, op: &str, input: Option<String>) -> Result<EntityBatchResult> {
        let r = self.dispatch(op, input)?;
        assert!(
            matches!(&r.results[0].result_type, Some(Outcome::Success(_))),
            "{r:?}"
        );
        Ok(r)
    }
    fn start(&mut self) -> Result<StartNewOrchestrationAction> {
        let input = self.run.take();
        let result = self.call("Run", input)?;
        let Some(Effect::StartNewOrchestration(start)) = &result.actions[0].operation_action_type
        else {
            panic!("missing reserved start")
        };
        assert_eq!(self.state()["OrchestratorInstanceId"], start.instance_id);
        Ok(start.clone())
    }
    async fn create(&mut self) -> Result<()> {
        ExportHistoryClient::new(self)
            .job("job-1")?
            .create_go(&batch(), &GoExportDefaults::new("container", "")?)
            .await
    }
    async fn delete(&mut self) -> Result<()> {
        ExportHistoryClient::new(self).job("job-1")?.delete().await
    }
}
impl ExportBackend for Hub {
    async fn start_export(&mut self, request: CreateInstanceRequest) -> Result<String> {
        assert_eq!(request.name, EXPORT_OPERATION_ORCHESTRATOR);
        let envelope: Envelope = serde_json::from_str(request.input.as_deref().unwrap())?;
        assert_eq!(envelope.entity_id.to_string(), JOB);
        self.calls.push(envelope.operation_name.as_str().into());
        self.pending = Some(envelope);
        Ok("op".into())
    }
    async fn wait_export(&mut self, id: &str, _: Duration) -> Result<OrchestrationState> {
        self.calls.push(format!("wait {id}"));
        let mut state = OrchestrationState {
            instance_id: id.into(),
            orchestration_status: OrchestrationStatus::Completed.into(),
            ..Default::default()
        };
        if id != "op" || self.accepted_only {
            return Ok(state);
        }
        let request = self.pending.take().unwrap();
        if let Some(resume) = self.gate.take() {
            self.state = Some(resume.await?);
        }
        if self.no_metadata {
            return Err(delivery::operation_failure(
                "job-1",
                request.operation_name.as_str(),
                None,
            )
            .into());
        }
        let result = self.dispatch(
            request.operation_name.as_str(),
            request.input.map(|v| v.to_string()),
        )?;
        match &result.results[0].result_type {
            Some(Outcome::Success(value)) => state.output.clone_from(&value.result),
            Some(Outcome::Failure(f)) => {
                state.orchestration_status = OrchestrationStatus::Failed.into();
                state.failure_details.clone_from(&f.failure_details);
            }
            _ => bail!("no entity response"),
        }
        if self.replace && request.operation_name == Operation::Delete {
            assert!(self.state.is_none());
            assert_eq!(self.calls, ["Delete", "wait op"]);
            let mut replacement = batch().normalize()?;
            replacement.job_id = "job-1".into();
            replacement.destination = Some(
                durabletask::export_models::ExportDestination::for_blob("other", "new/")?,
            );
            self.call("Create", Some(serde_json::to_string(&replacement)?))?;
            self.start()?;
            self.winner.clone_from(&self.state);
            if self.malformed {
                state.output = Some("invalid-output".into())
            }
        }
        Ok(state)
    }
    async fn read_export(&mut self, _: &EntityId) -> Result<Option<EntityMetadata>> {
        self.calls.push("read".into());
        Ok(self.state.as_ref().map(|raw| EntityMetadata {
            instance_id: JOB.into(),
            serialized_state: Some(raw.clone()),
            ..Default::default()
        }))
    }
    async fn query_exports(&mut self, _: QueryEntitiesRequest) -> Result<QueryEntitiesResponse> {
        bail!("unexpected query")
    }
    async fn signal_export(&mut self, _: &EntityId, _: &str, _: Option<Value>) -> Result<()> {
        bail!("unexpected signal")
    }
    async fn terminate_export(&mut self, id: &str, _: Option<Value>) -> Result<()> {
        self.calls.push(format!("terminate {id}"));
        if self.not_started {
            return Err(tonic::Status::not_found("not started").into());
        }
        Ok(())
    }
    async fn purge_export(&mut self, id: &str) -> Result<()> {
        self.calls.push(format!("purge {id}"));
        Ok(())
    }
}

#[tokio::test]
async fn creation_never_reads_or_cleans_a_previous_generation() -> Result<()> {
    for status in [1, 2, 3] {
        let mut hub = Hub::new()?;
        hub.state =
            Some(json!({"Status":status,"OrchestratorInstanceId":"previous-run"}).to_string());
        hub.accepted_only = true;
        hub.create().await?;
        assert_eq!(hub.calls, ["Create", "wait op"]);
    }
    Ok(())
}

#[tokio::test]
async fn deletion_only_cleans_the_removed_driver_even_after_recreation() -> Result<()> {
    for replace in [false, true] {
        let mut hub = Hub::new()?;
        hub.create().await?;
        let old = hub.start()?.instance_id;
        hub.calls.clear();
        hub.replace = replace;
        hub.delete().await?;
        assert_eq!(
            hub.calls,
            vec![
                "Delete".to_owned(),
                "wait op".into(),
                format!("terminate {old}"),
                format!("wait {old}"),
                format!("purge {old}")
            ]
        );
        if replace {
            assert_eq!(hub.state, hub.winner);
            assert_ne!(hub.state()["OrchestratorInstanceId"], old);
            assert_eq!(hub.state()["Status"], 1);
            let captured =
                delivery::RemovedGeneration::from_output("job-1", &serde_json::to_string(&old)?)?
                    .unwrap();
            assert!(
                delivery::RemovedGeneration::from_output("job-2", &serde_json::to_string(&old)?)
                    .is_err()
            );
            hub.not_started = true;
            captured.cleanup(&mut hub, Duration::from_secs(30)).await?;
            assert_eq!(hub.calls.len(), 6);
            assert_eq!(hub.calls[5], format!("terminate {old}"));
            assert_eq!(hub.state, hub.winner);
        } else {
            assert!(hub.state.is_none())
        }
    }
    Ok(())
}

#[tokio::test]
async fn malformed_delete_output_never_selects_the_replacement() -> Result<()> {
    let mut hub = Hub::new()?;
    hub.create().await?;
    hub.calls.clear();
    hub.replace = true;
    hub.malformed = true;
    let error = hub.delete().await.unwrap_err();
    assert!(error.to_string().contains("decode Delete result"));
    assert_eq!(hub.calls, ["Delete", "wait op"]);
    assert_eq!(hub.state, hub.winner);
    assert_eq!(hub.state()["Status"], 1);
    Ok(())
}

#[tokio::test]
async fn missing_completion_stops_delete_before_cleanup() -> Result<()> {
    let mut hub = Hub::new()?;
    hub.no_metadata = true;
    let error = hub.delete().await.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<ExportError>(), Some(ExportError::Operation{job_id,operation,..}) if job_id=="job-1" && operation=="Delete")
    );
    assert_eq!(hub.calls, ["Delete", "wait op"]);
    Ok(())
}

#[tokio::test]
async fn deletion_before_run_captures_the_reservation_and_fences_the_signal() -> Result<()> {
    let mut hub = Hub::new()?;
    hub.create().await?;
    let id = hub.state()["OrchestratorInstanceId"]
        .as_str()
        .unwrap()
        .to_owned();
    let delayed = hub.run.take().unwrap();
    hub.calls.clear();
    hub.not_started = true;
    hub.delete().await?;
    assert_eq!(hub.calls, ["Delete", "wait op", &format!("terminate {id}")]);
    assert!(hub.call("Run", Some(delayed))?.actions.is_empty());
    assert!(hub.state.is_none());
    hub.calls.clear();
    hub.delete().await?;
    assert_eq!(hub.calls, ["Delete", "wait op"]);
    Ok(())
}

#[test]
fn registration_and_nonempty_generation_are_enforced_by_the_entity() -> Result<()> {
    let mut hub = Hub::new()?;
    assert!(entity::register(&mut hub.registry).is_err());
    for stored in ["", "run-a", "run-b"] {
        for given in ["", "run-a", "run-b"] {
            hub.state = Some(json!({"Status":1,"RunToken":stored}).to_string());
            let before = hub.state.clone();
            hub.call(
                "MarkAsCompleted",
                Some(json!({"RunToken":given}).to_string()),
            )?;
            if !stored.is_empty() && stored == given {
                assert_eq!(hub.state()["Status"], 3)
            } else {
                assert_eq!(hub.state, before)
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn stale_start_finishes_without_scheduling_work_on_the_replacement() -> Result<()> {
    let mut hub = Hub::new()?;
    hub.create().await?;
    let start = hub.start()?;
    hub.not_started = true;
    hub.delete().await?;
    hub.create().await?;
    let replacement = hub.start()?;
    assert_ne!(start.instance_id, replacement.instance_id);
    let snapshot = hub.state.clone();
    let event = |event_id, event_type| HistoryEvent {
        event_id,
        timestamp: Some(Timestamp {
            seconds: 1_720_000_000,
            nanos: 0,
        }),
        event_type: Some(event_type),
    };
    let mut req = OrchestratorRequest {
        instance_id: start.instance_id,
        execution_id: Some("delayed".into()),
        entity_parameters: Some(OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        new_events: vec![
            event(-1, Event::OrchestratorStarted(Default::default())),
            event(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: start.name,
                    input: start.input,
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    };
    let first = replay_turn(&req, "first".into())?;
    assert_eq!(first.actions.len(), 1);
    let Some(Action::SendEntityMessage(send)) = &first.actions[0].orchestrator_action_type else {
        panic!("expected entity read")
    };
    let Some(Message::EntityOperationCalled(call)) = &send.entity_message_type else {
        panic!("missing entity request")
    };
    assert_eq!(call.operation, "Get");
    let read = hub.call(&call.operation, call.input.clone())?;
    let Some(Outcome::Success(answer)) = &read.results[0].result_type else {
        panic!("missing state")
    };
    let mut marker = call.clone();
    marker.parent_instance_id = None;
    marker.parent_execution_id = None;
    req.past_events.append(&mut req.new_events);
    req.past_events.push(event(
        first.actions[0].id,
        Event::EntityOperationCalled(marker),
    ));
    req.new_events = vec![
        event(-1, Event::OrchestratorStarted(Default::default())),
        event(
            -1,
            Event::EntityOperationCompleted(EntityOperationCompletedEvent {
                request_id: call.request_id.clone(),
                output: answer.result.clone(),
            }),
        ),
    ];
    let last = replay_turn(&req, "last".into())?;
    assert_eq!(last.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &last.actions[0].orchestrator_action_type else {
        panic!("stale start scheduled work")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert_eq!(hub.state, snapshot);
    Ok(())
}

#[tokio::test]
async fn losing_create_cannot_clean_the_winner_after_either_terminal_state() -> Result<()> {
    for terminal in ["MarkAsCompleted", "MarkAsFailed"] {
        let mut first = Hub::new()?;
        first.create().await?;
        let previous = first.start()?;
        let run: RunRequest = serde_json::from_str(previous.input.as_deref().unwrap())?;
        first.call(
            terminal,
            Some(json!({"RunToken":run.run_token}).to_string()),
        )?;
        let mut second = Hub::new()?;
        second.state.clone_from(&first.state);
        let (resume, received) = tokio::sync::oneshot::channel();
        second.gate = Some(received);
        let mut pending = Box::pin(second.create());
        std::future::poll_fn(|cx| {
            assert!(
                pending.as_mut().poll(cx).is_pending(),
                "second create did not pause"
            );
            std::task::Poll::Ready(())
        })
        .await;
        first.create().await?;
        let start = first.start()?;
        assert_ne!(start.instance_id, previous.instance_id);
        resume.send(first.state.clone().unwrap()).unwrap();
        let lost = pending.await;
        assert_eq!(first.calls, ["Create", "wait op", "Create", "wait op"]);
        assert!(matches!(
            lost.unwrap_err().downcast_ref::<ExportError>(),
            Some(ExportError::InvalidTransition {
                from: Some(JobStatus::Active),
                to: Some(JobStatus::Active),
                ..
            })
        ));
        assert_eq!(first.state, second.state);
        assert_eq!(second.calls, ["Create", "wait op"]);
    }
    Ok(())
}

#[test]
fn operation_properties_use_numeric_protobuf_values_and_nonempty_strings() {
    let frame = TaskFailureDetails {
        properties: [
            ("int".into(), 7.0.into()),
            ("int32".into(), f64::from(8_i32).into()),
            ("int64".into(), 9.0.into()),
            ("float".into(), 10.0.into()),
            ("text".into(), "value".into()),
            ("empty".into(), "".into()),
            ("unknown".into(), true.into()),
        ]
        .into(),
        ..Default::default()
    };
    for (key, expected) in [
        ("int", 7),
        ("int32", 8),
        ("int64", 9),
        ("float", 10),
        ("unknown", 0),
        ("absent", 0),
    ] {
        assert_eq!(delivery::integer_property(Some(&frame), key), expected);
    }
    assert_eq!(delivery::integer_property(None, "absent"), 0);
    assert_eq!(
        delivery::string_property(Some(&frame), "text", "fallback"),
        "value"
    );
    for key in ["empty", "absent", "int"] {
        assert_eq!(
            delivery::string_property(Some(&frame), key, "fallback"),
            "fallback"
        );
    }
    assert_eq!(
        delivery::string_property(None, "text", "fallback"),
        "fallback"
    );
}

#[test]
fn status_and_mode_codes_keep_unknown_values_distinct() {
    for (code, name, valid) in [
        (0, "ExportMode(0)", false),
        (1, "Batch", true),
        (2, "Continuous", true),
        (3, "ExportMode(3)", false),
    ] {
        let mode = delivery::ModeCode(code);
        assert_eq!(mode.to_string(), name);
        assert_eq!(mode.known().is_some(), valid);
        if let Some(value) = mode.known() {
            assert_eq!(delivery::ModeCode::from(value).0, code);
        }
    }
    for (code, name, valid) in [
        (0, "Pending", true),
        (1, "Active", true),
        (2, "Failed", true),
        (3, "Completed", true),
        (9, "ExportJobStatus(9)", false),
    ] {
        let status = delivery::StatusCode(code);
        assert_eq!(status.to_string(), name);
        assert_eq!(status.known().is_some(), valid);
        if let Some(value) = status.known() {
            assert_eq!(delivery::StatusCode::from(value).0, code);
        }
    }
}

#[test]
fn format_codes_are_strict_on_the_wire_and_fall_back_only_for_object_metadata() -> Result<()> {
    use delivery::FormatCode;
    let default = durabletask::export_models::ExportFormat::default();
    assert_eq!(default.schema_version, "1.0");
    assert_eq!(FormatCode::from(default.kind), FormatCode(0));
    for (code, name, suffix, mime) in [
        (0, "Jsonl", "jsonl.gz", "application/gzip"),
        (1, "Json", "json", "application/json"),
    ] {
        for wire in [
            json!(code),
            json!(name),
            json!(name.to_lowercase()),
            json!(name.to_uppercase()),
        ] {
            let kind: FormatCode = serde_json::from_value(wire)?;
            assert_eq!(kind.0, code);
            assert_eq!(serde_json::to_value(kind)?, name);
            assert_eq!(kind.file_extension(), suffix);
            assert_eq!(kind.content_type(), mime);
        }
    }
    for wire in [json!(7), json!("csv"), json!({})] {
        assert!(serde_json::from_value::<FormatCode>(wire).is_err());
    }
    let unknown = FormatCode(9);
    assert!(serde_json::to_value(unknown).is_err());
    assert_eq!(unknown.file_extension(), "jsonl.gz");
    assert_eq!(unknown.content_type(), "application/gzip");
    Ok(())
}

#[tokio::test]
async fn persisted_state_keeps_generation_configuration_and_progress_on_replay() -> Result<()> {
    let mut hub = Hub::new()?;
    hub.create().await?;
    let mut raw = hub.state();
    let clock = "2024-05-05T06:07:08Z";
    for key in ["CreatedAt", "LastModifiedAt", "LastCheckpointTime"] {
        raw[key] = clock.into();
    }
    raw["Checkpoint"] = json!({"LastInstanceKey":"cursor"});
    raw["LastError"] = "boom".into();
    raw["RunToken"] = "run-a".into();
    raw["OrchestratorInstanceId"] = "ExportJob-job-run-a".into();
    raw["ScannedInstances"] = 12.into();
    raw["ExportedInstances"] = 11.into();
    let state: delivery::JobState = serde_json::from_value(raw.clone())?;
    assert_eq!(state.status.known(), Some(JobStatus::Active));
    let config = state.config.as_ref().unwrap();
    assert_eq!(config.mode, Some(ExportMode::Batch));
    assert_eq!(
        config.destination.as_ref().unwrap().container.as_deref(),
        Some("container")
    );
    assert_eq!(config.max_instances_per_batch, Some(100));
    assert_eq!(
        state.checkpoint.as_ref().unwrap().last_instance_key,
        "cursor"
    );
    assert_eq!(
        (state.scanned_instances, state.exported_instances),
        (12, 11)
    );
    assert_eq!(state.last_error, "boom");
    assert_eq!(state.run_token, "run-a");
    assert_eq!(state.orchestrator_instance_id, "ExportJob-job-run-a");
    let encoded = serde_json::to_value(&state)?;
    assert_eq!(encoded, raw);
    assert_eq!(
        serde_json::from_value::<delivery::JobState>(encoded)?,
        state
    );
    assert_eq!(
        serde_json::to_value(delivery::JobState::default())?,
        json!({"Status":0,"ScannedInstances":0,"ExportedInstances":0})
    );
    Ok(())
}

mod archive {
    use super::*;
    use durabletask::{
        blob_options::BlobTarget,
        export_client::storage::{ExportSink, ExportUpload},
        export_delivery::{
            ArchiveOptions, ArchiveSink, BlobStager, archive_object, safe_account_url,
        },
    };
    use std::collections::BTreeMap;

    const ACCOUNT: &str = "https://account.blob.core.windows.net";
    const CONNECTION: &str = "DefaultEndpointsProtocol=https;AccountName=testaccount;AccountKey=placeholder;EndpointSuffix=core.windows.net";
    const LOCAL: &str = "DefaultEndpointsProtocol=http;AccountName=testaccount;AccountKey=placeholder;BlobEndpoint=http://127.0.0.1:10000/testaccount;";

    #[test]
    fn endpoint_checks_reject_credentials_and_require_loopback_for_plaintext() {
        assert!(!safe_account_url(None, true));
        assert!(safe_account_url(Some(ACCOUNT), false));
        for url in [
            "http://127.0.0.1:10000",
            "http://localhost:10000",
            "http://[::1]:10000",
            "http://127.0.0.1:10000/devstoreaccount1",
        ] {
            assert!(safe_account_url(Some(url), true), "{url}");
            assert!(!safe_account_url(Some(url), false));
        }
        for url in [
            "http://account.blob.core.windows.net",
            "ftp://127.0.0.1",
            "https://user@account.blob.core.windows.net",
            "https://user:password@account.blob.core.windows.net",
            "https://account.blob.core.windows.net/?sig=redacted&se=2030-01-01",
            "https://account.blob.core.windows.net/?",
            "https://account.blob.core.windows.net/#fragment",
            "https://account.blob.core.windows.net/container?sv=2021#frag",
            "account.blob.core.windows.net",
            "//account.blob.core.windows.net",
            "mailto:someone@example.com",
            "http://user:pass@127.0.0.1:10000",
        ] {
            for local in [true, false] {
                assert!(!safe_account_url(Some(url), local), "{url}");
            }
        }
    }

    fn options() -> ArchiveOptions<'static> {
        ArchiveOptions {
            container: "primary",
            connection_string: CONNECTION,
            ..Default::default()
        }
    }
    fn reject(settings: ArchiveOptions<'_>, reason: &str) {
        let Err(ExportError::Validation { message, .. }) =
            ArchiveSink::new(settings, Memory::default())
        else {
            panic!("expected invalid archive")
        };
        assert!(message.contains(reason), "{message}");
        assert!(!message.contains("password") && !message.contains("redacted"));
    }

    #[test]
    fn invalid_settings_fail_before_an_archive_can_be_used() -> Result<()> {
        reject(
            ArchiveOptions {
                container: "",
                ..options()
            },
            "container name is required",
        );
        reject(
            ArchiveOptions {
                container: "BAD",
                ..options()
            },
            "is not valid",
        );
        reject(
            ArchiveOptions {
                connection_string: "",
                ..options()
            },
            "exactly one of connection string or account URL is required",
        );
        reject(
            ArchiveOptions {
                account_url: ACCOUNT,
                ..options()
            },
            "exactly one of connection string or account URL is required",
        );
        reject(
            ArchiveOptions {
                connection_string: "",
                account_url: ACCOUNT,
                ..options()
            },
            "requires a token credential",
        );
        reject(
            ArchiveOptions {
                token_credential: true,
                ..options()
            },
            "cannot be combined",
        );
        reject(
            ArchiveOptions {
                allowed_containers: &["BAD"],
                ..options()
            },
            "allowed azure blob container name",
        );
        for url in [
            "http://account.blob.core.windows.net",
            "https://user:password@account.blob.core.windows.net",
            "https://account.blob.core.windows.net/?sig=redacted",
            "https://account.blob.core.windows.net/#fragment",
        ] {
            reject(
                ArchiveOptions {
                    connection_string: "",
                    account_url: url,
                    token_credential: true,
                    ..options()
                },
                "invalid Azure Blob account URL",
            );
        }
        reject(
            ArchiveOptions {
                connection_string: LOCAL,
                ..options()
            },
            "service URL is not allowed",
        );
        let local = ArchiveSink::new(
            ArchiveOptions {
                connection_string: LOCAL,
                allow_insecure_http: true,
                ..options()
            },
            Memory::default(),
        )?;
        assert_eq!(local.default_container(), "primary");
        let remote = ArchiveSink::new(options(), Memory::default())?;
        assert_eq!(remote.default_container(), "primary");
        Ok(())
    }

    #[derive(Default)]
    struct Memory {
        published: Vec<Published>,
    }
    struct Published {
        container: String,
        name: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    }
    struct Stage<'a> {
        store: &'a mut Memory,
        object: Published,
    }
    impl BlobStager for Memory {
        async fn create_container(&mut self, _: &BlobTarget) -> Result<(), ContainerError> {
            Ok(())
        }
        type Upload<'a> = Stage<'a>;
        async fn stage(
            &mut self,
            target: BlobTarget,
            headers: BTreeMap<String, String>,
        ) -> Result<Stage<'_>> {
            assert_eq!(
                target.account(),
                "https://testaccount.blob.core.windows.net"
            );
            Ok(Stage {
                store: self,
                object: Published {
                    container: target.container().into(),
                    name: target.name().into(),
                    headers,
                    body: Vec::new(),
                },
            })
        }
    }
    impl ExportUpload for Stage<'_> {
        async fn write(&mut self, bytes: &[u8]) -> Result<()> {
            self.object.body.extend_from_slice(bytes);
            Ok(())
        }
        async fn commit(self) -> Result<()> {
            self.store.published.push(self.object);
            Ok(())
        }
    }

    #[tokio::test]
    async fn only_authorized_containers_reach_staging_and_gzip_stays_opaque() -> Result<()> {
        for any in [false, true] {
            let mut sink = ArchiveSink::new(
                ArchiveOptions {
                    allow_any_container: any,
                    allowed_containers: &[" secondary "],
                    ..options()
                },
                Memory::default(),
            )?;
            for (container, name, allowed) in [
                ("primary", "prefix/object.jsonl.gz", true),
                ("secondary", "a", true),
                ("tertiary", "a", any),
                ("BAD", "a", false),
                ("", "a", false),
                ("primary", "/bad", false),
            ] {
                let object = archive_object(
                    container,
                    name,
                    "abc",
                    "exec",
                    "1.0",
                    durabletask::export_models::ExportFormatKind::JsonlGzip,
                );
                let result = sink.begin(object).await;
                if !allowed {
                    let Err(err) = result else {
                        panic!("blocked destination reached staging")
                    };
                    assert!(matches!(
                        err.downcast_ref::<ExportError>(),
                        Some(ExportError::Validation { .. })
                    ));
                    if container == "tertiary" {
                        assert!(err.to_string().contains("is not allowed by this worker"));
                    }
                    continue;
                }
                let mut upload = result?;
                upload.write(b"bo").await?;
                upload.write(b"dy").await?;
                upload.commit().await?;
            }
            let store = sink.into_inner();
            assert_eq!(store.published.len(), if any { 3 } else { 2 });
            let first = &store.published[0];
            assert_eq!(first.name, "prefix/object.jsonl.gz");
            assert_eq!(first.body.as_slice(), b"body");
            assert_eq!(first.headers["Content-Type"], "application/gzip");
            assert!(!first.headers.contains_key("Content-Encoding"));
            assert_eq!(first.headers["x-ms-meta-instanceIdBase64"], "YWJj");
            assert!(!first.headers.contains_key("x-ms-meta-instanceId"));
            assert_eq!(store.published[1].container, "secondary");
            if any {
                assert_eq!(store.published[2].container, "tertiary");
            }
        }
        Ok(())
    }

    use delivery::ContainerError;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Counts {
        creates: BTreeMap<String, usize>,
        outcomes: VecDeque<ContainerError>,
        waits: Vec<Duration>,
        stages: usize,
        committed: usize,
    }
    #[derive(Clone, Default)]
    struct Controlled {
        counts: Arc<Mutex<Counts>>,
        gate: Option<Arc<tokio::sync::Notify>>,
    }
    struct ControlledUpload {
        counts: Arc<Mutex<Counts>>,
        deleted: bool,
    }
    impl ExportUpload for ControlledUpload {
        async fn write(&mut self, _: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn commit(self) -> Result<()> {
            if self.deleted {
                return Err(ContainerError::NotFound.into());
            }
            self.counts.lock().unwrap().committed += 1;
            Ok(())
        }
    }
    impl BlobStager for Controlled {
        type Upload<'a> = ControlledUpload;
        async fn create_container(&mut self, target: &BlobTarget) -> Result<(), ContainerError> {
            let outcome = {
                let mut state = self.counts.lock().unwrap();
                *state.creates.entry(target.container().into()).or_default() += 1;
                state.outcomes.pop_front()
            };
            if let Some(gate) = self.gate.take() {
                gate.notified().await;
            }
            outcome.map_or(Ok(()), Err)
        }
        async fn wait_retry(&mut self, delay: Duration) {
            self.counts.lock().unwrap().waits.push(delay);
        }
        async fn stage(
            &mut self,
            target: BlobTarget,
            _: BTreeMap<String, String>,
        ) -> Result<ControlledUpload> {
            self.counts.lock().unwrap().stages += 1;
            Ok(ControlledUpload {
                counts: Arc::clone(&self.counts),
                deleted: target.name() == "deleted",
            })
        }
    }
    fn object(container: &str, name: &str) -> durabletask::export_client::storage::ExportObject {
        archive_object(
            container,
            name,
            "i",
            "e",
            "1.0",
            durabletask::export_models::ExportFormatKind::Json,
        )
    }
    async fn publish(mut sink: ArchiveSink<Controlled>, container: &str) -> Result<()> {
        let mut attempt = sink.begin(object(container, "item")).await?;
        attempt.write(b"body").await?;
        attempt.commit().await
    }

    #[tokio::test]
    async fn each_container_initializes_once_across_concurrent_sink_clones() -> Result<()> {
        let backend = Controlled::default();
        let sink = ArchiveSink::new(
            ArchiveOptions {
                allow_any_container: true,
                ..options()
            },
            backend.clone(),
        )?;
        let mut writers = tokio::task::JoinSet::new();
        for i in 0..16 {
            let container = if i % 2 == 0 { "primary" } else { "secondary" };
            writers.spawn(publish(sink.clone(), container));
        }
        while let Some(done) = writers.join_next().await {
            done??;
        }
        let state = backend.counts.lock().unwrap();
        assert_eq!(state.creates["primary"], 1);
        assert_eq!(state.creates["secondary"], 1);
        assert_eq!(state.committed, 16);
        Ok(())
    }

    #[tokio::test]
    async fn joined_writers_receive_the_same_failure_then_the_next_writer_retries() -> Result<()> {
        let gate = Arc::new(tokio::sync::Notify::new());
        let backend = Controlled {
            gate: Some(Arc::clone(&gate)),
            ..Default::default()
        };
        backend
            .counts
            .lock()
            .unwrap()
            .outcomes
            .push_back(ContainerError::Rejected("creation denied".into()));
        let sink = ArchiveSink::new(options(), backend.clone())?;
        // Poll every writer through authorization before releasing the creator.
        let mut pending: Vec<_> = (0..8)
            .map(|_| Box::pin(publish(sink.clone(), "primary")))
            .collect();
        std::future::poll_fn(|cx| {
            for task in &mut pending {
                assert!(task.as_mut().poll(cx).is_pending());
            }
            std::task::Poll::Ready(())
        })
        .await;
        gate.notify_one();
        for writer in pending {
            let error = writer.await.unwrap_err();
            assert!(
                matches!(error.downcast_ref::<ContainerError>(),Some(ContainerError::Rejected(msg)) if msg=="creation denied")
            );
        }
        assert_eq!(backend.counts.lock().unwrap().stages, 0);
        gate.notify_one();
        publish(sink, "primary").await?;
        let state = backend.counts.lock().unwrap();
        assert_eq!(state.creates["primary"], 2);
        assert_eq!(state.committed, 1);
        Ok(())
    }

    #[tokio::test]
    async fn delayed_upload_errors_do_not_retire_a_reinitialized_container() -> Result<()> {
        let backend = Controlled::default();
        let mut sink = ArchiveSink::new(options(), backend.clone())?;
        publish(sink.clone(), "primary").await?;
        let mut other = sink.clone();
        let stale = other.begin(object("primary", "deleted")).await?;
        let missing = sink.begin(object("primary", "deleted")).await?;
        assert!(missing.commit().await.unwrap_err().is::<ContainerError>());
        publish(sink.clone(), "primary").await?;
        assert!(stale.commit().await.unwrap_err().is::<ContainerError>());
        publish(sink, "primary").await?;
        let state = backend.counts.lock().unwrap();
        assert_eq!(state.creates["primary"], 2);
        assert_eq!(state.committed, 3);
        Ok(())
    }

    #[tokio::test]
    async fn already_existing_is_success_and_deletion_has_bounded_backoff() -> Result<()> {
        use ContainerError::{AlreadyExists, BeingDeleted};
        for (outcomes, waits, success) in [
            (vec![AlreadyExists], vec![], true),
            (vec![BeingDeleted; 2], vec![250, 500], true),
            (
                vec![BeingDeleted; 9],
                vec![250, 500, 1000, 2000, 4000, 8000, 8000, 8000],
                false,
            ),
        ] {
            let backend = Controlled::default();
            backend.counts.lock().unwrap().outcomes = outcomes.into();
            let sink = ArchiveSink::new(options(), backend.clone())?;
            assert_eq!(publish(sink, "primary").await.is_ok(), success);
            let state = backend.counts.lock().unwrap();
            assert_eq!(state.creates["primary"], waits.len() + 1);
            assert_eq!(
                state.waits,
                waits
                    .into_iter()
                    .map(Duration::from_millis)
                    .collect::<Vec<_>>()
            );
            assert_eq!(state.committed, usize::from(success));
        }
        Ok(())
    }
}
