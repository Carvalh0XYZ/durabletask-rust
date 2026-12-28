//! Schedule management through generated Durable Task messages and a scripted transport.

use anyhow::Result;
use durabletask::{
    EntityId,
    scheduled_models::{
        ScheduleCreationOptions, ScheduleQuery, ScheduleState, ScheduleStatus,
        ScheduleUpdateOptions,
    },
    schedules::{ScheduleBackend, ScheduleError, ScheduleWorker, ScheduledTaskClient},
    wire::{
        CreateInstanceRequest, EntityMetadata, OrchestrationState, OrchestrationStatus as Status,
        QueryEntitiesRequest, QueryEntitiesResponse, TaskFailureDetails,
    },
};
use prost_types::{Value as Property, value::Kind};
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};

#[derive(Default)]
struct Backend {
    starts: Vec<CreateInstanceRequest>,
    start_error: Option<anyhow::Error>,
    started_id: Option<String>,
    waits: Vec<(String, Duration)>,
    completions: VecDeque<Result<OrchestrationState>>,
    entity: Option<EntityMetadata>,
    reads: Vec<String>,
    queries: Vec<QueryEntitiesRequest>,
    pages: VecDeque<Result<QueryEntitiesResponse>>,
}

impl ScheduleBackend for Backend {
    async fn start_schedule_operation(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.starts.push(request);
        if let Some(error) = self.start_error.take() {
            return Err(error);
        }
        Ok(self
            .started_id
            .take()
            .unwrap_or_else(|| "operation-id".into()))
    }

    async fn wait_schedule_operation(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> Result<OrchestrationState> {
        self.waits.push((id.into(), timeout));
        self.completions.pop_front().unwrap_or_else(|| {
            Ok(OrchestrationState {
                orchestration_status: Status::Completed.into(),
                ..Default::default()
            })
        })
    }

    async fn read_schedule_entity(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.reads.push(id.to_string());
        Ok(self.entity.clone())
    }

    async fn query_schedule_entities(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        self.queries.push(request);
        self.pages.pop_front().expect("unexpected page requested")
    }
}

fn daily(seconds: f64) -> ScheduleCreationOptions {
    ScheduleCreationOptions::new("daily", "Backup", seconds).unwrap()
}

fn envelope(request: &CreateInstanceRequest) -> Value {
    serde_json::from_str(request.input.as_deref().unwrap()).unwrap()
}

fn assert_send<T: Send>(future: T) -> T {
    future
}

#[tokio::test]
async fn five_operations_target_the_unversioned_system_orchestrator_and_wait_once_each() {
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let mut handle = tasks.schedule("daily").unwrap();
    assert_eq!(handle.id(), "daily");
    assert_send(handle.create(daily(60.0))).await.unwrap();
    handle
        .update(ScheduleUpdateOptions {
            interval: Some(60.0.try_into().unwrap()),
            ..Default::default()
        })
        .await
        .unwrap();
    handle.pause().await.unwrap();
    handle.resume().await.unwrap();
    handle.delete().await.unwrap();

    let expected = [
        (
            "CreateSchedule",
            Some(json!({
                "ScheduleId":"daily", "OrchestrationName":"Backup", "Interval":"00:01:00",
                "StartImmediatelyIfLate":false
            })),
        ),
        ("UpdateSchedule", Some(json!({"Interval":"00:01:00"}))),
        ("PauseSchedule", None),
        ("ResumeSchedule", None),
        ("delete", None),
    ];
    assert_eq!(backend.starts.len(), expected.len());
    assert_eq!(
        backend.waits,
        vec![("operation-id".to_owned(), Duration::from_secs(60)); 5]
    );
    let mut ids = std::collections::HashSet::new();
    for (request, (operation, input)) in backend.starts.iter().zip(expected) {
        assert_eq!(request.name, "ExecuteScheduleOperationOrchestrator");
        assert_eq!(request.version.as_deref(), Some(""));
        assert!(uuid::Uuid::parse_str(&request.instance_id).is_ok());
        assert!(ids.insert(&request.instance_id));
        let body = envelope(request);
        assert_eq!(body["EntityId"], "@schedule@daily");
        assert_eq!(body["OperationName"], operation);
        assert_eq!(body.get("Input"), input.as_ref());
    }
}

#[tokio::test]
async fn create_returns_a_handle_and_writes_dotnet_options() {
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let handle = tasks.create(daily(300.0)).await.unwrap();
    assert_eq!(handle.id(), "daily");
    let body = envelope(&backend.starts[0]);
    assert_eq!(body["OperationName"], "CreateSchedule");
    assert_eq!(
        body["Input"],
        json!({
            "ScheduleId":"daily", "OrchestrationName":"Backup", "Interval":"00:05:00",
            "StartImmediatelyIfLate":false
        })
    );
    let state: ScheduleState = serde_json::from_value(json!({
        "ScheduleConfiguration":{
            "ScheduleId":"dotnet", "OrchestrationName":"Run",
            "Interval":"1.02:03:04.5000000", "StartImmediatelyIfLate":true
        }
    }))
    .unwrap();
    let desc = state.to_description();
    assert_eq!(desc.schedule_id, "dotnet");
    assert_eq!(desc.interval, Some(Duration::from_millis(93_784_500)));
}

#[tokio::test]
async fn go_input_encoder_applies_once_and_sparse_updates_keep_explicit_values() {
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend)
        .with_go_input_encoder(|value| Ok(format!("converter:{value}")));
    let mut create = daily(60.0);
    create.orchestration_input = Some(json!({"database":"main"}));
    let mut handle = tasks.create(create).await.unwrap();
    handle
        .update(ScheduleUpdateOptions {
            orchestration_input: Some(json!({"database":"replica"})),
            ..Default::default()
        })
        .await
        .unwrap();
    handle
        .update(ScheduleUpdateOptions::default())
        .await
        .unwrap();
    handle
        .update(ScheduleUpdateOptions {
            orchestration_name: Some(String::new()),
            start_immediately_if_late: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    for (request, expected) in backend.starts.iter().zip([
        r#"converter:{"database":"main"}"#,
        r#"converter:{"database":"replica"}"#,
    ]) {
        let input = &envelope(request)["Input"];
        assert_eq!(input["OrchestrationInput"], expected);
        assert!(input.get("TypedOrchestrationInput").is_none());
    }
    assert_eq!(envelope(&backend.starts[2])["Input"], json!({}));
    assert_eq!(
        envelope(&backend.starts[3])["Input"],
        json!({
            "OrchestrationName":"", "StartImmediatelyIfLate":false
        })
    );
}

#[tokio::test]
async fn python_mutations_send_native_json_and_preserve_operation_errors_and_timeouts() {
    let mut backend = Backend::default();
    backend
        .completions
        .push_back(Ok(failed("operation failed")));
    backend.completions.push_back(Err(
        tonic::Status::deadline_exceeded("operation timed out").into()
    ));
    let mut tasks = ScheduledTaskClient::new(&mut backend)
        .with_worker(ScheduleWorker::Python)
        .with_operation_timeout(Duration::from_secs(12));
    let mut handle = tasks.schedule("schedule-id").unwrap();
    let create = ScheduleCreationOptions::new("schedule-id", "orchestration", 60.0).unwrap();
    let error = handle.create(create).await.unwrap_err();
    assert!(error.to_string().contains("operation failed"));
    let error = handle.pause().await.unwrap_err();
    let timeout = error.downcast_ref::<tonic::Status>().unwrap();
    assert_eq!(timeout.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(timeout.message(), "operation timed out");
    handle
        .update(ScheduleUpdateOptions {
            orchestration_input: Some(json!({"count":2})),
            start_immediately_if_late: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    handle.resume().await.unwrap();
    handle.delete().await.unwrap();

    assert_eq!(
        backend.waits,
        vec![("operation-id".to_owned(), Duration::from_secs(12)); 5]
    );
    for (request, operation) in backend.starts.iter().zip([
        "create_schedule",
        "pause_schedule",
        "update_schedule",
        "resume_schedule",
        "delete",
    ]) {
        assert_eq!(request.name, "execute_schedule_operation_orchestrator");
        assert_eq!(request.version, None);
        let body = envelope(request);
        assert_eq!(body["entity_id"], "@schedule@schedule-id");
        assert_eq!(body["operation_name"], operation);
    }
    assert_eq!(
        envelope(&backend.starts[0])["input"],
        json!({
            "schedule_id":"schedule-id", "orchestration_name":"orchestration",
            "interval_seconds":60.0, "orchestration_input":null, "orchestration_instance_id":null,
            "start_at":null, "end_at":null, "start_immediately_if_late":false
        })
    );
    assert_eq!(
        envelope(&backend.starts[1]).get("input"),
        Some(&Value::Null)
    );
    assert_eq!(
        envelope(&backend.starts[2])["input"]["orchestration_input"],
        json!({"count":2})
    );
    assert_eq!(
        envelope(&backend.starts[2])["input"]["start_immediately_if_late"],
        false
    );
}

#[tokio::test]
async fn invalid_identity_and_input_fail_before_start_and_start_errors_never_wait() {
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    assert!(matches!(
        tasks
            .schedule("")
            .err()
            .unwrap()
            .downcast_ref::<ScheduleError>(),
        Some(ScheduleError::Validation(_))
    ));
    let other = ScheduleCreationOptions::new("other", "Backup", 60.0).unwrap();
    let error = tasks
        .schedule("daily")
        .unwrap()
        .create(other)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ScheduleError>(),
        Some(ScheduleError::Validation(_))
    ));
    let mut create = daily(60.0);
    create.orchestration_instance_id = Some("@reserved@key".into());
    assert!(tasks.create(create).await.is_err());
    let mut tasks = tasks.with_go_input_encoder(|_| anyhow::bail!("cannot encode input"));
    let mut create = daily(60.0);
    create.orchestration_input = Some(json!(7));
    assert!(tasks.create(create).await.is_err());
    assert!(
        tasks
            .with_worker(ScheduleWorker::Python)
            .schedule("a@b")
            .is_err()
    );
    assert!(backend.starts.is_empty());

    backend.start_error = Some(tonic::Status::unavailable("start failed").into());
    let error = ScheduledTaskClient::new(&mut backend)
        .schedule("daily")
        .unwrap()
        .pause()
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    backend.started_id = Some(String::new());
    assert!(
        ScheduledTaskClient::new(&mut backend)
            .schedule("daily")
            .unwrap()
            .resume()
            .await
            .is_err()
    );
    assert_eq!(backend.starts.len(), 2);
    assert!(backend.waits.is_empty());
}

fn failed(message: &str) -> OrchestrationState {
    OrchestrationState {
        orchestration_status: Status::Failed.into(),
        failure_details: Some(TaskFailureDetails {
            error_message: message.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn transition() -> OrchestrationState {
    let mut state = failed("");
    let details = state.failure_details.as_mut().unwrap();
    details.error_type = "ScheduleInvalidTransitionException".into();
    for (key, value) in [
        ("scheduleId", Kind::StringValue("daily".into())),
        ("from", Kind::NumberValue(2.0)),
        ("to", Kind::NumberValue(2.0)),
        ("operation", Kind::StringValue("PauseSchedule".into())),
    ] {
        details
            .properties
            .insert(key.into(), Property { kind: Some(value) });
    }
    state
}

#[tokio::test]
async fn each_mutation_surfaces_qualified_nested_and_generic_failures() {
    let mut qualified = failed("");
    qualified.failure_details.as_mut().unwrap().error_type =
        "Microsoft.DurableTask.ScheduledTasks.ScheduleInvalidTransitionException".into();
    let mut nested = failed("");
    let details = nested.failure_details.as_mut().unwrap();
    details.error_type = "EntityOperationFailed".into();
    details.inner_failure = Some(Box::new(TaskFailureDetails {
        error_type: "ScheduleClientValidationException".into(),
        properties: [(
            "message".into(),
            Property {
                kind: Some(Kind::StringValue("interval must be positive".into())),
            },
        )]
        .into(),
        ..Default::default()
    }));
    let terminated = OrchestrationState {
        orchestration_status: Status::Terminated.into(),
        ..Default::default()
    };
    for (case, state) in [
        ("transition", transition()),
        ("qualified", qualified),
        ("nested", nested),
        ("generic", failed("boom")),
        ("terminated", terminated),
    ] {
        let mut backend = Backend::default();
        backend
            .completions
            .extend((0..4).map(|_| Ok(state.clone())));
        let mut tasks = ScheduledTaskClient::new(&mut backend);
        let mut handle = tasks.schedule("daily").unwrap();
        for result in [
            handle.pause().await,
            handle.resume().await,
            handle.delete().await,
            handle.update(ScheduleUpdateOptions::default()).await,
        ] {
            let error = result.unwrap_err().downcast::<ScheduleError>().unwrap();
            match (case, error) {
                (
                    "transition",
                    ScheduleError::InvalidTransition {
                        schedule_id,
                        from,
                        to,
                        operation,
                    },
                ) => {
                    assert_eq!(schedule_id, "daily");
                    assert_eq!(from, ScheduleStatus::Paused);
                    assert_eq!(to, ScheduleStatus::Paused);
                    assert_eq!(operation, "PauseSchedule");
                }
                ("qualified", ScheduleError::InvalidTransition { .. }) => {}
                ("nested", ScheduleError::Validation(message)) => {
                    assert_eq!(message, "interval must be positive")
                }
                (
                    "generic",
                    ScheduleError::Operation {
                        failure_details, ..
                    },
                ) => {
                    assert_eq!(failure_details.unwrap().error_message, "boom");
                }
                (
                    "terminated",
                    ScheduleError::Operation {
                        runtime_status,
                        failure_details,
                        ..
                    },
                ) => {
                    assert_eq!(runtime_status, i32::from(Status::Terminated));
                    assert!(failure_details.is_none());
                }
                other => panic!("unexpected schedule failure {other:?}"),
            }
        }
    }
}

#[tokio::test]
async fn operation_errors_keep_their_domain_identity_and_original_details() {
    let mut state = transition();
    let properties = &mut state.failure_details.as_mut().unwrap().properties;
    properties.insert(
        "scheduleId".into(),
        Property {
            kind: Some(Kind::StringValue("id".into())),
        },
    );
    properties.insert(
        "from".into(),
        Property {
            kind: Some(Kind::NumberValue(1.0)),
        },
    );
    let mut backend = Backend::default();
    backend.completions.push_back(Ok(state));
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let error = tasks.schedule("daily").unwrap().pause().await.unwrap_err();
    assert!(error.is::<ScheduleError>());
    assert!(matches!(error.downcast_ref::<ScheduleError>(),
        Some(ScheduleError::InvalidTransition { schedule_id, from: ScheduleStatus::Active,
            to: ScheduleStatus::Paused, .. }) if schedule_id == "id"));
    let missing = tasks
        .schedule("missing")
        .unwrap()
        .describe()
        .await
        .unwrap_err();
    assert!(missing.is::<ScheduleError>());
    assert!(matches!(missing.downcast_ref::<ScheduleError>(),
        Some(ScheduleError::NotFound(id)) if id == "missing"));

    assert!(matches!(
        ScheduleError::from_failure("daily", "PauseSchedule", transition()),
        ScheduleError::InvalidTransition {
            from: ScheduleStatus::Paused,
            ..
        }
    ));
    let error = ScheduleError::from_failure("daily", "Run", failed("failed"));
    assert!(
        matches!(error, ScheduleError::Operation { failure_details: Some(details), .. }
        if details.error_message == "failed")
    );
}

fn entity(id: &str, status: i32, created: &str) -> EntityMetadata {
    EntityMetadata {
        instance_id: format!("@schedule@{id}"),
        serialized_state: Some(
            json!({
                "Status":status,
                "ExecutionToken":uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, id.as_bytes()).simple().to_string(),
                "ScheduleCreatedAt":created,
                "ScheduleLastModifiedAt":"2026-08-01T00:00:00Z",
                "ScheduleConfiguration":{
                    "ScheduleId":id, "OrchestrationName":"Backup", "Interval":"00:05:00"
                }
            })
            .to_string(),
        ),
        ..Default::default()
    }
}

#[tokio::test]
async fn missing_schedule_is_optional_for_get_and_typed_for_describe() {
    let mut backend = Backend::default();
    assert!(
        ScheduledTaskClient::new(&mut backend)
            .get("missing")
            .await
            .unwrap()
            .is_none()
    );
    for metadata in [
        None,
        Some(EntityMetadata {
            instance_id: "@schedule@daily".into(),
            ..Default::default()
        }),
        Some(EntityMetadata {
            instance_id: "@schedule@daily".into(),
            serialized_state: Some(String::new()),
            ..Default::default()
        }),
    ] {
        backend.entity = metadata;
        let mut tasks = ScheduledTaskClient::new(&mut backend);
        let error = tasks
            .schedule("daily")
            .unwrap()
            .describe()
            .await
            .unwrap_err();
        assert!(matches!(error.downcast_ref::<ScheduleError>(),
            Some(ScheduleError::NotFound(id)) if id == "daily"));
        assert!(tasks.get("daily").await.unwrap().is_none());
    }
    assert_eq!(backend.reads[0], "@schedule@missing");
    assert_eq!(&backend.reads[1..], &["@schedule@daily"; 6]);
}

#[tokio::test]
async fn describe_and_get_decode_dashboard_state_and_reject_bad_json() {
    let mut backend = Backend {
        entity: Some(entity("daily", 1, "2026-08-01T00:00:00Z")),
        ..Default::default()
    };
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let description = tasks.schedule("daily").unwrap().describe().await.unwrap();
    let got = tasks.get("daily").await.unwrap().unwrap();
    assert_eq!(description, got);
    let desc = got.to_description();
    assert_eq!(desc.schedule_id, "daily");
    assert_eq!(desc.status, ScheduleStatus::Active);
    assert_eq!(desc.orchestration_name, Some("Backup"));
    assert_eq!(desc.interval, Some(Duration::from_secs(300)));
    backend.entity.as_mut().unwrap().serialized_state = Some("{".into());
    let error = ScheduledTaskClient::new(&mut backend)
        .get("daily")
        .await
        .unwrap_err();
    assert!(error.is::<serde_json::Error>());
}

fn page(entities: Vec<EntityMetadata>, next: Option<&str>) -> QueryEntitiesResponse {
    QueryEntitiesResponse {
        entities,
        continuation_token: next.map(str::to_owned),
    }
}

fn ids(states: &[ScheduleState]) -> Vec<&str> {
    states
        .iter()
        .map(|s| s.to_description().schedule_id)
        .collect()
}

#[tokio::test]
async fn list_requests_state_and_applies_exclusive_created_and_status_filters() {
    let entities = vec![
        entity("alpha", 1, "2026-08-27T12:00:00Z"),
        entity("beta", 2, "2026-08-27T13:00:00Z"),
        EntityMetadata {
            instance_id: "@schedule@gamma".into(),
            ..Default::default()
        },
    ];
    let status = ScheduleQuery {
        status: Some(ScheduleStatus::Active),
        ..Default::default()
    };
    let from = ScheduleQuery::new(Some("2026-08-27T12:00:00Z".parse().unwrap()), None);
    let to = ScheduleQuery::new(None, Some("2026-08-27T13:00:00Z".parse().unwrap()));
    for (query, expected) in [
        (ScheduleQuery::default(), vec!["alpha", "beta"]),
        (status, vec!["alpha"]),
        (from, vec!["beta"]),
        (to, vec!["alpha"]),
    ] {
        let mut backend = Backend::default();
        backend
            .pages
            .push_back(Ok(page(entities.clone(), Some("next"))));
        let result = ScheduledTaskClient::new(&mut backend)
            .list(&query, None)
            .await
            .unwrap();
        assert_eq!(ids(&result.schedules), expected);
        assert_eq!(result.continuation_token.as_deref(), Some("next"));
        let sent = backend.queries[0].query.as_ref().unwrap();
        assert_eq!(sent.instance_id_starts_with.as_deref(), Some("@schedule@"));
        assert!(sent.include_state);
        assert!(!sent.include_transient);
        assert_eq!(sent.page_size, Some(100));
        assert!(sent.last_modified_from.is_none() && sent.last_modified_to.is_none());
    }
    let query = ScheduleQuery {
        page_size: Some(1001),
        ..Default::default()
    };
    let mut backend = Backend::default();
    let error = ScheduledTaskClient::new(&mut backend)
        .list(&query, None)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ScheduleError>(),
        Some(ScheduleError::Validation(_))
    ));
    assert!(backend.queries.is_empty());
}

#[test]
fn naive_and_offset_bounds_compare_creation_instants_exclusively() {
    let mut state: ScheduleState = serde_json::from_value(json!({
        "Status":1, "ScheduleCreatedAt":"2026-01-15T00:00:00Z",
        "ScheduleConfiguration":{"ScheduleId":"s1", "OrchestrationName":"orch", "Interval":"00:00:05"}
    })).unwrap();
    let start = "2026-01-01T00:00:00Z".parse().unwrap();
    let end = "2026-02-01T00:00:00Z".parse().unwrap();
    let naive = "2026-01-01T00:00:00".parse().unwrap();
    assert!(ScheduleQuery::new(Some(naive), None).matches_filter(&state));
    assert!(ScheduleQuery::new(Some(start), Some(end)).matches_filter(&state));
    state.schedule_created_at = Some(start);
    assert!(!ScheduleQuery::new(Some(start), None).matches_filter(&state));
    assert!(!ScheduleQuery::new(None, Some(start)).matches_filter(&state));
    for (status, expected) in [
        (ScheduleStatus::Active, true),
        (ScheduleStatus::Paused, false),
    ] {
        let query = ScheduleQuery {
            status: Some(status),
            ..Default::default()
        };
        assert_eq!(query.matches_filter(&state), expected);
    }
    state.schedule_created_at = Some("2026-03-01T00:00:00Z".parse().unwrap());
    assert!(!ScheduleQuery::new(None, Some(end)).matches_filter(&state));
    state.schedule_created_at = Some(naive);
    let same = "2026-01-01T02:00:00+02:00".parse().unwrap();
    assert!(!ScheduleQuery::new(None, Some(same)).matches_filter(&state));
    state.schedule_created_at = None;
    assert!(!ScheduleQuery::new(None, Some(end)).matches_filter(&state));
    assert!(ScheduleQuery::default().matches_filter(&state));
}

#[tokio::test]
async fn list_all_follows_filtered_pages_and_preserves_opaque_tokens() {
    let mut backend = Backend::default();
    let query = ScheduleQuery {
        status: Some(ScheduleStatus::Active),
        schedule_id_prefix: Some("Job-".into()),
        page_size: Some(2),
        ..Default::default()
    };
    let created = "2026-08-27T12:00:00Z";
    backend.pages.extend([
        Ok(page(
            vec![
                entity("Job-first", 2, created),
                EntityMetadata {
                    instance_id: "@schedule@Job-empty".into(),
                    serialized_state: Some("{}".into()),
                    ..Default::default()
                },
            ],
            Some("opaque/1+="),
        )),
        Ok(page(vec![], Some("opaque/2+="))),
        Ok(page(
            vec![entity("Job-A", 1, created), entity("Job-B", 1, created)],
            Some("0"),
        )),
    ]);
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let states = assert_send(tasks.list_all(&query)).await.unwrap();
    assert_eq!(ids(&states), ["Job-A", "Job-B"]);
    assert_eq!(backend.queries.len(), 3);
    for (request, token) in
        backend
            .queries
            .iter()
            .zip([None, Some("opaque/1+="), Some("opaque/2+=")])
    {
        let sent = request.query.as_ref().unwrap();
        assert_eq!(
            sent.instance_id_starts_with.as_deref(),
            Some("@schedule@Job-")
        );
        assert_eq!(sent.page_size, Some(2));
        assert_eq!(sent.continuation_token.as_deref(), token);
    }
}

#[tokio::test]
async fn list_stops_cycles_and_rejects_page_errors_and_corrupt_state() {
    let mut backend = Backend::default();
    let query = ScheduleQuery {
        page_size: Some(0),
        ..Default::default()
    };
    for token in ["A", "B", "A"] {
        backend.pages.push_back(Ok(page(vec![], Some(token))));
    }
    let states = ScheduledTaskClient::new(&mut backend)
        .list_all(&query)
        .await
        .unwrap();
    assert!(states.is_empty());
    assert_eq!(backend.queries.len(), 3);
    assert_eq!(
        backend.queries[0].query.as_ref().unwrap().page_size,
        Some(100)
    );

    backend.pages.push_back(Ok(page(vec![], Some("cursor"))));
    backend
        .pages
        .push_back(Err(tonic::Status::unavailable("page failed").into()));
    let error = ScheduledTaskClient::new(&mut backend)
        .list_all(&query)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    backend.pages.push_back(Ok(page(
        vec![EntityMetadata {
            instance_id: "@schedule@broken".into(),
            serialized_state: Some("invalid".into()),
            ..Default::default()
        }],
        None,
    )));
    let error = ScheduledTaskClient::new(&mut backend)
        .list(&query, None)
        .await
        .unwrap_err();
    assert!(error.is::<serde_json::Error>());
}

#[path = "schedules/timing.rs"]
mod timing;

use durabletask::{
    entity_dispatch::EntityRegistry,
    schedules::register_schedule_entity,
    wire::{
        EntityBatchRequest, EntityBatchResult, OperationRequest,
        operation_action::OperationActionType as Act, operation_result::ResultType as Outcome,
    },
};

fn dispatch(state: &Value, op: &str, input: Value, ok: bool) -> EntityBatchResult {
    let mut registry = EntityRegistry::default();
    register_schedule_entity(&mut registry, "v1").unwrap();
    let batch = registry
        .execute(
            EntityBatchRequest {
                instance_id: "@schedule@daily".into(),
                entity_state: (!state.is_null()).then(|| state.to_string()),
                operations: vec![OperationRequest {
                    operation: op.into(),
                    input: (!input.is_null()).then(|| input.to_string()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            "delivery".into(),
        )
        .unwrap();
    if ok {
        assert!(
            matches!(batch.results[0].result_type, Some(Outcome::Success(_))),
            "{:?}",
            batch.results
        );
    } else {
        let Some(Outcome::Failure(f)) = &batch.results[0].result_type else {
            panic!("expected failure")
        };
        if op == "NotAnOperation" {
            assert!(
                f.failure_details
                    .as_ref()
                    .unwrap()
                    .error_message
                    .contains(op)
            );
        }
        assert!(batch.actions.is_empty());
        assert_eq!(checkpoint(&batch), *state);
    }
    batch
}

fn checkpoint(batch: &EntityBatchResult) -> Value {
    batch
        .entity_state
        .as_deref()
        .map(|s| serde_json::from_str(s).unwrap())
        .unwrap_or_default()
}

fn run_signal(batch: &EntityBatchResult) -> &durabletask::wire::SendSignalAction {
    let Some(Act::SendSignal(signal)) = &batch.actions.last().unwrap().operation_action_type else {
        panic!("missing signal")
    };
    assert_eq!(signal.instance_id, "@schedule@daily");
    assert_eq!(signal.name, "RunSchedule");
    assert_eq!(
        signal.input.as_deref(),
        Some(checkpoint(batch)["ExecutionToken"].to_string().as_str())
    );
    signal
}

fn create_entity(extra: Value) -> Value {
    let mut options = json!({"ScheduleId":"daily","OrchestrationName":"Backup","Interval":"01:00:00","OrchestrationInput":r#"{"database":"main"}"#});
    options
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let created = dispatch(&Value::Null, "createschedule", options, true);
    assert_eq!(created.actions.len(), 1);
    assert!(run_signal(&created).scheduled_time.is_none());
    let state = checkpoint(&created);
    assert_eq!(state["Status"], 1);
    assert_eq!(state["ScheduleConfiguration"]["Interval"], "01:00:00");
    state
}

#[test]
fn recurring_deadlines_and_retirement() {
    let past = "2000-01-01T00:00:00Z";
    let future = "9000-01-01T00:00:00Z";
    for (start, end, immediate, starts, retires) in [
        (Some(future), None, false, false, false),
        (Some(future), None, true, false, false),
        (Some(past), None, true, true, false),
        (Some(past), None, false, false, false),
        (None, None, true, true, false),
        (None, None, false, false, false),
        (None, Some(past), true, false, true),
        (None, Some(past), false, false, true),
        (None, Some(future), true, true, false),
        (
            None,
            Some("9999-12-31T23:59:59.9999999Z"),
            true,
            true,
            false,
        ),
    ] {
        let before =
            create_entity(json!({"StartAt":start,"EndAt":end,"StartImmediatelyIfLate":immediate}));
        let batch = dispatch(
            &before,
            "RunSchedule",
            before["ExecutionToken"].clone(),
            true,
        );
        let after = checkpoint(&batch);
        assert_eq!(batch.actions.len(), 1 + usize::from(starts));
        assert_eq!(!after["LastRunAt"].is_null(), starts);
        if retires {
            let Some(Act::SendSignal(delete)) = &batch.actions[0].operation_action_type else {
                panic!()
            };
            assert_eq!(delete.name, "delete");
            assert!(after["NextRunAt"].is_null());
            assert!(
                dispatch(
                    &after,
                    "delete",
                    serde_json::from_str(delete.input.as_ref().unwrap()).unwrap(),
                    true
                )
                .entity_state
                .is_none()
            );
            continue;
        }
        let next = run_signal(&batch).scheduled_time.unwrap();
        let at = after["NextRunAt"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        assert_eq!(
            (next.seconds, next.nanos),
            (at.timestamp(), at.timestamp_subsec_nanos() as i32)
        );
        assert!(
            at > after["ScheduleCreatedAt"]
                .as_str()
                .unwrap()
                .parse::<chrono::DateTime<chrono::Utc>>()
                .unwrap()
        );
        if start == Some(future) {
            assert_eq!(after["NextRunAt"], future);
        }
        if starts {
            assert!(
                at > after["LastRunAt"]
                    .as_str()
                    .unwrap()
                    .parse::<chrono::DateTime<chrono::Utc>>()
                    .unwrap()
            );
            let Some(Act::StartNewOrchestration(action)) = &batch.actions[0].operation_action_type
            else {
                panic!()
            };
            assert_eq!(action.input.as_deref(), Some(r#"{"database":"main"}"#));
            assert_eq!(action.version.as_deref(), Some("v1"));
            assert!(action.instance_id.ends_with("+00:00"));
            let stale = dispatch(&after, "RunSchedule", json!("not-current"), true);
            assert!(stale.actions.is_empty());
            assert_eq!(checkpoint(&stale), after);
        }
    }
}

#[test]
fn recurring_overdue_run_uses_saved_identity_and_skips_missed_intervals() {
    for id in ["", "fixed-instance"] {
        let mut before =
            create_entity(json!({"OrchestrationInstanceId":id,"OrchestrationVersion":"v2"}));
        before["NextRunAt"] = json!("2001-02-03T04:05:06.123456789Z");
        let batch = dispatch(
            &before,
            "RunSchedule",
            before["ExecutionToken"].clone(),
            true,
        );
        assert_eq!(batch.actions.len(), 2);
        let Some(Act::StartNewOrchestration(action)) = &batch.actions[0].operation_action_type
        else {
            panic!()
        };
        assert_eq!(
            action.instance_id,
            if id.is_empty() {
                "daily-2001-02-03T04:05:06.1234567+00:00"
            } else {
                id
            }
        );
        assert_eq!(action.version.as_deref(), Some("v2"));
        let after = checkpoint(&batch);
        assert_eq!(after["LastRunAt"], before["NextRunAt"]);
        let duplicate = dispatch(
            &after,
            "RunSchedule",
            before["ExecutionToken"].clone(),
            true,
        );
        assert_eq!(duplicate.actions.len(), 1);
        assert_eq!(
            run_signal(&duplicate).scheduled_time,
            run_signal(&batch).scheduled_time
        );
    }
}

#[test]
fn recurring_pause_resume_recreate_and_stale_delete() {
    let at = "9000-01-01T00:00:00Z";
    let before = create_entity(json!({"StartAt":at,"EndAt":at}));
    assert_eq!(before["ScheduleConfiguration"]["StartAt"], at);
    assert_eq!(before["ScheduleConfiguration"]["EndAt"], at);
    let paused = dispatch(&before, "PauseSchedule", Value::Null, true);
    assert!(paused.actions.is_empty());
    let state = checkpoint(&paused);
    assert_eq!(state["Status"], 2);
    assert!(state["NextRunAt"].is_null());
    assert_ne!(state["ExecutionToken"], before["ExecutionToken"]);
    let resumed = dispatch(&state, "ResumeSchedule", Value::Null, true);
    assert_eq!(resumed.actions.len(), 1);
    run_signal(&resumed);
    assert_eq!(checkpoint(&resumed)["Status"], 1);
    assert_eq!(
        checkpoint(&resumed)["ExecutionToken"],
        state["ExecutionToken"]
    );
    for old in [&state, &before] {
        let new = checkpoint(&dispatch(
            old,
            "CreateSchedule",
            json!({"ScheduleId":"daily","OrchestrationName":"Backup","Interval":"00:05:00"}),
            true,
        ));
        assert_eq!(new["Status"], 1);
        assert_eq!(new["ScheduleCreatedAt"], before["ScheduleCreatedAt"]);
        assert!(new["ScheduleConfiguration"]["EndAt"].is_null() && new["NextRunAt"].is_null());
        assert_ne!(new["ExecutionToken"], old["ExecutionToken"]);
        assert_eq!(
            checkpoint(&dispatch(
                &new,
                "delete",
                old["ExecutionToken"].clone(),
                true
            )),
            new
        );
        assert!(
            dispatch(&new, "delete", Value::Null, true)
                .entity_state
                .is_none()
        );
    }
    for deleted in [Value::Null, json!({"Status":0})] {
        assert!(
            dispatch(&deleted, "RunSchedule", json!("stale"), true)
                .entity_state
                .is_none()
        );
    }
}

#[test]
fn recurring_update_supersedes_queued_runs() {
    let mut before = create_entity(json!({"StartImmediatelyIfLate":true}));
    before["ExecutionToken"] = json!("previous");
    let updated = checkpoint(&dispatch(
        &before,
        "UpdateSchedule",
        json!({"Interval":"00:06:00"}),
        true,
    ));
    assert_ne!(updated["ExecutionToken"], before["ExecutionToken"]);
    for token in ["", "   ", "previous", "PREVIOUS"] {
        let stale = dispatch(&updated, "RunSchedule", json!(token), true);
        assert!(stale.actions.is_empty());
        assert_eq!(checkpoint(&stale), updated);
    }
    let mut seeded = updated.clone();
    seeded["ExecutionToken"] = json!("current");
    assert!(
        dispatch(&seeded, "RunSchedule", json!("CURRENT"), true)
            .actions
            .is_empty()
    );
    let current = dispatch(
        &updated,
        "RunSchedule",
        updated["ExecutionToken"].clone(),
        true,
    );
    assert!(matches!(
        current.actions[0].operation_action_type,
        Some(Act::StartNewOrchestration(_))
    ));
    assert!(!checkpoint(&current)["LastRunAt"].is_null());
}

#[test]
fn recurring_patch_invariants_and_rollback() {
    let mut before = create_entity(json!({}));
    before["LastRunAt"] = json!("2000-01-01T00:00:00Z");
    before["NextRunAt"] = json!("2030-01-01T00:00:00Z");
    for status in [1, 2] {
        before["Status"] = json!(status);
        for patch in [
            json!({}),
            json!({"Interval":"01:00:00","OrchestrationName":"Backup"}),
            json!({"OrchestrationName":"","OrchestrationVersion":"","OrchestrationInstanceId":"","OrchestrationInput":""}),
            json!({"StartImmediatelyIfLate":false,"EndAt":"0001-01-01T00:00:00Z"}),
        ] {
            let result = dispatch(&before, "UpdateSchedule", patch, true);
            assert!(result.actions.is_empty());
            assert_eq!(checkpoint(&result), before);
        }
        for (patch, reset) in [
            (json!({"Interval":"00:06:00"}), true),
            (json!({"StartAt":"2029-01-01T00:00:00Z"}), true),
            (json!({"StartImmediatelyIfLate":true}), true),
            (json!({"EndAt":"2031-01-01T00:00:00Z"}), false),
            (json!({"OrchestrationName":"Restore"}), false),
        ] {
            let batch = dispatch(&before, "UpdateSchedule", patch, true);
            let after = checkpoint(&batch);
            assert_ne!(after["ExecutionToken"], before["ExecutionToken"]);
            assert!(
                after["ScheduleLastModifiedAt"]
                    .as_str()
                    .unwrap()
                    .parse::<chrono::DateTime<chrono::Utc>>()
                    .unwrap()
                    >= before["ScheduleLastModifiedAt"]
                        .as_str()
                        .unwrap()
                        .parse::<chrono::DateTime<chrono::Utc>>()
                        .unwrap()
            );
            if reset {
                assert!(after["NextRunAt"].is_null());
            } else {
                assert_eq!(after["NextRunAt"], before["NextRunAt"]);
            }
            assert_eq!(batch.actions.len(), usize::from(status == 1));
            if status == 1 {
                run_signal(&batch);
            }
        }
    }
    let long = "i".repeat(1000);
    assert_eq!(
        checkpoint(&dispatch(
            &before,
            "UpdateSchedule",
            json!({"OrchestrationInstanceId":long}),
            true
        ))["ScheduleConfiguration"]["OrchestrationInstanceId"],
        long
    );
    for patch in [
        json!({"Interval":"00:00:00.5"}),
        json!({"OrchestrationInstanceId":"@bad@id"}),
        json!({"RetryPolicy":{}}),
        json!({"TypedOrchestrationInput":{"a":"b"}}),
    ] {
        dispatch(&before, "UpdateSchedule", patch, false);
    }
    dispatch(&before, "NotAnOperation", Value::Null, false);
    dispatch(&before, "PauseSchedule", Value::Null, false);
    dispatch(
        &before,
        "RunSchedule",
        before["ExecutionToken"].clone(),
        false,
    );
}

use durabletask::{
    replay_turn,
    schedules::ScheduleOperation,
    wire::{
        self, history_event::EventType as History,
        orchestrator_action::OrchestratorActionType as Decision,
        send_entity_message_action::EntityMessageType as Message,
    },
};

fn record(id: i32, event: History) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_id: id,
        timestamp: Some(prost_types::Timestamp {
            seconds: 1700000000,
            nanos: 123456700,
        }),
        event_type: Some(event),
    }
}
fn mutation(input: Value) -> wire::OrchestratorRequest {
    wire::OrchestratorRequest {
        instance_id: "operation".into(),
        execution_id: Some("execution".into()),
        entity_parameters: Some(wire::OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        new_events: vec![
            record(-1, History::OrchestratorStarted(Default::default())),
            record(
                -1,
                History::ExecutionStarted(wire::ExecutionStartedEvent {
                    name: "ExecuteScheduleOperationOrchestrator".into(),
                    input: Some(input.to_string()),
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}
fn decision(request: wire::OrchestratorRequest) -> Decision {
    let response = replay_turn(&ScheduleOperation, request).unwrap();
    assert_eq!(response.actions.len(), 1);
    response
        .actions
        .into_iter()
        .next()
        .unwrap()
        .orchestrator_action_type
        .unwrap()
}

#[test]
fn schedule_operation_replays_once_and_correlates_results() {
    for input in [None, Some(json!({"Interval":"00:10:00"}))] {
        let mut body =
            json!({"EntityId":"@schedule@test-schedule","OperationName":"UpdateSchedule"});
        if let Some(v) = &input {
            body["Input"] = v.clone();
        }
        let mut req = mutation(body);
        let Decision::SendEntityMessage(send) = decision(req.clone()) else {
            panic!()
        };
        let Some(Message::EntityOperationCalled(mut call)) = send.entity_message_type else {
            panic!()
        };
        assert_eq!(call.operation, "UpdateSchedule");
        assert_eq!(
            call.target_instance_id.as_deref(),
            Some("@schedule@test-schedule")
        );
        assert_eq!(call.input, input.map(|v| v.to_string()));
        assert_eq!(call.parent_instance_id.as_deref(), Some("operation"));
        assert_eq!(call.parent_execution_id.as_deref(), Some("execution"));
        let id = call.request_id.clone();
        call.parent_instance_id = None;
        call.parent_execution_id = None;
        req.past_events = std::mem::take(&mut req.new_events);
        req.past_events
            .push(record(0, History::EntityOperationCalled(call)));
        assert!(
            replay_turn(&ScheduleOperation, req.clone())
                .unwrap()
                .actions
                .is_empty()
        );
        req.new_events
            .push(record(-1, History::OrchestratorStarted(Default::default())));
        let mut replied = req.clone();
        replied.new_events.push(record(
            -1,
            History::EntityOperationCompleted(wire::EntityOperationCompletedEvent {
                request_id: id.clone(),
                output: Some(r#"{"Status":2}"#.into()),
            }),
        ));
        let Decision::CompleteOrchestration(end) = decision(replied.clone()) else {
            panic!()
        };
        assert_eq!(end.orchestration_status, i32::from(Status::Completed));
        assert_eq!(end.result.as_deref(), Some(r#"{"Status":2}"#));
        // Go and Python find the call by ID and kind. Go also compares the request ID.
        let drift = |change: &dyn Fn(&mut wire::EntityOperationCalledEvent)| {
            let mut request = replied.clone();
            let Some(History::EntityOperationCalled(marker)) =
                &mut request.past_events[2].event_type
            else {
                panic!()
            };
            change(marker);
            request
        };
        assert_eq!(
            decision(drift(&|marker| marker.operation = "delete".into())),
            Decision::CompleteOrchestration(end)
        );
        let another = drift(&|marker| marker.request_id = "another".into());
        assert!(replay_turn(&ScheduleOperation, another).is_err());
        let mut timer = replied.clone();
        timer.past_events[2].event_type = Some(History::TimerCreated(Default::default()));
        assert!(replay_turn(&ScheduleOperation, timer).is_err());
        let Some(History::EntityOperationCompleted(result)) = &mut replied.new_events[1].event_type
        else {
            panic!()
        };
        result.request_id = "wrong".into();
        assert!(replay_turn(&ScheduleOperation, replied).is_err());
        let details = TaskFailureDetails {
            error_type: "ScheduleInvalidTransitionException".into(),
            error_message: "cannot pause a paused schedule".into(),
            properties: [(
                "scheduleId".into(),
                Property {
                    kind: Some(Kind::StringValue("test-schedule".into())),
                },
            )]
            .into(),
            ..Default::default()
        };
        req.new_events.push(record(
            -1,
            History::EntityOperationFailed(wire::EntityOperationFailedEvent {
                request_id: id,
                failure_details: Some(details.clone()),
            }),
        ));
        let Decision::CompleteOrchestration(end) = decision(req) else {
            panic!()
        };
        assert_eq!(end.orchestration_status, i32::from(Status::Failed));
        assert_eq!(end.failure_details, Some(details));
    }
}

#[test]
fn schedule_operation_validates_before_sending() {
    for body in [
        json!({"EntityId":"@schedule@daily"}),
        json!({"EntityId":"@other@daily","OperationName":"delete"}),
        json!({"EntityId":"@schedule@","OperationName":"delete"}),
    ] {
        let Decision::CompleteOrchestration(end) = decision(mutation(body)) else {
            panic!()
        };
        assert_eq!(end.orchestration_status, i32::from(Status::Failed));
        assert_eq!(
            end.failure_details.unwrap().error_type,
            "ScheduleClientValidationException"
        );
    }
    let mut req = mutation(json!({"EntityId":"@schedule@daily","OperationName":"delete"}));
    let Some(History::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
        panic!()
    };
    start.version = Some("1".into());
    assert!(replay_turn(&ScheduleOperation, req).is_err());
}

#[test]
fn schedule_operation_transition_identity() {
    for (from, to, op, input) in [
        (0, 0, "UpdateSchedule", json!({"Interval":"00:01:00"})),
        (2, 2, "PauseSchedule", Value::Null),
        (1, 1, "ResumeSchedule", Value::Null),
        (2, 1, "RunSchedule", json!("current")),
    ] {
        let mut state = create_entity(json!({}));
        state["Status"] = json!(from);
        state["ExecutionToken"] = json!("current");
        let batch = dispatch(&state, op, input, false);
        let Some(Outcome::Failure(f)) = &batch.results[0].result_type else {
            panic!()
        };
        let details = f.failure_details.clone().unwrap();
        assert_eq!(details.error_type, "ScheduleInvalidTransitionException");
        assert!(details.error_message.contains("\"daily\""));
        let err = ScheduleError::from_failure(
            "fallback",
            "fallback",
            OrchestrationState {
                failure_details: Some(details),
                ..Default::default()
            },
        );
        assert_eq!(
            err,
            ScheduleError::InvalidTransition {
                schedule_id: "daily".into(),
                operation: op.into(),
                from: ScheduleStatus::from(json!(from)),
                to: ScheduleStatus::from(json!(to))
            }
        );
    }
}
