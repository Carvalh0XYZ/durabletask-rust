//! Scheduled targets with tags, context fields and retries.
//! See durabletask-go/durabletaskscheduler/scheduled_tasks_{test,parity_test}.go.

use anyhow::Result;
use durabletask::{
    EntityId, Workflow,
    entity_dispatch::EntityRegistry,
    replay_turn,
    retry_policy::RetryPolicy,
    scheduled_models::{
        ScheduleCreationOptions, ScheduleRetryPolicy, ScheduleState, ScheduleUpdateOptions,
    },
    schedules::{
        ScheduleBackend, ScheduleError, ScheduleOperation, ScheduleWorker, ScheduledTask,
        ScheduledTaskClient, register_schedule_entity,
    },
    wire::{
        self, CreateInstanceRequest, CreateSubOrchestrationAction, EntityBatchRequest,
        EntityBatchResult, EntityMetadata, OperationRequest, OrchestrationState,
        OrchestrationStatus as Status, OrchestratorRequest, QueryEntitiesRequest,
        QueryEntitiesResponse, StartNewOrchestrationAction, TaskFailureDetails,
        history_event::EventType as Event, operation_action::OperationActionType as Effect,
        operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    },
};
use prost_types::{Timestamp, Value as Property};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

const WRAPPER: &str = "ExecuteScheduledTaskOrchestrator";
const SECOND: i64 = 1_000_000_000;

fn merged(mut base: Value, extra: Value) -> Value {
    let Value::Object(extra) = extra else {
        panic!("options must be an object")
    };
    base.as_object_mut().unwrap().extend(extra);
    base
}

fn options(extra: Value) -> Value {
    merged(
        json!({"ScheduleId":"daily","OrchestrationName":"Backup","Interval":"00:05:00"}),
        extra,
    )
}

fn seeded(status: u8, config: Value) -> String {
    json!({
        "Status":status, "ExecutionToken":"current",
        "ScheduleCreatedAt":"2026-08-01T00:00:00Z",
        "ScheduleLastModifiedAt":"2026-08-01T00:00:00Z",
        "NextRunAt":"2026-08-01T00:05:00.1234567Z",
        "ScheduleConfiguration":config,
    })
    .to_string()
}

fn apply(key: &str, state: Option<&str>, op: &str, input: &Value) -> EntityBatchResult {
    let mut registry = EntityRegistry::default();
    register_schedule_entity(&mut registry, "v2").unwrap();
    let request = EntityBatchRequest {
        instance_id: format!("@schedule@{key}"),
        entity_state: state.map(str::to_owned),
        operations: vec![OperationRequest {
            operation: op.into(),
            request_id: "3f2504e0-4f89-41d3-9a0c-0305e82c3301".into(),
            input: (!input.is_null()).then(|| input.to_string()),
            ..Default::default()
        }],
        ..Default::default()
    };
    registry.execute(request, "delivery".into()).unwrap()
}

fn accept(key: &str, state: Option<&str>, op: &str, input: &Value) -> EntityBatchResult {
    let batch = apply(key, state, op, input);
    assert!(
        matches!(batch.results[0].result_type, Some(Outcome::Success(_))),
        "{:?}",
        batch.results
    );
    batch
}

fn failed_state(details: TaskFailureDetails) -> OrchestrationState {
    OrchestrationState {
        orchestration_status: Status::Failed.into(),
        failure_details: Some(details),
        ..Default::default()
    }
}

// A rejection leaves the exact checkpoint and an empty outbox. The client
// must recover the validation message from the failure details.
fn reject(key: &str, before: Option<&str>, op: &str, input: &Value) -> String {
    let batch = apply(key, before, op, input);
    assert_eq!(batch.entity_state.as_deref(), before);
    assert!(batch.actions.is_empty());
    let Some(Outcome::Failure(failure)) = &batch.results[0].result_type else {
        panic!("{op} accepted {input}")
    };
    let details = failure.failure_details.clone().unwrap();
    assert_eq!(details.error_type, "ScheduleClientValidationException");
    match ScheduleError::from_failure(key, op, failed_state(details)) {
        ScheduleError::Validation(message) => message,
        other => panic!("lost validation type: {other:?}"),
    }
}

fn decoded(state: &str) -> Value {
    serde_json::from_str(state).unwrap()
}

fn run(key: &str, state: &str) -> StartNewOrchestrationAction {
    let token = decoded(state)["ExecutionToken"].clone();
    let batch = accept(key, Some(state), "RunSchedule", &token);
    assert_eq!(batch.actions.len(), 2);
    let Some(Effect::SendSignal(next)) = &batch.actions[1].operation_action_type else {
        panic!("missing next run")
    };
    assert_eq!(next.name, "RunSchedule");
    let Some(Effect::StartNewOrchestration(start)) = &batch.actions[0].operation_action_type else {
        panic!("missing start")
    };
    assert!(start.instance_id.parse::<EntityId>().is_err());
    start.clone()
}

fn record(id: i32, event: Event) -> wire::HistoryEvent {
    wire::HistoryEvent {
        event_id: id,
        event_type: Some(event),
        ..Default::default()
    }
}

fn time(ns: i64) -> Timestamp {
    Timestamp {
        seconds: 1_700_000_000 + ns / SECOND,
        nanos: i32::try_from(ns % SECOND).unwrap(),
    }
}

fn turn(ns: i64) -> wire::HistoryEvent {
    wire::HistoryEvent {
        timestamp: Some(time(ns)),
        ..record(-1, Event::OrchestratorStarted(Default::default()))
    }
}

fn first_turn(name: &str, input: Option<String>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "op".into(),
        entity_parameters: Some(wire::OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        new_events: vec![
            turn(0),
            record(
                -1,
                Event::ExecutionStarted(wire::ExecutionStartedEvent {
                    name: name.into(),
                    input,
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}

fn action(workflow: &impl Workflow, request: &OrchestratorRequest) -> (i32, Action) {
    let mut actions = replay_turn(workflow, request.clone()).unwrap().actions;
    assert_eq!(actions.len(), 1);
    let only = actions.remove(0);
    (only.id, only.orchestrator_action_type.unwrap())
}

fn child(request: &OrchestratorRequest, id: i32) -> CreateSubOrchestrationAction {
    match action(&ScheduledTask, request) {
        (actual, Action::CreateSubOrchestration(child)) if actual == id => child,
        other => panic!("expected child {id}, got {other:?}"),
    }
}

fn terminal(request: &OrchestratorRequest) -> wire::CompleteOrchestrationAction {
    match action(&ScheduledTask, request) {
        (_, Action::CompleteOrchestration(end)) => end,
        other => panic!("expected completion, got {other:?}"),
    }
}

fn commit(request: &mut OrchestratorRequest, marker: wire::HistoryEvent) {
    request.past_events.append(&mut request.new_events);
    request.past_events.push(marker);
}

fn created(id: i32, child: &CreateSubOrchestrationAction) -> wire::HistoryEvent {
    record(
        id,
        Event::SubOrchestrationInstanceCreated(wire::SubOrchestrationInstanceCreatedEvent {
            instance_id: child.instance_id.clone(),
            name: child.name.clone(),
            version: child.version.clone(),
            input: child.input.clone(),
            tags: child.tags.clone(),
            ..Default::default()
        }),
    )
}

fn child_failed(id: i32, details: TaskFailureDetails) -> wire::HistoryEvent {
    record(
        -1,
        Event::SubOrchestrationInstanceFailed(wire::SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(details),
        }),
    )
}

fn child_completed(id: i32, result: Option<&str>) -> wire::HistoryEvent {
    record(
        -1,
        Event::SubOrchestrationInstanceCompleted(wire::SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: id,
            result: result.map(str::to_owned),
        }),
    )
}

fn outage() -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "Bank.OutageError".into(),
        error_message: "target unavailable".into(),
        properties: [("code".into(), Property::from("E42".to_owned()))].into(),
        inner_failure: Some(Box::new(TaskFailureDetails {
            error_type: "SocketError".into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

// Go reports a failed child in an outer frame that names the last attempt.
fn wrapped(id: i32, details: TaskFailureDetails) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "TaskFailedException".into(),
        error_message: format!(
            "Task 'Backup' (#{id}) failed with an unhandled exception: {}",
            details.error_message
        ),
        is_non_retriable: details.is_non_retriable,
        inner_failure: Some(Box::new(details)),
        ..Default::default()
    }
}

fn tags(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    tags(pairs).into_iter().collect()
}

#[derive(Default)]
struct Backend {
    starts: Vec<CreateInstanceRequest>,
    state: Option<String>,
}

impl ScheduleBackend for Backend {
    async fn start_schedule_operation(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.starts.push(request);
        Ok("operation".into())
    }
    async fn wait_schedule_operation(
        &mut self,
        _: &str,
        _: Duration,
    ) -> Result<OrchestrationState> {
        Ok(OrchestrationState {
            orchestration_status: Status::Completed.into(),
            ..Default::default()
        })
    }
    async fn read_schedule_entity(&mut self, _: &EntityId) -> Result<Option<EntityMetadata>> {
        Ok(self.state.clone().map(|state| EntityMetadata {
            serialized_state: Some(state),
            ..Default::default()
        }))
    }
    async fn query_schedule_entities(
        &mut self,
        _: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        panic!("unexpected query")
    }
}

#[test]
fn wrapper_start_carries_all_options_with_the_target_version() {
    let retry = json!({
        "MaxAttempts":3, "InitialRetryInterval":"00:00:01", "BackoffCoefficient":2.0,
        "MaxRetryInterval":"00:01:00", "RetryTimeout":"01:00:00"
    });
    let created = accept(
        "daily",
        None,
        "CreateSchedule",
        &options(json!({
            "OrchestrationInput":r#"{"database":"main"}"#, "StartImmediatelyIfLate":true,
            "Tags":{"schedule":"daily"}, "ContextFields":{"tenant":"north"}, "RetryPolicy":retry
        })),
    );
    let start = run("daily", created.entity_state.as_deref().unwrap());
    assert_eq!(start.name, WRAPPER);
    assert_eq!(start.version.as_deref(), Some(""));
    let mut request = decoded(start.input.as_deref().unwrap());
    let target = request
        .as_object_mut()
        .unwrap()
        .remove("OrchestrationInstanceId")
        .unwrap();
    assert!(target.as_str().unwrap().starts_with("daily-"));
    assert_eq!(
        request,
        json!({
            "OrchestrationName":"Backup", "OrchestrationInput":r#"{"database":"main"}"#,
            "OrchestrationVersion":"v2", "Tags":{"schedule":"daily"},
            "ContextFields":{"tenant":"north"}, "RetryPolicy":retry
        })
    );
}

#[test]
fn each_option_selects_the_wrapper_and_empty_options_keep_the_direct_start() {
    for extra in [
        json!({"Tags":{"a":""}}),
        json!({"ContextFields":{"a":""}}),
        json!({"RetryPolicy":{"InitialRetryInterval":"00:00:01"}}),
    ] {
        let state = seeded(1, options(extra));
        let start = run("daily", &state);
        assert_eq!(start.name, WRAPPER);
        let request = decoded(start.input.as_deref().unwrap());
        assert_eq!(
            request["OrchestrationInstanceId"],
            "daily-2026-08-01T00:05:00.1234567+00:00"
        );
        // Redelivery of the same run must address the same wrapper instance.
        let again = run("daily", &state);
        assert_eq!(again.instance_id, start.instance_id);
        assert_eq!(again.input, start.input);
    }
    let none = json!({"Tags":{},"ContextFields":null,"RetryPolicy":null});
    let start = run("daily", &seeded(1, options(none)));
    assert_eq!(start.name, "Backup");
    assert_eq!(start.version.as_deref(), Some("v2"));
    assert_eq!(start.instance_id, "daily-2026-08-01T00:05:00.1234567+00:00");
    assert_eq!(start.input, None);
}

#[tokio::test]
async fn update_map_presence_survives_client_workflow_and_entity() {
    for clear in [false, true] {
        let mut backend = Backend::default();
        ScheduledTaskClient::new(&mut backend)
            .schedule("daily")
            .unwrap()
            .update(ScheduleUpdateOptions {
                tags: clear.then(BTreeMap::new),
                context_fields: clear.then(BTreeMap::new),
                ..Default::default()
            })
            .await
            .unwrap();
        let start = backend.starts.remove(0);
        let request = first_turn(&start.name, start.input);
        let (_, Action::SendEntityMessage(send)) = action(&ScheduleOperation, &request) else {
            panic!("expected entity call")
        };
        let Some(Message::EntityOperationCalled(call)) = send.entity_message_type else {
            panic!("expected call")
        };
        let before = seeded(
            1,
            options(json!({"Tags":{"tag":"old"},"ContextFields":{"field":"old"}})),
        );
        let input = decoded(call.input.as_deref().unwrap());
        let updated = accept("daily", Some(&before), &call.operation, &input);
        let state = updated.entity_state.unwrap();
        let (old, new) = (decoded(&before), decoded(&state));
        // Metadata never moves the saved deadline.
        assert_eq!(new["NextRunAt"], old["NextRunAt"]);
        let config = &new["ScheduleConfiguration"];
        if clear {
            assert!(config.get("Tags").is_none() && config.get("ContextFields").is_none());
            assert_ne!(new["ExecutionToken"], old["ExecutionToken"]);
            assert_eq!(run("daily", &state).name, "Backup");
        } else {
            assert_eq!(config["Tags"], json!({"tag":"old"}));
            assert_eq!(config["ContextFields"], json!({"field":"old"}));
            assert_eq!(new["ExecutionToken"], old["ExecutionToken"]);
            assert!(updated.actions.is_empty());
            assert_eq!(run("daily", &state).name, WRAPPER);
        }
    }
}

#[test]
fn equivalent_retry_update_is_a_no_op_and_a_change_rotates_the_token() {
    let short = json!({"RetryPolicy":{"InitialRetryInterval":"00:00:01"}});
    let created = accept("daily", None, "CreateSchedule", &options(short.clone()));
    let before = created.entity_state.unwrap();
    let same = accept("daily", Some(&before), "UpdateSchedule", &short);
    assert_eq!(
        decoded(same.entity_state.as_deref().unwrap()),
        decoded(&before)
    );
    assert!(same.actions.is_empty());
    let longer = json!({"RetryPolicy":{"InitialRetryInterval":"00:00:01","MaxAttempts":4}});
    let changed = accept("daily", Some(&before), "UpdateSchedule", &longer);
    let after = decoded(changed.entity_state.as_deref().unwrap());
    assert_ne!(after["ExecutionToken"], decoded(&before)["ExecutionToken"]);
    assert_eq!(
        after["ScheduleConfiguration"]["RetryPolicy"]["MaxAttempts"],
        4
    );
    assert_eq!(changed.actions.len(), 1);
}

#[test]
fn only_effective_targets_are_validated() {
    let labels = json!({"Tags":{"schedule":"daily"},"ContextFields":{"tenant":"one"}});
    let retry = json!({"RetryPolicy":{"MaxAttempts":2,"InitialRetryInterval":"00:00:01"}});
    for (id, fixed, extra) in [
        ("@counter@one", "safe", json!({})),
        ("@counter@one", "safe", labels.clone()),
        ("@counter@one", "", retry.clone()),
        ("@counter", "", json!({})),
        ("@@one", "", json!({})),
        ("daily", "", labels.clone()),
    ] {
        let wrapped = extra != json!({});
        let retrying = extra == retry;
        let input = options(merged(
            json!({"ScheduleId":id,"OrchestrationInstanceId":fixed,"StartImmediatelyIfLate":true}),
            extra,
        ));
        let created = accept(id, None, "CreateSchedule", &input);
        let updated = accept(
            id,
            created.entity_state.as_deref(),
            "UpdateSchedule",
            &json!({"Interval":"00:06:00"}),
        );
        let start = run(id, updated.entity_state.as_deref().unwrap());
        let target = if wrapped {
            assert_eq!(start.name, WRAPPER);
            let child = child(&first_turn(&start.name, start.input), 0);
            assert_eq!(child.name, "Backup");
            assert_eq!(child.version.as_deref(), Some("v2"));
            child.instance_id
        } else {
            start.instance_id
        };
        assert!(target.parse::<EntityId>().is_err());
        if retrying {
            assert_eq!(target, "op:0000");
        } else if fixed.is_empty() {
            assert!(target.starts_with(&format!("{id}-")), "{target}");
        } else {
            assert_eq!(target, fixed);
        }
    }
}

#[tokio::test]
async fn reserved_targets_are_rejected_before_mutation() {
    for extra in [
        json!({}),
        json!({"Tags":{"schedule":"daily"}}),
        json!({"ContextFields":{"tenant":"one"}}),
    ] {
        for explicit in [true, false] {
            let id = if explicit { "daily" } else { "@counter@one" };
            let config = options(merged(json!({"ScheduleId":id}), extra.clone()));
            let mut client = ScheduleCreationOptions::new(id, "Backup", 300.0).unwrap();
            client.orchestration_instance_id = explicit.then(|| "@counter@one".into());
            let read = |name: &str| serde_json::from_value(extra[name].clone()).unwrap_or_default();
            client.tags = read("Tags");
            client.context_fields = read("ContextFields");
            let mut backend = Backend::default();
            let error = ScheduledTaskClient::new(&mut backend)
                .create(client)
                .await
                .err()
                .unwrap();
            let Some(ScheduleError::Validation(message)) = error.downcast_ref() else {
                panic!("expected a validation error, got {error:?}")
            };
            assert!(message.contains("reserved entity format"), "{message}");
            assert!(backend.starts.is_empty());
            let mut create = config.clone();
            let mut update = json!({"OrchestrationName":"Changed","Interval":"00:06:00"});
            if explicit {
                create["OrchestrationInstanceId"] = json!("@counter@one");
                update["OrchestrationInstanceId"] = json!("@counter@one");
            }
            let active = seeded(1, config.clone());
            let paused = seeded(2, config);
            for before in [None, Some(active.as_str()), Some(paused.as_str())] {
                let message = reject(id, before, "CreateSchedule", &create);
                assert!(message.contains("reserved entity format"), "{message}");
                if before.is_some() {
                    reject(id, before, "UpdateSchedule", &update);
                }
            }
        }
    }
}

#[test]
fn empty_context_keys_are_rejected_before_mutation() {
    let fields = json!({"ContextFields":{"":"value"}});
    let active = seeded(1, options(json!({})));
    let paused = seeded(2, options(json!({})));
    for before in [None, Some(active.as_str()), Some(paused.as_str())] {
        let message = reject("daily", before, "CreateSchedule", &options(fields.clone()));
        assert_eq!(message, "context field key cannot be empty");
        if before.is_some() {
            let update = merged(json!({"OrchestrationName":"Changed"}), fields.clone());
            let message = reject("daily", before, "UpdateSchedule", &update);
            assert_eq!(message, "context field key cannot be empty");
        }
    }
}

#[test]
fn invalid_creation_returns_a_typed_failure_without_state() {
    for extra in [
        json!({"ScheduleId":""}),
        json!({"OrchestrationName":""}),
        json!({"Interval":"00:00:00"}),
        json!({"Interval":"00:00:00.5"}),
        json!({"Interval":"00:00:00.001"}),
        json!({"StartAt":"2030-01-01T02:00:00Z","EndAt":"2030-01-01T01:00:00Z"}),
        json!({"Tags":{"__durabletask.tags.schedule":"daily"}}),
        json!({"Tags":{"":"daily"}}),
        json!({"ContextFields":{"__durabletask.context.tenant":"north"}}),
        json!({"RetryPolicy":{"MaxAttempts":2}}),
        json!({"RetryPolicy":{"InitialRetryInterval":"00:00:01","Handler":"always"}}),
        json!({"FutureDeliveryOption":true}),
        json!({
            "OrchestrationInstanceId":"fixed",
            "RetryPolicy":{"MaxAttempts":2,"InitialRetryInterval":"00:00:01"}
        }),
    ] {
        reject("daily", None, "CreateSchedule", &options(extra));
    }
    // Neither update order may introduce colliding retry attempts.
    let retry = json!({"RetryPolicy":{"InitialRetryInterval":"00:00:01"}});
    let fixed = json!({"OrchestrationInstanceId":"fixed"});
    for (stored, update) in [(&retry, &fixed), (&fixed, &retry)] {
        let before = seeded(1, options(stored.clone()));
        reject("daily", Some(&before), "UpdateSchedule", update);
    }
}

#[test]
fn single_child_keeps_identity_and_raw_input_and_ignores_output() {
    let request = json!({
        "OrchestrationName":"Backup", "OrchestrationInstanceId":"daily-run",
        "OrchestrationVersion":"v2", "OrchestrationInput":"converter:not json",
        "Tags":{"tenant":"user"}, "ContextFields":{"tenant":"context"}
    });
    let mut req = first_turn(WRAPPER, Some(request.to_string()));
    let start = child(&req, 0);
    let expected = CreateSubOrchestrationAction {
        instance_id: "daily-run".into(),
        name: "Backup".into(),
        version: Some("v2".into()),
        input: Some("converter:not json".into()),
        tags: tags(&[
            ("__durabletask.context.encoding", "1"),
            ("__durabletask.context.field.tenant", "context"),
            ("tenant", "user"),
        ]),
        ..Default::default()
    };
    assert_eq!(start, expected);
    assert_eq!(child(&req, 0), expected);

    commit(&mut req, created(0, &start));
    assert!(
        replay_turn(&ScheduledTask, req.clone())
            .unwrap()
            .actions
            .is_empty()
    );
    for result in [None, Some("converter:not json")] {
        req.new_events = vec![turn(SECOND), child_completed(0, result)];
        let end = terminal(&req);
        assert_eq!(end.orchestration_status, i32::from(Status::Completed));
        assert_eq!((end.result, end.failure_details), (None, None));
    }
    req.new_events = vec![
        turn(SECOND),
        record(
            -1,
            Event::ExecutionTerminated(wire::ExecutionTerminatedEvent {
                input: Some(r#""stopped""#.into()),
                recurse: true,
            }),
        ),
    ];
    let end = terminal(&req);
    assert_eq!(end.orchestration_status, i32::from(Status::Terminated));
    assert_eq!(end.result.as_deref(), Some(r#""stopped""#));
    req.new_events = vec![turn(SECOND), child_completed(1, None)];
    assert!(replay_turn(&ScheduledTask, req.clone()).is_err());
    req.new_events.clear();
    let Some(Event::SubOrchestrationInstanceCreated(marker)) = &mut req.past_events[2].event_type
    else {
        panic!("missing marker")
    };
    // Go compares no child ID. Another name is a code change.
    marker.instance_id = "another-run".into();
    let mut renamed = req.clone();
    req.new_events = vec![turn(SECOND), child_completed(0, Some("converter:not json"))];
    let end = terminal(&req);
    assert_eq!(end.orchestration_status, i32::from(Status::Completed));
    assert_eq!((end.result, end.failure_details), (None, None));
    let Some(Event::SubOrchestrationInstanceCreated(marker)) =
        &mut renamed.past_events[2].event_type
    else {
        panic!("missing marker")
    };
    marker.name = "Restore".into();
    renamed.new_events = req.new_events;
    assert!(replay_turn(&ScheduledTask, renamed).is_err());
}

#[test]
fn absent_input_and_version_stay_absent_and_parent_metadata_is_inherited() {
    let request = json!({
        "OrchestrationName":"Backup", "OrchestrationInstanceId":"daily-run",
        "Tags":{"team":"storage"}, "ContextFields":{"tenant":"north"}
    });
    let mut req = first_turn(WRAPPER, Some(request.to_string()));
    let Some(Event::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
        panic!("missing start")
    };
    start.tags = tags(&[
        ("__durabletask.context.encoding", "1"),
        ("__durabletask.context.field.tenant", "parent"),
        ("__durabletask.context.field.trace", "t1"),
        ("team", "parent"),
        ("owner", "ops"),
    ]);
    let child = child(&req, 0);
    assert_eq!((child.input, child.version), (None, None));
    assert_eq!(
        child.tags,
        tags(&[
            ("__durabletask.context.encoding", "1"),
            ("__durabletask.context.field.tenant", "north"),
            ("__durabletask.context.field.trace", "t1"),
            ("team", "storage"),
            ("owner", "ops"),
        ])
    );
}

fn retrying(policy: Value) -> OrchestratorRequest {
    let request = json!({
        "OrchestrationName":"Backup", "OrchestrationInstanceId":"daily-run",
        "OrchestrationInput":"7", "OrchestrationVersion":"v2",
        "Tags":{"team":"storage"}, "RetryPolicy":policy
    });
    first_turn(WRAPPER, Some(request.to_string()))
}

#[test]
fn retries_repeat_the_full_child_after_capped_delays_and_keep_the_last_failure() {
    let mut req = retrying(json!({
        "MaxAttempts":3, "InitialRetryInterval":"00:00:01.5000000",
        "BackoffCoefficient":2, "MaxRetryInterval":"00:00:02", "RetryTimeout":"01:00:00"
    }));
    let first = child(&req, 0);
    assert_eq!(first.instance_id, "op:0000");
    let mut current = first.clone();
    let mut now = 0;
    for (id, delay) in [(0, 1_500_000_000), (2, 2_000_000_000)] {
        commit(&mut req, created(id, &current));
        req.new_events = vec![turn(now), child_failed(id, outage())];
        now += delay;
        let fire_at = Some(time(now));
        let timer = (
            id + 1,
            Action::CreateTimer(wire::CreateTimerAction { fire_at }),
        );
        assert_eq!(action(&ScheduledTask, &req), timer);
        assert_eq!(action(&ScheduledTask, &req), timer);
        commit(
            &mut req,
            record(
                id + 1,
                Event::TimerCreated(wire::TimerCreatedEvent { fire_at }),
            ),
        );
        req.new_events = vec![
            turn(now),
            record(
                -1,
                Event::TimerFired(wire::TimerFiredEvent {
                    timer_id: id + 1,
                    fire_at,
                }),
            ),
        ];
        current = child(&req, id + 2);
        let expected = CreateSubOrchestrationAction {
            instance_id: format!("op:{:04x}", id + 2),
            ..first.clone()
        };
        assert_eq!(current, expected);
    }
    commit(&mut req, created(4, &current));
    let mut recovered = req.clone();
    recovered.new_events = vec![turn(now), child_completed(4, Some("not json"))];
    assert_eq!(
        terminal(&recovered).orchestration_status,
        i32::from(Status::Completed)
    );
    req.new_events = vec![turn(now), child_failed(4, outage())];
    let end = terminal(&req);
    assert_eq!(end.orchestration_status, i32::from(Status::Failed));
    assert_eq!(end.failure_details, Some(wrapped(4, outage())));
}

#[test]
fn permanent_failure_and_elapsed_timeout_stop_without_another_child() {
    let permanent = TaskFailureDetails {
        is_non_retriable: true,
        ..outage()
    };
    let retry = json!({
        "MaxAttempts":5, "InitialRetryInterval":"00:00:10", "RetryTimeout":"00:01:00"
    });
    // The second failure arrives in time, but its next attempt would be late.
    for (at, details) in [(0, permanent), (55 * SECOND, outage())] {
        let mut req = retrying(retry.clone());
        let start = child(&req, 0);
        commit(&mut req, created(0, &start));
        req.new_events = vec![turn(at), child_failed(0, details.clone())];
        assert_eq!(terminal(&req).failure_details, Some(wrapped(0, details)));
    }
    let single = json!({"OrchestrationName":"Backup","OrchestrationInstanceId":"daily-run"});
    let mut req = first_turn(WRAPPER, Some(single.to_string()));
    let start = child(&req, 0);
    commit(&mut req, created(0, &start));
    req.new_events = vec![turn(0), child_failed(0, outage())];
    assert_eq!(terminal(&req).failure_details, Some(wrapped(0, outage())));
}

#[test]
fn malformed_wrapper_requests_never_start_a_child() {
    let valid = json!({"OrchestrationName":"Backup","OrchestrationInstanceId":"daily-run"});
    for extra in [
        json!({"OrchestrationName":""}),
        json!({"OrchestrationInstanceId":""}),
        json!({"OrchestrationInstanceId":"@counter@one"}),
        json!({"Tags":{"__durabletask.context.encoding":"0"}}),
        json!({"ContextFields":{"":"value"}}),
        json!({"RetryPolicy":{"MaxAttempts":2}}),
        json!({"FutureDeliveryOption":true}),
    ] {
        let input = merged(valid.clone(), extra).to_string();
        let end = terminal(&first_turn(WRAPPER, Some(input)));
        assert_eq!(end.orchestration_status, i32::from(Status::Failed));
        assert_eq!(
            end.failure_details.unwrap().error_type,
            "ScheduleClientValidationException"
        );
    }
    let mut req = first_turn(WRAPPER, Some(valid.to_string()));
    let Some(Event::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
        panic!("missing start")
    };
    start.version = Some("v2".into());
    assert!(replay_turn(&ScheduledTask, req).is_err());
}

#[test]
fn retry_defaults_are_captured_and_unstorable_policies_are_rejected() {
    let caller = RetryPolicy {
        initial_retry_interval_ns: SECOND,
        ..Default::default()
    };
    let stored = ScheduleRetryPolicy::try_from(&caller).unwrap();
    let wire = serde_json::to_value(&stored).unwrap();
    assert_eq!(
        wire,
        json!({
            "MaxAttempts":1, "InitialRetryInterval":"00:00:01", "BackoffCoefficient":1.0,
            "MaxRetryInterval":"106751.23:47:16.8547758",
            "RetryTimeout":"106751.23:47:16.8547758"
        })
    );
    assert_eq!((caller.max_attempts, caller.backoff_coefficient), (0, 0.0));
    assert_eq!(
        (caller.max_retry_interval_ns, caller.retry_timeout_ns),
        (0, 0)
    );
    let restored: ScheduleRetryPolicy = serde_json::from_value(wire).unwrap();
    assert_eq!(restored, stored);
    assert_eq!(restored.policy().initial_retry_interval_ns, SECOND);

    for policy in [
        RetryPolicy::default(),
        RetryPolicy {
            initial_retry_interval_ns: 150,
            ..Default::default()
        },
        RetryPolicy {
            backoff_coefficient: f64::NAN,
            ..caller.clone()
        },
        RetryPolicy {
            backoff_coefficient: f64::INFINITY,
            ..caller.clone()
        },
        RetryPolicy {
            handle: Some(Arc::new(|_| true)),
            ..caller.clone()
        },
    ] {
        assert!(matches!(
            ScheduleRetryPolicy::try_from(&policy),
            Err(ScheduleError::Validation(_))
        ));
    }
}

#[tokio::test]
async fn client_sends_options_to_go_and_refuses_to_drop_them_for_python() {
    let retry = ScheduleRetryPolicy::try_from(&RetryPolicy {
        max_attempts: 2,
        initial_retry_interval_ns: SECOND,
        ..Default::default()
    })
    .unwrap();
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    // A retrying schedule never uses the reserved ID derived from its key.
    let mut create = ScheduleCreationOptions::new("@counter@one", "Backup", 60.0).unwrap();
    create.tags = labels(&[("team", "storage")]);
    create.context_fields = labels(&[("tenant", "north")]);
    create.retry_policy = Some(retry.clone());
    tasks.create(create.clone()).await.unwrap();
    create.orchestration_instance_id = Some("fixed".into());
    let error = tasks.create(create).await.err().unwrap();
    assert!(matches!(
        error.downcast_ref::<ScheduleError>(),
        Some(ScheduleError::Validation(_))
    ));

    let mut tasks = tasks.with_worker(ScheduleWorker::Python);
    let plain = ScheduleCreationOptions::new("daily", "Backup", 60.0).unwrap();
    for option in 0..3 {
        let mut create = plain.clone();
        let mut update = ScheduleUpdateOptions::default();
        match option {
            0 => {
                create.tags = labels(&[("team", "storage")]);
                update.tags = Some(BTreeMap::new());
            }
            1 => {
                create.context_fields = labels(&[("tenant", "north")]);
                update.context_fields = Some(BTreeMap::new());
            }
            _ => {
                create.retry_policy = Some(retry.clone());
                update.retry_policy = Some(retry.clone());
            }
        }
        let mut handle = tasks.schedule("daily").unwrap();
        for error in [
            handle.create(create).await.unwrap_err(),
            handle.update(update).await.unwrap_err(),
        ] {
            assert!(matches!(
                error.downcast_ref::<ScheduleError>(),
                Some(ScheduleError::Validation(_))
            ));
        }
    }
    assert_eq!(backend.starts.len(), 1);
    let sent = decoded(backend.starts[0].input.as_deref().unwrap());
    let created = accept("@counter@one", None, "CreateSchedule", &sent["Input"]);
    let config = &decoded(created.entity_state.as_deref().unwrap())["ScheduleConfiguration"];
    assert_eq!(config["Tags"], json!({"team":"storage"}));
    assert_eq!(config["ContextFields"], json!({"tenant":"north"}));
    assert_eq!(config["RetryPolicy"], serde_json::to_value(retry).unwrap());
}

#[tokio::test]
async fn client_rejects_invalid_creation_before_a_request() {
    fn message(error: anyhow::Error) -> String {
        match error.downcast::<ScheduleError>() {
            Ok(ScheduleError::Validation(message)) => message,
            other => panic!("expected a validation error, got {other:?}"),
        }
    }
    let short = ScheduleCreationOptions::new("id", "run", 0.001).unwrap_err();
    assert_eq!(message(short), "interval must be at least one second");
    let mut create = ScheduleCreationOptions::new("id", "run", 1.0).unwrap();
    create.orchestration_instance_id = Some("fixed".into());
    create.retry_policy = Some(
        ScheduleRetryPolicy::try_from(&RetryPolicy {
            max_attempts: 2,
            initial_retry_interval_ns: SECOND,
            ..Default::default()
        })
        .unwrap(),
    );
    let mut reserved_tag = ScheduleCreationOptions::new("id", "run", 1.0).unwrap();
    reserved_tag.tags = labels(&[("__durabletask.tags.team", "storage")]);
    let mut empty_field = ScheduleCreationOptions::new("id", "run", 1.0).unwrap();
    empty_field.context_fields = labels(&[("", "north")]);
    let mut backend = Backend::default();
    for (options, expected) in [
        (create, "cannot be combined with a retry policy"),
        (reserved_tag, "uses a reserved prefix"),
        (empty_field, "context field key cannot be empty"),
    ] {
        let error = ScheduledTaskClient::new(&mut backend)
            .create(options)
            .await
            .err()
            .unwrap();
        let error = message(error);
        assert!(error.contains(expected), "{error}");
    }
    assert!(backend.starts.is_empty());
}

#[tokio::test]
async fn described_go_schedule_retains_its_delivery_options() {
    let retry = json!({"InitialRetryInterval":"00:00:01","MaxAttempts":2});
    let extra = json!({"Tags":{"a":"b"},"ContextFields":{"c":"d"},"RetryPolicy":retry});
    let created = accept("daily", None, "CreateSchedule", &options(extra));
    let mut backend = Backend {
        state: created.entity_state,
        ..Default::default()
    };
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let state = tasks.get("daily").await.unwrap().unwrap();
    // Dashboard tools read and write this model. It must not strip the options.
    let state: ScheduleState =
        serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    let description = state.to_description();
    assert_eq!(description.tags, Some(&labels(&[("a", "b")])));
    assert_eq!(description.context_fields, Some(&labels(&[("c", "d")])));
    assert_eq!(description.retry_policy.unwrap().policy().max_attempts, 2);

    let mut config = state.schedule_configuration.unwrap();
    let changed = config
        .update(ScheduleUpdateOptions {
            tags: Some(BTreeMap::new()),
            context_fields: Some(labels(&[("c", "d")])),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(changed.into_iter().collect::<Vec<_>>(), ["tags"]);
    assert!(config.options().tags.is_empty());
}
