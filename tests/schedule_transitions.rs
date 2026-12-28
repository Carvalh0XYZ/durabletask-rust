//! Microsoft durabletask-go/durabletaskscheduler/scheduled_tasks_parity_test.go.
//! Exercise complete serialized checkpoints through a fresh registry each turn.

use durabletask::{
    entity_dispatch::EntityRegistry,
    schedules::register_schedule_entity,
    wire::{
        EntityBatchRequest, EntityBatchResult, EntityMetadata, OperationRequest,
        operation_action::OperationActionType as Action, operation_result::ResultType as Outcome,
    },
};
use serde_json::{Value, json};

fn dispatch(key: &str, before: Option<&str>, operation: &str, input: Value) -> EntityBatchResult {
    let mut registry = EntityRegistry::default();
    register_schedule_entity(&mut registry, "1").unwrap();
    let request = EntityBatchRequest {
        instance_id: format!("@schedule@{key}"),
        entity_state: before.map(str::to_owned),
        operations: vec![OperationRequest {
            operation: operation.into(),
            request_id: uuid::Uuid::new_v4().to_string(),
            input: (!input.is_null()).then(|| input.to_string()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let result = registry.execute(request, "delivery".into()).unwrap();
    assert!(result.failure_details.is_none());
    assert_eq!(result.results.len(), 1);
    result
}

fn accepted(batch: &EntityBatchResult, key: &str, signal: bool) -> Value {
    assert!(
        matches!(batch.results[0].result_type, Some(Outcome::Success(_))),
        "{:?}",
        batch.results
    );
    let state = serde_json::from_str::<Value>(batch.entity_state.as_deref().unwrap()).unwrap();
    assert_eq!(batch.actions.len(), usize::from(signal));
    if signal {
        let Some(Action::SendSignal(send)) = &batch.actions[0].operation_action_type else {
            panic!("expected a schedule signal")
        };
        assert_eq!(send.instance_id, format!("@schedule@{key}"));
        assert_eq!(send.name, "RunSchedule");
        assert_eq!(send.input, Some(state["ExecutionToken"].to_string()));
    }
    state
}

#[test]
fn lifecycle_preserves_or_rejects_each_checkpoint_atomically() {
    let config = json!({"ScheduleId":"daily","OrchestrationName":"Backup","Interval":"00:05:00"});
    // Columns are uninitialized, active and paused. None denotes a typed rejection.
    for (operation, input, expected) in [
        (
            "CreateSchedule",
            config.clone(),
            [Some(1), Some(1), Some(1)],
        ),
        (
            "UpdateSchedule",
            json!({"Interval":"00:10:00"}),
            [None, Some(1), Some(2)],
        ),
        ("PauseSchedule", Value::Null, [None, Some(2), None]),
        ("ResumeSchedule", Value::Null, [None, None, Some(1)]),
        ("RunSchedule", json!("current"), [Some(0), Some(1), None]),
    ] {
        for (from, target) in expected.into_iter().enumerate() {
            let before = json!({
                "Status":from, "ExecutionToken":"current",
                "ScheduleCreatedAt":"2026-08-01T00:00:00Z",
                "ScheduleLastModifiedAt":"2026-08-01T00:00:00Z",
                "ScheduleConfiguration":config
            })
            .to_string();
            let result = dispatch("daily", Some(&before), operation, input.clone());
            let Some(status) = target else {
                let Some(Outcome::Failure(error)) = &result.results[0].result_type else {
                    panic!("{operation} accepted status {from}")
                };
                assert_eq!(
                    error.failure_details.as_ref().unwrap().error_type,
                    "ScheduleInvalidTransitionException"
                );
                assert_eq!(result.entity_state.as_ref(), Some(&before));
                assert!(result.actions.is_empty());
                continue;
            };
            if status == 0 {
                assert!(matches!(
                    result.results[0].result_type,
                    Some(Outcome::Success(_))
                ));
                assert!(result.entity_state.is_none() && result.actions.is_empty());
                continue;
            }
            let after = accepted(&result, "daily", status == 1);
            assert_eq!(after["Status"], status);
            assert_eq!(after["ScheduleCreatedAt"], "2026-08-01T00:00:00Z");
            if operation == "UpdateSchedule" {
                assert_eq!(after["ScheduleConfiguration"]["Interval"], "00:10:00");
            }
            if matches!(operation, "ResumeSchedule" | "RunSchedule") {
                assert_eq!(after["ExecutionToken"], "current");
            } else {
                assert_ne!(after["ExecutionToken"], "current");
                let stale = dispatch(
                    "daily",
                    result.entity_state.as_deref(),
                    "RunSchedule",
                    json!("current"),
                );
                assert!(matches!(
                    stale.results[0].result_type,
                    Some(Outcome::Success(_))
                ));
                assert!(stale.actions.is_empty());
                assert_eq!(stale.entity_state, result.entity_state);
            }
        }
    }
}

fn metadata(key: &str, state: Option<String>) -> EntityMetadata {
    EntityMetadata {
        instance_id: format!("@schedule@{key}"),
        serialized_state: state,
        ..Default::default()
    }
}

#[test]
fn raw_payload_and_key_survive_create_update_and_description() {
    let long_key = "a".repeat(1000);
    let large = "x".repeat(100_000);
    for (key, input) in [
        ("test@schedule#123$%^", "plain"),
        ("スケジュール-日程-🌟", r#"{"名前":"値","emoji":"🌟"}"#),
        (long_key.as_str(), r#""payload""#),
        (
            "json",
            r#"{"key":"value with \"quotes\" and \\backslash\\ and /slash/"}"#,
        ),
        ("html", r#"<script>alert("xss")</script>&amp;<>"'"#),
        ("multiline", "line one\nline two\r\nline three\ttabbed"),
        ("base64", "c2NoZWR1bGVkIHRhc2sgcGF5bG9hZA=="),
        ("large", large.as_str()),
    ] {
        let created = dispatch(
            key,
            None,
            "CreateSchedule",
            json!({
                "ScheduleId":key, "OrchestrationName":"Backup", "Interval":"00:05:00",
                "OrchestrationInput":input
            }),
        );
        let first = accepted(&created, key, true);
        assert_eq!(first["ScheduleConfiguration"]["ScheduleId"], key);
        assert_eq!(first["ScheduleConfiguration"]["OrchestrationInput"], input);
        let row = metadata(key, created.entity_state);
        let original = row.schedule_input().unwrap().unwrap();
        assert_eq!(original.as_str(), input);
        let updated = format!("{input}-updated");
        let changed = dispatch(
            key,
            row.serialized_state.as_deref(),
            "UpdateSchedule",
            json!({"OrchestrationInput":updated}),
        );
        let second = accepted(&changed, key, true);
        assert_ne!(first["ExecutionToken"], second["ExecutionToken"]);
        assert_eq!(
            second["ScheduleConfiguration"]["OrchestrationInput"],
            updated
        );
        let saved = metadata(key, changed.entity_state)
            .schedule_input()
            .unwrap()
            .unwrap();
        assert_eq!(saved.schedule_id(), key);
        assert_eq!(saved.as_str(), updated);
    }
}

#[test]
fn input_decoder_receives_the_original_document_or_no_value() {
    let row = |value: Value| {
        metadata(
            "daily",
            Some(
                json!({
                    "ScheduleConfiguration":{"ScheduleId":"daily","OrchestrationInput":value}
                })
                .to_string(),
            ),
        )
    };
    let input = row(json!(r#"converter:"main""#))
        .schedule_input()
        .unwrap()
        .unwrap();
    let decoded: String = input
        .decode_with(|text| serde_json::from_str(text.strip_prefix("converter:").unwrap()))
        .unwrap();
    assert_eq!(decoded, "main");
    assert!(input.decode_with(serde_json::from_str::<String>).is_err());
    assert!(metadata("daily", None).schedule_input().unwrap().is_none());
    assert!(row(json!("")).schedule_input().unwrap().is_none());
    assert!(row(json!("null")).schedule_input().unwrap().is_some());
    assert!(row(json!({"wrong":true})).schedule_input().is_err());
    let mut wrong = row(json!("text"));
    wrong.instance_id = "@schedule@other".into();
    assert!(wrong.schedule_input().is_err());
    wrong.instance_id = "@foreign@daily".into();
    assert!(wrong.schedule_input().is_err());
    assert!(
        metadata("daily", Some("{".into()))
            .schedule_input()
            .is_err()
    );
}
