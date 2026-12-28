//! Pinned Go api/history_test.go and internal/historyconv/history_test.go.

use durabletask::{
    history_readers::{HistoryPayload as Payload, HistoryReader},
    wire::{history_event::EventType as Event, *},
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::json;
use std::collections::HashMap;

fn event(kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(kind),
        ..Default::default()
    }
}

#[test]
fn typed_readers_route_custom_payloads_and_skip_absent_events() {
    let convert = |raw: &str| Ok::<_, &'static str>(format!("decoded:{raw}"));
    let start = event(Event::ExecutionStarted(ExecutionStartedEvent {
        input: Some("input".into()),
        ..Default::default()
    }));
    let entity = event(Event::EntityOperationCompleted(
        EntityOperationCompletedEvent {
            output: Some("output".into()),
            ..Default::default()
        },
    ));
    let generic = event(Event::GenericEvent(GenericEvent {
        data: Some("data".into()),
    }));

    for (channel, record, expected) in [
        (Payload::Input, &start, "decoded:input"),
        (Payload::Result, &entity, "decoded:output"),
        (Payload::Data, &generic, "decoded:data"),
    ] {
        let value = channel.read_with(Some(record), convert).unwrap();
        assert_eq!(value.as_deref(), Some(expected));
    }

    let empty = HistoryEvent::default();
    let blank = event(Event::TaskCompleted(TaskCompletedEvent {
        result: Some(String::new()),
        ..Default::default()
    }));
    for (channel, record) in [
        (Payload::Input, Some(&empty)),
        (Payload::Result, None),
        (Payload::Result, Some(&blank)),
        (Payload::Input, Some(&generic)),
        (Payload::Data, Some(&start)),
    ] {
        let value = channel.read_with(record, |_| Err::<String, _>("unexpected conversion"));
        assert_eq!(value, Ok(None));
    }
    assert_eq!(
        Payload::Result.read_with(Some(&entity), |_| Err::<String, _>("bad payload")),
        Err("bad payload")
    );
}

#[test]
fn json_null_missing_and_malformed_results_are_distinct() {
    let result = |text: &str| {
        event(Event::TaskCompleted(TaskCompletedEvent {
            result: Some(text.into()),
            ..Default::default()
        }))
    };

    assert_eq!(
        Payload::Result
            .read::<Option<u32>>(Some(&result("null")))
            .unwrap(),
        Some(None)
    );
    assert_eq!(Payload::Result.read::<u32>(None).unwrap(), None);
    assert!(Payload::Result.read::<u32>(Some(&result("bad"))).is_err());
}

#[test]
fn execution_supplies_legacy_entity_parents_and_separates_tags() {
    let mut reader = HistoryReader::default();
    let start = HistoryEvent {
        event_id: 4,
        timestamp: Some(Timestamp::date_time(2026, 8, 27, 12, 30, 0).unwrap()),
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            name: "orchestrator".into(),
            version: Some("2.0".into()),
            input: Some(r#"{"value":1}"#.into()),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some("execution".into()),
            }),
            tags: HashMap::from([
                ("tag".into(), "value".into()),
                ("__durabletask.context.encoding".into(), "1".into()),
                ("__durabletask.context.field.tenant".into(), "north".into()),
                (
                    "__durabletask.context.instance_id".into(),
                    "instance".into(),
                ),
                (
                    "__durabletask.context.orchestration_name".into(),
                    "orchestrator".into(),
                ),
            ]),
            ..Default::default()
        })),
    };
    let call = event(Event::EntityOperationCalled(EntityOperationCalledEvent {
        request_id: "request".into(),
        operation: "add".into(),
        target_instance_id: Some("@counter@one".into()),
        input: Some("1".into()),
        ..Default::default()
    }));

    let start = reader.decode(&start.encode_to_vec()).unwrap();
    let call = reader.decode(&call.encode_to_vec()).unwrap();

    assert_eq!(start.event_id, 4);
    assert_eq!(start.timestamp.unwrap().to_string(), "2026-08-27T12:30:00Z");
    assert_eq!(
        start.user_tags(),
        HashMap::from([("tag".into(), "value".into())])
    );
    assert_eq!(
        start.context_fields(),
        HashMap::from([("tenant".into(), "north".into())])
    );
    assert_eq!(
        Payload::Input
            .read::<serde_json::Value>(Some(&start))
            .unwrap(),
        Some(json!({"value": 1}))
    );
    let Some(Event::ExecutionStarted(started)) = start.event_type else {
        panic!("expected ExecutionStarted");
    };
    let instance = started.orchestration_instance.unwrap();
    assert_eq!(instance.instance_id, "instance");
    assert_eq!(instance.execution_id.as_deref(), Some("execution"));

    assert_eq!(Payload::Input.read::<i32>(Some(&call)).unwrap(), Some(1));
    let Some(Event::EntityOperationCalled(entity)) = call.event_type else {
        panic!("expected EntityOperationCalled");
    };
    assert_eq!(entity.parent_instance_id.as_deref(), Some("instance"));
    assert_eq!(entity.parent_execution_id.as_deref(), Some("execution"));
    assert_eq!(entity.target_instance_id.as_deref(), Some("@counter@one"));
    assert_eq!(entity.request_id, "request");
    assert_eq!(entity.operation, "add");
}

#[test]
fn explicit_entity_parents_without_execution_start() {
    // Field 24 contains request ID and the two parent string wrappers (5 and 6).
    let bytes = b"\xc2\x01\x20\x0a\x07request\x2a\x08\x0a\x06parent\x32\x0b\x0a\x09execution";
    let record = HistoryReader::default().decode(bytes).unwrap();

    let Some(Event::EntityOperationCalled(entity)) = record.event_type else {
        panic!("expected EntityOperationCalled");
    };
    assert_eq!(entity.request_id, "request");
    assert_eq!(entity.parent_instance_id.as_deref(), Some("parent"));
    assert_eq!(entity.parent_execution_id.as_deref(), Some("execution"));
}

#[test]
fn explicit_parent_wins_and_a_new_start_clears_stale_identity() {
    let mut reader = HistoryReader::default();
    let mut start = event(Event::ExecutionStarted(ExecutionStartedEvent {
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "fallback".into(),
            execution_id: Some("current".into()),
        }),
        ..Default::default()
    }));
    let call = || {
        event(Event::EntityOperationCalled(EntityOperationCalledEvent {
            parent_instance_id: Some("explicit".into()),
            parent_execution_id: Some(String::new()),
            ..Default::default()
        }))
    };

    reader.resolve_parents(&mut start);
    let mut first = call();
    reader.resolve_parents(&mut first);
    let Some(Event::EntityOperationCalled(first)) = first.event_type else {
        panic!("expected first entity call");
    };
    assert_eq!(first.parent_instance_id.as_deref(), Some("explicit"));
    assert_eq!(first.parent_execution_id.as_deref(), Some("current"));

    reader.resolve_parents(&mut event(Event::ExecutionStarted(
        ExecutionStartedEvent::default(),
    )));
    let mut next = call();
    reader.resolve_parents(&mut next);
    let Some(Event::EntityOperationCalled(next)) = next.event_type else {
        panic!("expected next entity call");
    };
    assert_eq!(next.parent_execution_id.as_deref().unwrap_or_default(), "");
}

#[test]
fn rewind_and_embedded_state_keep_their_own_payloads() {
    let mut reader = HistoryReader::default();
    let rewind = HistoryEvent {
        event_id: 9,
        timestamp: None,
        event_type: Some(Event::ExecutionRewound(ExecutionRewoundEvent {
            reason: Some("retry".into()),
            name: Some("orchestrator".into()),
            version: Some("3.0".into()),
            instance_id: Some("instance".into()),
            parent_execution_id: Some("parent-execution".into()),
            input: Some(r#""input""#.into()),
            tags: HashMap::from([("tag".into(), "value".into())]),
            ..Default::default()
        })),
    };
    let state = event(Event::HistoryState(HistoryStateEvent {
        orchestration_state: Some(OrchestrationState {
            instance_id: "instance".into(),
            execution_id: Some("execution".into()),
            name: "orchestrator".into(),
            orchestration_status: OrchestrationStatus::Completed.into(),
            output: Some(r#""done""#.into()),
            completed_timestamp: Some(Timestamp::date_time(2026, 8, 27, 13, 0, 0).unwrap()),
            ..Default::default()
        }),
    }));

    let rewind = reader.decode(&rewind.encode_to_vec()).unwrap();
    let state = reader.decode(&state.encode_to_vec()).unwrap();

    assert_eq!(rewind.event_id, 9);
    assert_eq!(
        rewind.user_tags(),
        HashMap::from([("tag".into(), "value".into())])
    );
    assert_eq!(
        Payload::Input.read::<&str>(Some(&rewind)).unwrap(),
        Some("input")
    );
    let Some(Event::ExecutionRewound(rewound)) = rewind.event_type else {
        panic!("expected ExecutionRewound");
    };
    assert_eq!(rewound.reason.as_deref(), Some("retry"));
    assert_eq!(rewound.instance_id.as_deref(), Some("instance"));
    assert_eq!(
        rewound.parent_execution_id.as_deref(),
        Some("parent-execution")
    );
    assert_eq!(rewound.name.as_deref(), Some("orchestrator"));
    assert_eq!(rewound.version.as_deref(), Some("3.0"));

    assert_eq!(Payload::Result.read::<String>(Some(&state)).unwrap(), None);
    let Some(Event::HistoryState(snapshot)) = state.event_type else {
        panic!("expected HistoryState");
    };
    let state = snapshot.orchestration_state.unwrap();
    assert_eq!(state.execution_id.as_deref(), Some("execution"));
    assert_eq!(
        state.completed_timestamp.unwrap().to_string(),
        "2026-08-27T13:00:00Z"
    );
    assert_eq!(state.output.as_deref(), Some(r#""done""#));
    assert_eq!(state.decode_output::<&str>().unwrap(), Some("done"));
}

#[test]
fn timer_keeps_envelope_and_timer_ids_distinct() {
    // Envelope field 1 is 17. Field 13 contains TimerFired with field 2 set to 5.
    let event = HistoryReader::default()
        .decode(&[0x08, 17, 0x6a, 2, 0x10, 5])
        .unwrap();

    assert_eq!(event.event_id, 17);
    let Some(Event::TimerFired(timer)) = event.event_type else {
        panic!("expected TimerFired");
    };
    assert_eq!(timer.timer_id, 5);
}
