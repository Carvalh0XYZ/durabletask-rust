//! History dictionaries from Microsoft's durabletask-python test_history_serialization.py.

use durabletask::wire::{history_event::EventType as Event, *};
use prost::Message;
use prost_types::Timestamp;
use serde_json::{Value, json};

fn event(id: i32, kind: impl Into<Option<Event>>) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(Timestamp::date_time_nanos(2025, 1, 2, 3, 4, 5, 678_901_000).unwrap()),
        event_type: kind.into(),
    }
}

fn fire_at() -> Timestamp {
    Timestamp::date_time(2025, 6, 7, 8, 9, 10).unwrap()
}

#[expect(deprecated, reason = "the Python history fixture includes spanID")]
fn trace() -> TraceContext {
    TraceContext {
        trace_parent: "00-trace-span-01".into(),
        span_id: "span-id".into(),
        trace_state: Some("state=1".into()),
    }
}

fn parent() -> ParentInstanceInfo {
    ParentInstanceInfo {
        task_scheduled_id: 7,
        name: Some("ParentOrch".into()),
        version: Some("2.0".into()),
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "parent-instance".into(),
            execution_id: Some("parent-execution".into()),
        }),
    }
}

// Check the ordered serializer directly. Comparing JSON values alone loses field order.
fn check(id: i32, kind: impl Into<Option<Event>>, fields: &str) {
    let bytes = event(id, kind).encode_to_vec();
    let decoded = HistoryEvent::decode(bytes.as_slice()).unwrap();
    let expected =
        format!(r#"{{"event_id":{id},"timestamp":"2025-01-02T03:04:05.678901+00:00"{fields}}}"#);

    assert_eq!(serde_json::to_string(&decoded).unwrap(), expected);
    let dict = decoded.to_dict().unwrap();
    assert_eq!(dict, serde_json::from_str::<Value>(&expected).unwrap());
    serde_json::to_string(&dict).unwrap();
}

#[test]
fn base_and_orchestrator_markers_only_have_inherited_fields() {
    check(0, None, "");
    check(
        -1,
        Event::OrchestratorStarted(OrchestratorStartedEvent {}),
        "",
    );
    check(
        -1,
        Event::OrchestratorCompleted(OrchestratorCompletedEvent {}),
        "",
    );
}

#[test]
fn execution_start_preserves_absent_fields() {
    check(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "Bare".into(),
            ..Default::default()
        }),
        concat!(
            r#","name":"Bare","version":null,"input":null,"orchestration_instance":null,"#,
            r#""parent_instance":null,"scheduled_start_timestamp":null,"#,
            r#""parent_trace_context":null,"orchestration_span_id":null,"tags":null"#
        ),
    );
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "MyOrch".into(),
            ..Default::default()
        }),
    );
    let dict = start.to_dict().unwrap();
    for key in ["version", "parent_instance", "tags"] {
        assert_eq!(dict.get(key), Some(&Value::Null));
    }
}

#[test]
fn parent_contains_nested_orchestration_instance() {
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "MyOrch".into(),
            parent_instance: Some(parent()),
            ..Default::default()
        }),
    );
    let dict = start.to_dict().unwrap();
    assert_eq!(
        dict["parent_instance"],
        json!({
            "task_scheduled_id": 7,
            "name": "ParentOrch",
            "version": "2.0",
            "orchestration_instance": {
                "instance_id": "parent-instance", "execution_id": "parent-execution"
            }
        })
    );
}

#[test]
fn scheduled_start_from_protobuf_is_utc() {
    // The Python sample constructs a naive datetime. A protobuf Timestamp is always UTC.
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "MyOrch".into(),
            version: Some("1.0".into()),
            input: Some(r#""hello""#.into()),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "inst".into(),
                execution_id: Some("exec".into()),
            }),
            parent_instance: Some(parent()),
            scheduled_start_timestamp: Some(
                Timestamp::date_time(2024, 12, 31, 23, 59, 58).unwrap(),
            ),
            parent_trace_context: Some(trace()),
            orchestration_span_id: Some("orch-span".into()),
            tags: [("k".into(), "v".into()), ("k2".into(), "v2".into())].into(),
        }),
    );
    let dict = start.to_dict().unwrap();
    assert_eq!(
        dict["scheduled_start_timestamp"],
        "2024-12-31T23:59:58+00:00"
    );
    assert_eq!(dict["orchestration_span_id"], "orch-span");
    assert_eq!(
        dict["orchestration_instance"],
        json!({"instance_id":"inst","execution_id":"exec"})
    );
    assert_eq!(dict["tags"], json!({"k":"v","k2":"v2"}));
    serde_json::to_string(&dict).unwrap();
}

#[test]
fn completion_and_termination_keep_status_and_recursion_types() {
    check(
        -1,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: 1,
            ..Default::default()
        }),
        r#","orchestration_status":1,"result":null,"failure_details":null"#,
    );
    check(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(r#""bye""#.into()),
            recurse: true,
        }),
        r#","input":"\"bye\"","recurse":true"#,
    );
    check(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent::default()),
        r#","input":null,"recurse":false"#,
    );
}

#[test]
fn rewind_preserves_parent_trace_and_tags() {
    check(
        -1,
        Event::ExecutionRewound(ExecutionRewoundEvent {
            reason: Some("manual".into()),
            parent_execution_id: Some("exec".into()),
            instance_id: Some("inst".into()),
            parent_trace_context: Some(trace()),
            name: Some("MyOrch".into()),
            version: Some("1.0".into()),
            input: Some(r#""hello""#.into()),
            parent_instance: Some(parent()),
            tags: [("r".into(), "w".into())].into(),
        }),
        concat!(
            r#","reason":"manual","parent_execution_id":"exec","instance_id":"inst","#,
            r#""parent_trace_context":{"trace_parent":"00-trace-span-01","span_id":"span-id","trace_state":"state=1"},"#,
            r#""name":"MyOrch","version":"1.0","input":"\"hello\"","#,
            r#""parent_instance":{"task_scheduled_id":7,"name":"ParentOrch","version":"2.0","#,
            r#""orchestration_instance":{"instance_id":"parent-instance","execution_id":"parent-execution"}},"#,
            r#""tags":{"r":"w"}"#
        ),
    );
    check(
        -1,
        Event::ExecutionRewound(ExecutionRewoundEvent::default()),
        concat!(
            r#","reason":null,"parent_execution_id":null,"instance_id":null,"parent_trace_context":null,"#,
            r#""name":null,"version":null,"input":null,"parent_instance":null,"tags":null"#
        ),
    );
}

#[test]
fn task_fields_follow_declaration_order() {
    check(
        1,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "A".into(),
            version: Some("1".into()),
            input: Some("2".into()),
            parent_trace_context: Some(trace()),
            tags: [("k".into(), "v".into())].into(),
        }),
        concat!(
            r#","name":"A","version":"1","input":"2","#,
            r#""parent_trace_context":{"trace_parent":"00-trace-span-01","span_id":"span-id","trace_state":"state=1"},"#,
            r#""tags":{"k":"v"}"#
        ),
    );
}

#[test]
fn activity_payloads_remain_encoded_strings() {
    check(
        1,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "MyActivity".into(),
            version: Some("1.2.3".into()),
            input: Some("42".into()),
            parent_trace_context: Some(trace()),
            tags: [("t".into(), "v".into())].into(),
        }),
        concat!(
            r#","name":"MyActivity","version":"1.2.3","input":"42","#,
            r#""parent_trace_context":{"trace_parent":"00-trace-span-01","span_id":"span-id","trace_state":"state=1"},"#,
            r#""tags":{"t":"v"}"#
        ),
    );
    check(
        1,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "Bare".into(),
            ..Default::default()
        }),
        r#","name":"Bare","version":null,"input":null,"parent_trace_context":null,"tags":null"#,
    );
    check(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 1,
            result: Some("43".into()),
        }),
        r#","task_scheduled_id":1,"result":"43""#,
    );
    check(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 1,
            failure_details: None,
        }),
        r#","task_scheduled_id":1,"failure_details":null"#,
    );
}

#[test]
fn child_keeps_instance_id_and_literal_null_input() {
    check(
        2,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: "child".into(),
            name: "ChildOrch".into(),
            version: Some("9".into()),
            input: Some("null".into()),
            parent_trace_context: Some(trace()),
            tags: [("x".into(), "y".into())].into(),
        }),
        concat!(
            r#","instance_id":"child","name":"ChildOrch","version":"9","input":"null","#,
            r#""parent_trace_context":{"trace_parent":"00-trace-span-01","span_id":"span-id","trace_state":"state=1"},"#,
            r#""tags":{"x":"y"}"#
        ),
    );
    check(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 2,
            result: Some(r#""ok""#.into()),
        }),
        r#","task_scheduled_id":2,"result":"\"ok\"""#,
    );
}

#[test]
fn completion_events_embed_the_history_failure_fields() {
    let failure = || {
        Some(TaskFailureDetails {
            error_message: "boom".into(),
            error_type: "RuntimeError".into(),
            stack_trace: Some("Traceback...".into()),
            ..Default::default()
        })
    };
    let fields = concat!(
        r#","failure_details":{"message":"boom","error_type":"RuntimeError","#,
        r#""stack_trace":"Traceback...","inner_failure":null,"properties":null}"#
    );
    check(
        -1,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: 3,
            result: Some(r#""done""#.into()),
            failure_details: failure(),
        }),
        &format!(r#","orchestration_status":3,"result":"\"done\""{fields}"#),
    );
    check(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 1,
            failure_details: failure(),
        }),
        &format!(r#","task_scheduled_id":1{fields}"#),
    );
    check(
        -1,
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: 2,
            failure_details: failure(),
        }),
        &format!(r#","task_scheduled_id":2{fields}"#),
    );
    check(
        -1,
        Event::EntityOperationFailed(EntityOperationFailedEvent {
            request_id: "req-2".into(),
            failure_details: failure(),
        }),
        &format!(r#","request_id":"req-2"{fields}"#),
    );
}

#[test]
fn timers_use_isoformat_for_both_timestamps() {
    check(
        3,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(fire_at()),
        }),
        r#","fire_at":"2025-06-07T08:09:10+00:00""#,
    );
    for id in [-1, 5] {
        check(
            id,
            Event::TimerFired(TimerFiredEvent {
                fire_at: Some(fire_at()),
                timer_id: 3,
            }),
            r#","fire_at":"2025-06-07T08:09:10+00:00","timer_id":3"#,
        );
    }
}

#[test]
fn timestamp_precision_matches_python_and_invalid_values_fail() {
    let mut base = event(0, None);
    base.timestamp = Some(Timestamp {
        seconds: 0,
        nanos: 123_000_999,
    });
    assert_eq!(
        base.to_dict().unwrap()["timestamp"],
        "1970-01-01T00:00:00.123000+00:00"
    );
    for (seconds, nanos) in [
        (0, -1),
        (0, 1_000_000_000),
        (253_402_300_800, 0),
        (-62_135_596_801, 0),
    ] {
        base.timestamp = Some(Timestamp { seconds, nanos });
        assert!(base.to_dict().is_err());
    }
}

#[test]
fn sent_and_raised_events_distinguish_data_and_absence() {
    check(
        4,
        Event::EventSent(EventSentEvent {
            instance_id: "other".into(),
            name: "Ping".into(),
            input: Some(r#""data""#.into()),
        }),
        r#","instance_id":"other","name":"Ping","input":"\"data\"""#,
    );
    check(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: "Pong".into(),
            input: Some(r#""data""#.into()),
        }),
        r#","name":"Pong","input":"\"data\"""#,
    );
    check(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: "Pong".into(),
            input: None,
        }),
        r#","name":"Pong","input":null"#,
    );
    check(
        -1,
        Event::GenericEvent(GenericEvent {
            data: Some("some data".into()),
        }),
        r#","data":"some data""#,
    );
}

#[test]
fn empty_history_state_is_an_object() {
    check(
        -1,
        Event::HistoryState(HistoryStateEvent {
            orchestration_state: Some(Default::default()),
        }),
        r#","orchestration_state":{}"#,
    );
}

#[test]
fn control_events_keep_optional_inputs() {
    check(
        -1,
        Event::ContinueAsNew(ContinueAsNewEvent {
            input: Some(r#""again""#.into()),
        }),
        r#","input":"\"again\"""#,
    );
    check(
        -1,
        Event::ExecutionSuspended(ExecutionSuspendedEvent {
            input: Some(r#""why""#.into()),
        }),
        r#","input":"\"why\"""#,
    );
    check(
        -1,
        Event::ExecutionResumed(ExecutionResumedEvent { input: None }),
        r#","input":null"#,
    );
}

#[test]
fn entity_requests_keep_scheduling_and_routing_fields() {
    check(
        -1,
        Event::EntityOperationSignaled(EntityOperationSignaledEvent {
            request_id: "req-1".into(),
            operation: "op".into(),
            scheduled_time: Some(fire_at()),
            input: Some(r#""payload""#.into()),
            target_instance_id: Some("@entity@key".into()),
            ..Default::default()
        }),
        concat!(
            r#","request_id":"req-1","operation":"op","scheduled_time":"2025-06-07T08:09:10+00:00","#,
            r#""input":"\"payload\"","target_instance_id":"@entity@key""#
        ),
    );
    check(
        -1,
        Event::EntityOperationSignaled(EntityOperationSignaledEvent {
            request_id: "req-1".into(),
            operation: "op".into(),
            ..Default::default()
        }),
        r#","request_id":"req-1","operation":"op","scheduled_time":null,"input":null,"target_instance_id":null"#,
    );
    check(
        -1,
        Event::EntityOperationCalled(EntityOperationCalledEvent {
            request_id: "req-2".into(),
            operation: "op".into(),
            scheduled_time: Some(fire_at()),
            input: Some(r#""payload""#.into()),
            parent_instance_id: Some("parent".into()),
            parent_execution_id: Some("exec".into()),
            target_instance_id: Some("@entity@key".into()),
            ..Default::default()
        }),
        concat!(
            r#","request_id":"req-2","operation":"op","scheduled_time":"2025-06-07T08:09:10+00:00","#,
            r#""input":"\"payload\"","parent_instance_id":"parent","parent_execution_id":"exec","#,
            r#""target_instance_id":"@entity@key""#
        ),
    );
    check(
        -1,
        Event::EntityOperationCompleted(EntityOperationCompletedEvent {
            request_id: "req-2".into(),
            output: Some(r#""result""#.into()),
        }),
        r#","request_id":"req-2","output":"\"result\"""#,
    );
}

#[test]
fn entity_locks_keep_position_and_empty_lists() {
    check(
        -1,
        Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: "cs-1".into(),
            lock_set: vec!["@a@1".into(), "@b@2".into()],
            position: 0,
            parent_instance_id: Some("parent".into()),
            ..Default::default()
        }),
        r#","critical_section_id":"cs-1","lock_set":["@a@1","@b@2"],"position":0,"parent_instance_id":"parent""#,
    );
    check(
        -1,
        Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: "cs-1".into(),
            position: 1,
            ..Default::default()
        }),
        r#","critical_section_id":"cs-1","lock_set":[],"position":1,"parent_instance_id":null"#,
    );
    check(
        -1,
        Event::EntityLockGranted(EntityLockGrantedEvent {
            critical_section_id: "cs-1".into(),
        }),
        r#","critical_section_id":"cs-1""#,
    );
    check(
        -1,
        Event::EntityUnlockSent(EntityUnlockSentEvent {
            critical_section_id: "cs-1".into(),
            parent_instance_id: Some("parent".into()),
            target_instance_id: Some("@entity@key".into()),
        }),
        r#","critical_section_id":"cs-1","parent_instance_id":"parent","target_instance_id":"@entity@key""#,
    );
}

#[test]
fn exported_tags_are_independent() {
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "MyOrch".into(),
            tags: [("k".into(), "v".into())].into(),
            ..Default::default()
        }),
    );
    let mut dict = start.to_dict().unwrap();
    assert_eq!(dict["tags"], json!({"k":"v"}));
    dict["tags"]["k"] = json!("mutated");
    let Some(Event::ExecutionStarted(original)) = start.event_type else {
        panic!("expected execution start")
    };
    assert_eq!(original.tags.len(), 1);
    assert_eq!(original.tags["k"], "v");
}

#[test]
fn exported_lock_set_is_independent() {
    let locks = event(
        -1,
        Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: "cs".into(),
            lock_set: vec!["@a@1".into(), "@b@2".into()],
            position: 0,
            ..Default::default()
        }),
    );
    let mut dict = locks.to_dict().unwrap();
    assert_eq!(dict["lock_set"], json!(["@a@1", "@b@2"]));
    dict["lock_set"].as_array_mut().unwrap().clear();
    let Some(Event::EntityLockRequested(original)) = locks.event_type else {
        panic!("expected lock request")
    };
    assert_eq!(original.lock_set, ["@a@1", "@b@2"]);
}

// The Python history model accepts free-form fields alongside the state
// represented by the service. Exercise the SDK export on a real state event.
fn state_event(state: OrchestrationState) -> HistoryEvent {
    let record = event(
        -1,
        Event::HistoryState(HistoryStateEvent {
            orchestration_state: Some(state),
        }),
    );
    HistoryEvent::decode(record.encode_to_vec().as_slice()).unwrap()
}

fn check_state_value(value: Value, expected: &str) {
    let record = state_event(OrchestrationState::default());
    let fields = serde_json::Map::from_iter([("value".into(), value)]);
    let export = record.with_state_fields(&fields).unwrap();

    assert_eq!(serde_json::to_string(&export).unwrap(), expected);
    let actual = serde_json::to_value(&export).unwrap();
    assert_eq!(actual, serde_json::from_str::<Value>(expected).unwrap());
}

#[test]
fn plain_dictionary_survives_history_export() {
    check_state_value(
        json!({"plain": 1}),
        concat!(
            r#"{"event_id":-1,"timestamp":"2025-01-02T03:04:05.678901+00:00","#,
            r#""orchestration_state":{"value":{"plain":1}}}"#
        ),
    );
}

#[test]
fn plain_list_keeps_integer_string_and_null() {
    check_state_value(
        json!([1, "x", null]),
        concat!(
            r#"{"event_id":-1,"timestamp":"2025-01-02T03:04:05.678901+00:00","#,
            r#""orchestration_state":{"value":[1,"x",null]}}"#
        ),
    );
}

#[test]
fn populated_state_uses_protobuf_json_inside_the_history_envelope() {
    use prost_types::{ListValue, Struct, Value as ProtoValue, value::Kind};

    let properties = Kind::StructValue(Struct {
        fields: [(
            "items".into(),
            Kind::ListValue(ListValue {
                values: vec![
                    ProtoValue::from(Kind::NullValue(0)),
                    Kind::BoolValue(true).into(),
                    Kind::NumberValue(1.5).into(),
                    Kind::StringValue("x".into()).into(),
                ],
            })
            .into(),
        )]
        .into(),
    });
    let record = state_event(OrchestrationState {
        instance_id: "abc".into(),
        name: "MyOrch".into(),
        version: Some(String::new()),
        orchestration_status: OrchestrationStatus::Failed.into(),
        scheduled_start_timestamp: Some(fire_at()),
        created_timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 123_456_789,
        }),
        last_updated_timestamp: Some(Timestamp {
            seconds: 1,
            nanos: 123_000_000,
        }),
        input: Some("42".into()),
        output: Some("null".into()),
        custom_status: Some(r#""busy""#.into()),
        failure_details: Some(TaskFailureDetails {
            error_type: "RuntimeError".into(),
            error_message: "boom".into(),
            stack_trace: Some("Traceback...".into()),
            inner_failure: Some(Box::new(TaskFailureDetails {
                error_message: "nested failure".into(),
                ..Default::default()
            })),
            is_non_retriable: true,
            properties: [("nested".into(), properties.into())].into(),
        }),
        execution_id: Some("run".into()),
        completed_timestamp: Some(Timestamp {
            seconds: 2,
            nanos: 678_901_000,
        }),
        parent_instance_id: Some("parent".into()),
        tags: [("a".into(), "1".into()), ("b".into(), "2".into())].into(),
    });

    let expected = json!({
        "event_id": -1, "timestamp": "2025-01-02T03:04:05.678901+00:00",
        "orchestration_state": {
            "instanceId": "abc", "name": "MyOrch", "version": "",
            "orchestrationStatus": "ORCHESTRATION_STATUS_FAILED",
            "scheduledStartTimestamp": "2025-06-07T08:09:10Z",
            "createdTimestamp": "1970-01-01T00:00:00.123456789Z",
            "lastUpdatedTimestamp": "1970-01-01T00:00:01.123Z",
            "input": "42", "output": "null", "customStatus": "\"busy\"",
            "failureDetails": {
                "errorType": "RuntimeError", "errorMessage": "boom",
                "stackTrace": "Traceback...", "innerFailure": {"errorMessage": "nested failure"},
                "isNonRetriable": true, "properties": {"nested": {"items": [null, true, 1.5, "x"]}}
            },
            "executionId": "run", "completedTimestamp": "1970-01-01T00:00:02.678901Z",
            "parentInstanceId": "parent", "tags": {"a": "1", "b": "2"}
        }
    });
    assert_eq!(record.to_dict().unwrap(), expected);

    let fields = serde_json::Map::from_iter([("history".into(), json!([{"eventId": 1}]))]);
    let mut combined = serde_json::to_value(record.with_state_fields(&fields).unwrap()).unwrap();
    let history = combined["orchestration_state"]
        .as_object_mut()
        .unwrap()
        .remove("history");
    assert_eq!(history, Some(json!([{"eventId": 1}])));
    assert_eq!(combined, expected);

    let collision = serde_json::Map::from_iter([("tags".into(), json!({}))]);
    assert!(record.with_state_fields(&collision).is_err());
    assert!(event(0, None).with_state_fields(&fields).is_err());
    assert_eq!(record.to_dict().unwrap(), expected);
}

#[test]
fn state_defaults_unknown_codes_and_invalid_values_are_distinct() {
    let unknown = state_event(OrchestrationState {
        orchestration_status: 99,
        ..Default::default()
    });
    assert_eq!(
        unknown.to_dict().unwrap()["orchestration_state"],
        json!({"orchestrationStatus": 99})
    );

    let invalid_time = state_event(OrchestrationState {
        created_timestamp: Some(Timestamp {
            seconds: 0,
            nanos: -1,
        }),
        ..Default::default()
    });
    assert!(invalid_time.to_dict().is_err());

    let nonfinite = state_event(OrchestrationState {
        failure_details: Some(TaskFailureDetails {
            properties: [(
                "bad".into(),
                prost_types::value::Kind::NumberValue(f64::NAN).into(),
            )]
            .into(),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert!(nonfinite.to_dict().is_err());
}
