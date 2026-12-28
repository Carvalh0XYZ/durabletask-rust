//! Rewind history scenarios from Microsoft's durabletask-python test_build_rewind_result.py.

use durabletask::{
    build_rewind_result,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;

const INSTANCE: &str = "rewind-test-instance";
const OLD: &str = "original-exec-id";
const NEW: &str = "f72938baecd7498ea2f231a3bac6ee08";

fn record(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        timestamp: Some(Default::default()),
        event_type: Some(event),
    }
}

fn begin() -> HistoryEvent {
    record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
}

fn end() -> HistoryEvent {
    record(
        -1,
        Event::OrchestratorCompleted(OrchestratorCompletedEvent {}),
    )
}

fn start(name: &str, execution: &str, parent: Option<&str>) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        timestamp: None,
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            name: name.into(),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: INSTANCE.into(),
                execution_id: Some(execution.into()),
            }),
            parent_instance: parent.map(|id| ParentInstanceInfo {
                task_scheduled_id: 5,
                name: Some("parent_orch".into()),
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: "parent-instance".into(),
                    execution_id: Some(id.into()),
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}

fn schedule(id: i32, name: &str) -> HistoryEvent {
    record(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}

fn success(id: i32, result: &str) -> HistoryEvent {
    record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(result.into()),
        }),
    )
}

fn failure(message: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "builtins.RuntimeError".into(),
        error_message: message.into(),
        stack_trace: Some(String::new()),
        ..Default::default()
    }
}

fn failed(id: i32, message: &str) -> HistoryEvent {
    record(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(failure(message)),
        }),
    )
}

fn child(id: i32, name: &str, instance: &str) -> HistoryEvent {
    record(
        id,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: instance.into(),
            name: name.into(),
            ..Default::default()
        }),
    )
}

fn child_success(id: i32, result: &str) -> HistoryEvent {
    record(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: id,
            result: Some(result.into()),
        }),
    )
}

fn child_failed(id: i32, message: &str) -> HistoryEvent {
    record(
        -1,
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(failure(message)),
        }),
    )
}

fn completed(message: &str) -> HistoryEvent {
    record(
        -1,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Failed.into(),
            failure_details: Some(failure(message)),
            ..Default::default()
        }),
    )
}

fn request(
    past_events: Vec<HistoryEvent>,
    reason: &str,
    parent: Option<&str>,
) -> OrchestratorRequest {
    let rewind = HistoryEvent {
        event_id: -1,
        timestamp: None,
        event_type: Some(Event::ExecutionRewound(ExecutionRewoundEvent {
            reason: Some(reason.into()),
            parent_execution_id: parent.map(str::to_owned),
            ..Default::default()
        })),
    };
    OrchestratorRequest {
        instance_id: INSTANCE.into(),
        past_events,
        new_events: vec![begin(), rewind],
        ..Default::default()
    }
}

// Each scenario specifies the surviving committed events in order. Both
// incoming events must then appear unchanged, including the audit reason.
fn check(input: OrchestratorRequest, mut expected: Vec<HistoryEvent>) {
    let original = input.clone();
    expected.extend_from_slice(&original.new_events);

    let result = build_rewind_result(&input, NEW).unwrap();
    let bytes = result.encode_to_vec();
    let response = OrchestratorResponse::decode(bytes.as_slice()).unwrap();

    assert_eq!(input, original);
    assert_eq!(response.instance_id, INSTANCE);
    assert_eq!(response.custom_status, None);
    let [action] = response.actions.as_slice() else {
        panic!("expected exactly one rewind action")
    };
    assert_eq!(action.id, -1);
    let Some(Action::RewindOrchestration(rewind)) = &action.orchestrator_action_type else {
        panic!("expected rewindOrchestration")
    };
    assert_eq!(rewind.new_history, expected);
}

fn single_failure(started: HistoryEvent, activity: &str, message: &str) -> Vec<HistoryEvent> {
    vec![
        begin(),
        started,
        schedule(1, activity),
        failed(1, message),
        end(),
        completed(message),
    ]
}

#[test]
fn fresh_execution_keeps_start_fields_and_removes_failed_activity() {
    for (name, activity, message) in [
        ("my_orch", "my_activity", "boom"),
        ("preserve_me", "act", "fail"),
        ("orch", "my_act", "boom"),
        ("orch", "act", "fail"),
    ] {
        let past = single_failure(start(name, OLD, None), activity, message);
        check(
            request(past, "retry", None),
            vec![begin(), start(name, NEW, None), end()],
        );
    }
}

#[test]
fn rewind_preserves_the_audit_reason() {
    let past = single_failure(start("orch", OLD, None), "act", "fail");
    check(
        request(past, "rewind reason", None),
        vec![begin(), start("orch", NEW, None), end()],
    );
}

#[test]
fn parent_execution_changes_only_for_a_child_with_a_replacement() {
    for (old, replacement, expected, reason, message) in [
        (
            Some("parent-old-exec-id"),
            Some("parent-new-exec-id"),
            Some("parent-new-exec-id"),
            "parent rewind",
            "child fail",
        ),
        (
            Some("parent-exec-id-unchanged"),
            None,
            Some("parent-exec-id-unchanged"),
            "top-level rewind",
            "fail",
        ),
        (Some("keep"), Some(""), Some("keep"), "empty parent", "fail"),
        (None, Some("parent-new-exec-id"), None, "no parent", "fail"),
    ] {
        let past = single_failure(start("child_orch", OLD, old), "child_act", message);
        check(
            request(past, reason, replacement),
            vec![begin(), start("child_orch", NEW, expected), end()],
        );
    }
}

#[test]
fn failed_schedule_and_result_can_span_turns() {
    let past = vec![
        begin(),
        start("orch", OLD, None),
        schedule(1, "act"),
        end(),
        begin(),
        failed(1, "fail"),
        end(),
        completed("fail"),
    ];
    check(
        request(past, "retry", None),
        vec![begin(), start("orch", NEW, None), end(), begin(), end()],
    );
}

#[test]
fn successful_activity_retains_both_schedule_and_output() {
    let past = vec![
        begin(),
        start("orch", OLD, None),
        schedule(1, "good_act"),
        success(1, r#""ok""#),
        end(),
        begin(),
        schedule(2, "bad_act"),
        failed(2, "fail"),
        end(),
        completed("fail"),
    ];
    check(
        request(past, "retry", None),
        vec![
            begin(),
            start("orch", NEW, None),
            schedule(1, "good_act"),
            success(1, r#""ok""#),
            end(),
            begin(),
            end(),
        ],
    );
}

#[test]
fn failed_child_retains_creation_for_recursive_rewind() {
    let past = vec![
        begin(),
        start("parent_orch", OLD, None),
        child(1, "child_orch", "child-id"),
        end(),
        begin(),
        child_failed(1, "child exploded"),
        end(),
        completed("child exploded"),
    ];
    check(
        request(past, "rewind child", None),
        vec![
            begin(),
            start("parent_orch", NEW, None),
            child(1, "child_orch", "child-id"),
            end(),
            begin(),
            end(),
        ],
    );
}

#[test]
fn successful_child_retains_output_beside_a_failed_sibling() {
    let past = vec![
        begin(),
        start("parent_orch", OLD, None),
        child(1, "child_ok", "child-ok-id"),
        end(),
        begin(),
        child_success(1, r#""child result""#),
        child(2, "child_fail", "child-fail-id"),
        end(),
        begin(),
        child_failed(2, "fail"),
        end(),
        completed("fail"),
    ];
    check(
        request(past, "retry", None),
        vec![
            begin(),
            start("parent_orch", NEW, None),
            child(1, "child_ok", "child-ok-id"),
            end(),
            begin(),
            child_success(1, r#""child result""#),
            child(2, "child_fail", "child-fail-id"),
            end(),
            begin(),
            end(),
        ],
    );
}

#[test]
fn mixed_rewind_preserves_history_order_and_successful_siblings() {
    let past = vec![
        begin(),
        start("complex_orch", OLD, None),
        schedule(1, "good_activity"),
        success(1, r#""good""#),
        child(2, "child_ok", "child-ok-id"),
        end(),
        begin(),
        child_success(2, r#""child ok result""#),
        schedule(3, "bad_activity"),
        failed(3, "act fail"),
        end(),
        begin(),
        child(4, "child_fail", "child-fail-id"),
        end(),
        begin(),
        child_failed(4, "sub orch fail"),
        end(),
        completed("overall fail"),
    ];
    check(
        request(past, "fix everything", None),
        vec![
            begin(),
            start("complex_orch", NEW, None),
            schedule(1, "good_activity"),
            success(1, r#""good""#),
            child(2, "child_ok", "child-ok-id"),
            end(),
            begin(),
            child_success(2, r#""child ok result""#),
            end(),
            begin(),
            child(4, "child_fail", "child-fail-id"),
            end(),
            begin(),
            end(),
        ],
    );
}

#[test]
fn rejects_reused_ids_and_incomplete_requests() {
    let past = single_failure(start("orch", OLD, None), "act", "fail");
    let mut input = request(past, "retry", None);
    assert!(build_rewind_result(&input, "").is_err());
    assert!(build_rewind_result(&input, OLD).is_err());
    input.execution_id = Some(NEW.into());
    assert!(build_rewind_result(&input, NEW).is_err());
    input.execution_id = None;
    input.requires_history_streaming = true;
    assert!(build_rewind_result(&input, NEW).is_err());
    input.requires_history_streaming = false;
    input.new_events.pop();
    assert!(build_rewind_result(&input, NEW).is_err());
    input.new_events.push(end());
    assert!(build_rewind_result(&input, NEW).is_err());
}

#[test]
fn rewind_keeps_start_metadata_and_unrelated_timer_records() {
    let mut started = start("orch", OLD, None);
    let Some(Event::ExecutionStarted(info)) = &mut started.event_type else {
        panic!("missing start fixture")
    };
    info.version = Some("v1".into());
    info.input = Some(r#"{"amount":12}"#.into());
    info.tags.insert("k".into(), "v".into());
    let deadline = prost_types::Timestamp {
        seconds: 123,
        nanos: 456,
    };
    let timer = record(
        2,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(deadline),
        }),
    );
    let fired = record(
        -1,
        Event::TimerFired(TimerFiredEvent {
            fire_at: Some(deadline),
            timer_id: 2,
        }),
    );
    let past = vec![
        begin(),
        started,
        schedule(1, "act"),
        failed(1, "fail"),
        timer.clone(),
        end(),
        begin(),
        fired.clone(),
        end(),
        completed("fail"),
    ];
    let expected_start = HistoryEvent {
        event_id: -1,
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            name: "orch".into(),
            version: Some("v1".into()),
            input: Some(r#"{"amount":12}"#.into()),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: INSTANCE.into(),
                execution_id: Some(NEW.into()),
            }),
            tags: [("k".into(), "v".into())].into(),
            ..Default::default()
        })),
        ..Default::default()
    };
    check(
        request(past, "retry", None),
        vec![begin(), expected_start, timer, end(), begin(), fired, end()],
    );
}

#[path = "rewind/worker.rs"]
mod worker;
