//! Adapted from Microsoft's durabletask-go/task/rewind_test.go (Apache-2.0).
use durabletask::{
    ClientError, Context, Retry, Workflow,
    history_events::try_rewind,
    replay_turn,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use serde_json::Value;
use std::time::Duration;

fn record(event_id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        timestamp: Some(Default::default()),
        event_type: Some(kind),
    }
}

fn begin() -> HistoryEvent {
    record(-1, Event::OrchestratorStarted(Default::default()))
}
fn marker(parent: Option<&str>) -> HistoryEvent {
    record(
        -1,
        Event::ExecutionRewound(ExecutionRewoundEvent {
            reason: Some("dependency repaired".into()),
            parent_execution_id: parent.map(str::to_owned),
            ..Default::default()
        }),
    )
}
fn start(parent_instance: Option<ParentInstanceInfo>) -> HistoryEvent {
    record(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "workflow".into(),
            version: Some("1".into()),
            parent_instance,
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some("original".into()),
            }),
            ..Default::default()
        }),
    )
}
fn schedule(id: i32, name: &str) -> HistoryEvent {
    record(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            version: Some("1".into()),
            ..Default::default()
        }),
    )
}
fn success(id: i32) -> HistoryEvent {
    record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(r#""kept""#.into()),
        }),
    )
}
fn failed(id: i32) -> HistoryEvent {
    record(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(TaskFailureDetails {
                error_message: "handled".into(),
                ..Default::default()
            }),
        }),
    )
}
fn completed() -> HistoryEvent {
    record(
        10,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Failed.into(),
            failure_details: Some(TaskFailureDetails {
                error_message: "unavailable".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
}
fn request(past_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        past_events,
        new_events: vec![begin(), marker(None)],
        ..Default::default()
    }
}
fn replacement(req: &OrchestratorRequest) -> Vec<HistoryEvent> {
    let response = try_rewind(req).unwrap().unwrap();
    assert_eq!(response.instance_id, "instance");
    assert!(response.custom_status.is_none());
    assert!(response.num_events_processed.is_none());
    assert_eq!(response.actions.len(), 1);
    let action = response.actions.into_iter().next().unwrap();
    assert_eq!(action.id, -1);
    let Some(Action::RewindOrchestration(rewind)) = action.orchestrator_action_type else {
        panic!("expected replacement")
    };
    rewind.new_history
}

#[test]
fn child_parent_identity() {
    let old = ParentInstanceInfo {
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "parent".into(),
            execution_id: Some("old".into()),
        }),
        ..Default::default()
    };
    for (parent, change, expected) in [
        (Some(old.clone()), Some("new-parent"), Some("new-parent")),
        (Some(old), None, Some("old")),
        (
            Some(ParentInstanceInfo::default()),
            Some("new-parent"),
            Some("new-parent"),
        ),
        (None, Some("new-parent"), None),
    ] {
        let parent_instance_id = parent.as_ref().map(|p| {
            p.orchestration_instance
                .as_ref()
                .map_or("", |id| id.instance_id.as_str())
                .to_owned()
        });
        let mut req = request(vec![start(parent), completed()]);
        req.new_events[1] = marker(change);
        let before = req.clone();
        let history = replacement(&req);
        let Some(Event::ExecutionStarted(child)) = &history[0].event_type else {
            panic!("missing start")
        };
        assert_eq!(child.parent_instance.is_some(), expected.is_some());
        let identity = child
            .parent_instance
            .as_ref()
            .and_then(|p| p.orchestration_instance.as_ref());
        assert_eq!(identity.and_then(|id| id.execution_id.as_deref()), expected);
        assert_eq!(
            identity.map(|id| id.instance_id.as_str()),
            parent_instance_id.as_deref()
        );
        assert_eq!(req, before);
    }
}

#[test]
fn invalid_marker_batches_fail_before_dispatch() {
    for batch in [
        vec![marker(None)],
        vec![marker(None), begin()],
        vec![HistoryEvent::default(), marker(None)],
        vec![success(0), marker(None)],
        vec![
            begin(),
            marker(None),
            record(-1, Event::EventRaised(Default::default())),
        ],
    ] {
        let mut req = request(vec![completed()]);
        req.new_events = batch;
        let error = try_rewind(&req).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("rewind requires exactly two new events")
        );
    }
    let mut prior = request(vec![marker(None), completed()]);
    prior.new_events.clear();
    assert!(try_rewind(&prior).unwrap().is_none());
    let mut wake = request(vec![]);
    wake.new_events = vec![marker(None)];
    assert!(try_rewind(&wake).unwrap().is_none());
}

fn reject(events: Vec<HistoryEvent>, reason: &str) {
    let mut past = vec![begin(), start(None)];
    past.extend(events);
    past.push(completed());
    let req = request(past);
    let before = req.clone();
    let error = try_rewind(&req).unwrap_err();
    assert_eq!(
        error.downcast_ref(),
        Some(&ClientError::FeatureNotSupported)
    );
    assert!(
        error
            .to_string()
            .contains("cannot safely rewind this history")
    );
    assert!(error.to_string().contains(reason));
    assert!(
        !error
            .to_string()
            .contains("not supported by Durable Task Scheduler")
    );
    assert_eq!(req, before);
}

#[test]
fn handled_activity_with_later_terminal_failure() {
    reject(
        vec![
            schedule(0, "handled"),
            failed(0),
            schedule(1, "good"),
            success(1),
            schedule(2, "terminal"),
            failed(2),
        ],
        "durable events",
    );
}

#[test]
fn handled_activity_before_local_error() {
    reject(
        vec![
            schedule(0, "handled"),
            failed(0),
            schedule(1, "good"),
            success(1),
        ],
        "durable events",
    );
}

#[test]
fn handled_child_before_success() {
    reject(
        vec![
            record(
                0,
                Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                    instance_id: "child".into(),
                    name: "child".into(),
                    ..Default::default()
                }),
            ),
            record(
                -1,
                Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                    task_scheduled_id: 0,
                    failure_details: None,
                }),
            ),
            schedule(1, "good"),
            success(1),
        ],
        "durable events",
    );
}

#[test]
fn concurrent_result_after_failure() {
    reject(
        vec![
            schedule(0, "bad"),
            schedule(1, "good"),
            failed(0),
            success(1),
        ],
        "durable events",
    );
}

#[test]
fn concurrent_second_failure() {
    reject(
        vec![
            schedule(0, "bad"),
            schedule(1, "also-bad"),
            failed(0),
            failed(1),
        ],
        "durable events",
    );
}

#[test]
fn retry_timer_after_failure() {
    reject(
        vec![
            schedule(0, "bad"),
            failed(0),
            record(
                1,
                Event::TimerCreated(TimerCreatedEvent {
                    fire_at: Some(Default::default()),
                }),
            ),
        ],
        "durable events",
    );
}

#[test]
fn worker_unlock_invalidates_grant() {
    let mut locks = vec![
        record(
            0,
            Event::EntityLockRequested(EntityLockRequestedEvent {
                critical_section_id: "section".into(),
                lock_set: vec!["@e@a".into()],
                ..Default::default()
            }),
        ),
        record(
            -1,
            Event::EntityLockGranted(EntityLockGrantedEvent {
                critical_section_id: "section".into(),
            }),
        ),
        record(
            -1,
            Event::EntityUnlockSent(EntityUnlockSentEvent {
                critical_section_id: "section".into(),
                target_instance_id: Some("@e@a".into()),
                ..Default::default()
            }),
        ),
    ];
    reject(locks.clone(), "released entity locks");
    locks[2].event_id = 1;
    let mut past = vec![begin(), start(None)];
    past.extend(locks.clone());
    past.push(completed());
    assert_eq!(&replacement(&request(past))[2..5], locks.as_slice());
}

#[test]
fn lifecycle_markers_and_successful_prefix_survive_redelivery() {
    let req = request(vec![
        begin(),
        start(None),
        schedule(0, "good"),
        success(0),
        marker(None),
        schedule(1, "bad"),
        failed(1),
        record(-1, Event::OrchestratorCompleted(Default::default())),
        completed(),
    ]);
    let before = req.clone();
    let rewrite = || {
        let mut history = replacement(&req);
        let Some(Event::ExecutionStarted(start)) = &mut history[1].event_type else {
            panic!("missing start")
        };
        let id = start
            .orchestration_instance
            .as_mut()
            .unwrap()
            .execution_id
            .replace("original".into())
            .unwrap();
        assert_eq!(id.len(), 32);
        assert_eq!(uuid::Uuid::parse_str(&id).unwrap().get_version_num(), 4);
        let mut expected = req.past_events[..5].to_vec();
        expected.push(req.past_events[7].clone());
        expected.extend(req.new_events.clone());
        assert_eq!(history, expected);
        id
    };
    assert_ne!(rewrite(), rewrite());
    assert_eq!(req, before);
}

struct Repair;
impl Workflow for Repair {
    const NAME: &'static str = "workflow";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["good", "bad"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> anyhow::Result<Value> {
        let once = || Retry {
            attempts: 1,
            delay: Duration::ZERO,
        };
        let good = ctx.activity("good", Value::Null, once())?;
        ctx.activity("bad", good, once())
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> anyhow::Result<Value> {
        panic!("unexpected activity dispatch")
    }
}

#[test]
fn leaf_wake_replays_kept_input() {
    let req = request(vec![
        begin(),
        start(None),
        schedule(0, "good"),
        success(0),
        marker(None),
    ]);
    assert!(try_rewind(&req).unwrap().is_none());
    let response = replay_turn(&Repair, req).unwrap();
    let [action] = response.actions.as_slice() else {
        panic!("expected one action")
    };
    assert_eq!(action.id, 1);
    let Some(Action::ScheduleTask(task)) = &action.orchestrator_action_type else {
        panic!("missing retry")
    };
    assert_eq!(task.name, "bad");
    assert_eq!(task.input.as_deref(), Some(r#""kept""#));
}

#[test]
fn incomplete_or_misdirected_history_never_generates_a_replacement() {
    let mut wrong = request(vec![start(None), completed()]);
    wrong.execution_id = Some("another".into());
    let mut streamed = request(vec![]);
    streamed.requires_history_streaming = true;
    for req in [
        wrong,
        streamed,
        request(vec![completed()]),
        request(vec![start(None), start(None), completed()]),
        request(vec![start(None), completed(), schedule(0, "late")]),
        request(vec![
            start(None),
            record(10, Event::ExecutionCompleted(Default::default())),
        ]),
    ] {
        assert!(try_rewind(&req).is_err());
    }
}
