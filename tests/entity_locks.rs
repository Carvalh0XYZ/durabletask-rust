//! Lock replay scenarios from durabletask-go/task/entity_lock*_test.go and the
//! legacy event path in durabletask-python/tests/durabletask/test_orchestration_executor.py.
use durabletask::{
    EntityId,
    entity_locks::{EntityLocks, LockEvent, LockPhase, SectionId},
    wire::{
        CompleteOrchestrationAction, EntityLockGrantedEvent, EntityLockRequestedEvent,
        EntityOperationCompletedEvent, EntityOperationFailedEvent, EntityUnlockSentEvent,
        EventRaisedEvent, EventSentEvent, HistoryEvent, OrchestrationStatus, OrchestratorAction,
        OrchestratorEntityParameters, OrchestratorRequest, TaskFailureDetails,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    },
};
use prost::Message as _;
use prost_types::Timestamp;

const CLOCK: Timestamp = Timestamp {
    seconds: 0,
    nanos: 123_456_789,
};
// Independent UUIDv5 vectors for instance_1970-01-01T00:00:00.1234567Z_{0,1}.
const FIRST: &str = "82c6f1f6-0d5b-5207-af3c-d172a5a62304";
const SECOND: &str = "e7a7b10d-18a6-5d06-b673-603c4aa71199";

fn id(key: &str) -> EntityId {
    EntityId::new("counter", key).unwrap()
}

fn request(events: &[HistoryEvent], split: usize) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        execution_id: Some("execution".into()),
        entity_parameters: Some(OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        past_events: events[..split].to_vec(),
        new_events: events[split..].to_vec(),
        ..Default::default()
    }
}

fn locks() -> EntityLocks {
    EntityLocks::new(&request(&[], 0)).unwrap()
}

fn history(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(event),
        ..Default::default()
    }
}

fn marker(action: i32, section: &str, keys: &[&str]) -> HistoryEvent {
    history(
        action,
        Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: section.into(),
            lock_set: keys.iter().map(|key| format!("@counter@{key}")).collect(),
            ..Default::default()
        }),
    )
}

fn grant(section: &str) -> Event {
    Event::EntityLockGranted(EntityLockGrantedEvent {
        critical_section_id: section.into(),
    })
}

fn unlock(section: &str, target: &str) -> Event {
    Event::EntityUnlockSent(EntityUnlockSentEvent {
        critical_section_id: section.into(),
        target_instance_id: Some(target.into()),
        ..Default::default()
    })
}

fn external(name: &str) -> Event {
    Event::EventRaised(EventRaisedEvent {
        name: name.into(),
        input: None,
    })
}

fn message(action: &OrchestratorAction) -> &Message {
    let Some(Action::SendEntityMessage(m)) = &action.orchestrator_action_type else {
        panic!("expected an entity action at {}", action.id);
    };
    m.entity_message_type.as_ref().unwrap()
}

fn check_release(action: &OrchestratorAction, seq: i32, section: &str, target: &str) {
    assert_eq!(action.id, seq);
    let Message::EntityUnlockSent(e) = message(action) else {
        panic!("missing unlock")
    };
    assert_eq!(e.critical_section_id, section);
    assert_eq!(e.target_instance_id.as_deref(), Some(target));
    assert_eq!(e.parent_instance_id.as_deref(), Some("instance"));
}

fn observe(locks: &mut EntityLocks, record: &HistoryEvent, next: &mut i32) -> LockEvent {
    locks
        .observe(record.event_id, record.event_type.as_ref().unwrap(), next)
        .unwrap()
}

fn held(keys: &[&str]) -> (EntityLocks, SectionId, i32) {
    let event = marker(0, FIRST, keys);
    let mut locks = EntityLocks::new(&request(std::slice::from_ref(&event), 1)).unwrap();
    let mut next = 0;
    let ids: Vec<_> = keys.iter().map(|key| id(key)).collect();
    let token = locks.acquire(&ids, CLOCK, &mut next).unwrap();
    assert_eq!(observe(&mut locks, &event, &mut next), LockEvent::Consumed);
    assert_eq!(
        locks.observe(-1, &grant(FIRST), &mut next).unwrap(),
        LockEvent::Granted(token)
    );
    (locks, token, next)
}

fn complete(result: &str) -> CompleteOrchestrationAction {
    CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Completed.into(),
        result: Some(result.into()),
        ..Default::default()
    }
}

fn check_complete(action: &OrchestratorAction, seq: i32, result: &str) {
    assert_eq!(action.id, seq);
    let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
        panic!("missing completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert_eq!(end.result.as_deref(), Some(result));
}

#[test]
fn every_permutation_uses_one_canonical_wire_order() {
    let ids = [
        EntityId::new("cart", "z").unwrap(),
        EntityId::new("account", "b").unwrap(),
        EntityId::new("account", "a").unwrap(),
        EntityId::new("Cart", "z").unwrap(),
        id("k"),
        EntityId::new("counter2", "k").unwrap(),
    ];
    // Factoradic enumeration visits all 6! index permutations.
    for mut index in 0..720 {
        let mut entities = ids.clone();
        for n in (2..=entities.len()).rev() {
            entities.swap(n - 1, index % n);
            index /= n;
        }
        let mut turn = locks();
        let mut next = 0;
        let token = turn.acquire(&entities, CLOCK, &mut next).unwrap();
        let actions = turn.into_actions(next, None).unwrap();
        assert_eq!(actions.len(), 1);
        let wire = OrchestratorAction::decode(actions[0].encode_to_vec().as_slice()).unwrap();
        let Message::EntityLockRequested(lock) = message(&wire) else {
            panic!("missing lock request")
        };
        assert_eq!(wire.id, 0);
        assert_eq!(token.to_string(), FIRST);
        assert_eq!(lock.critical_section_id, FIRST);
        assert_eq!(lock.parent_instance_id.as_deref(), Some("instance"));
        assert_eq!(lock.position, 0);
        assert_eq!(
            lock.lock_set,
            [
                "@account@a",
                "@account@b",
                "@cart@z",
                "@counter2@k",
                "@counter@k"
            ]
        );
    }
}

#[test]
fn invalid_requests_leave_sequences_and_key_spelling_intact() {
    let mut turn = locks();
    let mut next = 0;
    assert!(turn.acquire(&[], CLOCK, &mut next).is_err());
    assert!(
        turn.acquire(
            &[id("k")],
            Timestamp {
                seconds: 0,
                nanos: -1
            },
            &mut next
        )
        .is_err()
    );
    let token = turn
        .acquire(&[id("k@1"), id("K@1"), id("k@1")], CLOCK, &mut next)
        .unwrap();
    assert_eq!(token.to_string(), FIRST);
    assert_eq!(next, 1);
    let actions = turn.into_actions(next, None).unwrap();
    let Message::EntityLockRequested(lock) = message(&actions[0]) else {
        panic!()
    };
    assert_eq!(lock.lock_set, ["@counter@K@1", "@counter@k@1"]);
}

#[test]
fn unsupported_protocol_never_schedules_a_lock() {
    let mut req = request(&[], 0);
    req.entity_parameters = None;
    let mut turn = EntityLocks::new(&req).unwrap();
    let mut next = 0;
    let error = turn.acquire(&[id("key")], CLOCK, &mut next).unwrap_err();
    let end = CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Failed.into(),
        failure_details: Some(TaskFailureDetails {
            error_message: error.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let actions = turn.into_actions(next, Some(end)).unwrap();
    assert_eq!(actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &actions[0].orchestrator_action_type else {
        panic!()
    };
    assert!(end.failure_details.is_some());
}

#[test]
fn reorder_window_must_be_present_and_exactly_zero() {
    for window in [
        None,
        Some((-1, 0)),
        Some((1, 0)),
        Some((1, -1)),
        Some((0, 1)),
    ] {
        let mut req = request(&[], 0);
        req.entity_parameters = Some(OrchestratorEntityParameters {
            entity_message_reorder_window: window
                .map(|(seconds, nanos)| prost_types::Duration { seconds, nanos }),
        });
        assert!(EntityLocks::new(&req).is_err());
    }
}

#[test]
fn partial_acquisition_cannot_be_used_or_released() {
    let record = marker(0, FIRST, &["a", "b"]);
    let mut turn = locks();
    let mut next = 0;
    let token = turn.acquire(&[id("b"), id("a")], CLOCK, &mut next).unwrap();
    observe(&mut turn, &record, &mut next);
    assert_eq!(turn.phase(), Some(LockPhase::Waiting));
    assert!(turn.check_sub_orchestration().is_err());
    assert!(turn.acquire(&[id("b")], CLOCK, &mut next).is_err());
    for target in ["a", "b", "c"] {
        assert!(
            turn.call(&id(target), "get", None, CLOCK, &mut next)
                .is_err()
        );
    }
    assert!(!turn.release(token, &mut next).unwrap());
    assert_eq!(next, 1);
    assert!(turn.into_actions(next, None).unwrap().is_empty());
}

#[test]
fn held_set_restricts_calls_signals_and_children_until_release() {
    let (mut turn, token, mut next) = held(&["a", "b"]);
    assert!(turn.acquire(&[id("a")], CLOCK, &mut next).is_err());
    assert!(turn.check_sub_orchestration().is_err());
    assert!(turn.check_signal(&id("a")).is_err());
    turn.check_signal(&id("outside")).unwrap();
    assert!(
        turn.call(&id("outside"), "get", None, CLOCK, &mut next)
            .is_err()
    );
    let call_a = turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
    assert_eq!(call_a, SECOND);
    assert!(turn.call(&id("a"), "get", None, CLOCK, &mut next).is_err());
    turn.call(&id("b"), "add", Some("1".into()), CLOCK, &mut next)
        .unwrap();
    assert_eq!(next, 3);
    let failure = Event::EntityOperationFailed(EntityOperationFailedEvent {
        request_id: call_a,
        failure_details: Some(TaskFailureDetails::default()),
    });
    assert_eq!(
        turn.observe(-1, &failure, &mut next).unwrap(),
        LockEvent::PassThrough
    );
    turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
    turn.observe(-1, &failure, &mut next).unwrap();
    assert!(turn.call(&id("a"), "get", None, CLOCK, &mut next).is_err());
    assert!(turn.release(token, &mut next).unwrap());
    turn.check_sub_orchestration().unwrap();
    turn.check_signal(&id("a")).unwrap();
    turn.call(&id("outside"), "get", None, CLOCK, &mut next)
        .unwrap();
    assert_eq!(next, 7);
}

#[test]
fn cancellation_before_dispatch_suppresses_the_lock_and_consumes_both_ids() {
    let mut turn = locks();
    let mut next = 0;
    let token = turn.acquire(&[id("cancel")], CLOCK, &mut next).unwrap();
    assert!(turn.cancel(token));
    assert_eq!(turn.phase(), None);
    turn.check_sub_orchestration().unwrap();
    assert_eq!(next, 1);
    assert_eq!(turn.new_guid(CLOCK).unwrap(), SECOND);
    let actions = turn.into_actions(next, Some(complete("true"))).unwrap();
    assert_eq!(actions.len(), 1);
    check_complete(&actions[0], 1, "true");
}

#[test]
fn historical_marker_matches_action_and_section_in_either_partition() {
    for split in [0, 1] {
        let turn = EntityLocks::new(&request(&[marker(3, "current", &["a"])], split)).unwrap();
        assert!(turn.has_request(3, "current"));
    }
}

#[test]
fn historical_marker_with_different_action_does_not_commit() {
    for split in [0, 1] {
        let turn = EntityLocks::new(&request(&[marker(4, "current", &["a"])], split)).unwrap();
        assert!(!turn.has_request(3, "current"));
    }
}

#[test]
fn historical_marker_with_different_section_does_not_commit() {
    for split in [0, 1] {
        let turn = EntityLocks::new(&request(&[marker(3, "previous", &["a"])], split)).unwrap();
        assert!(!turn.has_request(3, "current"));
    }
}

#[test]
fn cancellation_looks_ahead_across_past_and_new_events() {
    let history = [
        history(-1, external("cancel")),
        marker(0, FIRST, &["marker"]),
    ];
    for split in 0..=history.len() {
        let req = request(&history, split);
        let mut turn = EntityLocks::new(&req).unwrap();
        let mut next = 0;
        let token = turn.acquire(&[id("marker")], CLOCK, &mut next).unwrap();
        for record in req.past_events.iter().chain(&req.new_events) {
            if observe(&mut turn, record, &mut next) == LockEvent::PassThrough {
                assert!(turn.cancel(token));
            }
        }
        assert_eq!(turn.phase(), Some(LockPhase::Draining));
        assert!(turn.into_actions(next, None).unwrap().is_empty());
    }
}

#[test]
fn grant_before_applied_cancellation_wins_and_release_is_idempotent() {
    let mut turn = locks();
    let mut next = 0;
    let token = turn.acquire(&[id("granted")], CLOCK, &mut next).unwrap();
    // Cancellation is queued. The grant arrives before the scheduler applies it.
    assert_eq!(
        turn.observe(-1, &grant(FIRST), &mut next).unwrap(),
        LockEvent::Granted(token)
    );
    assert!(!turn.cancel(token));
    assert_eq!(turn.phase(), Some(LockPhase::Held));
    assert!(turn.release(token, &mut next).unwrap());
    assert!(!turn.release(token, &mut next).unwrap());
    let actions = turn
        .into_actions(next, Some(complete(r#""granted""#)))
        .unwrap();
    assert_eq!(actions.len(), 3);
    assert!(matches!(
        message(&actions[0]),
        Message::EntityLockRequested(_)
    ));
    check_release(&actions[1], 1, FIRST, "@counter@granted");
    check_complete(&actions[2], 2, r#""granted""#);
}

fn replay_cancel(history: &[HistoryEvent], split: usize) -> Vec<OrchestratorAction> {
    let req = request(history, split);
    let mut turn = EntityLocks::new(&req).unwrap();
    let mut next = 0;
    let token = turn.acquire(&[id("a"), id("b")], CLOCK, &mut next).unwrap();
    let mut end = None;
    for record in req.past_events.iter().chain(&req.new_events) {
        if observe(&mut turn, record, &mut next) != LockEvent::PassThrough {
            continue;
        }
        let Some(Event::EventRaised(e)) = &record.event_type else {
            panic!()
        };
        match e.name.as_str() {
            "cancel" => {
                assert!(turn.cancel(token));
                assert_eq!(turn.phase(), Some(LockPhase::Draining));
                assert!(turn.acquire(&[id("a")], CLOCK, &mut next).is_err());
                assert!(turn.check_sub_orchestration().is_err());
                assert!(turn.call(&id("a"), "get", None, CLOCK, &mut next).is_err());
            }
            "finish" => {
                assert_eq!(turn.phase(), None);
                end = Some(complete("true"));
            }
            other => panic!("unexpected event {other}"),
        }
    }
    turn.into_actions(next, end).unwrap()
}

#[test]
fn committed_cancellation_releases_once_on_late_grant_during_event_wait() {
    let mut records = vec![
        marker(0, FIRST, &["a", "b"]),
        history(-1, external("cancel")),
    ];
    assert!(replay_cancel(&records, 1).is_empty());
    records.extend([history(-1, grant(FIRST)), history(-1, grant(FIRST))]);
    for split in [0, 2, 4] {
        let actions = replay_cancel(&records, split);
        assert_eq!(actions.len(), 2);
        check_release(&actions[0], 1, FIRST, "@counter@a");
        check_release(&actions[1], 2, FIRST, "@counter@b");
    }
    records.push(history(1, unlock(FIRST, "@counter@a")));
    let remaining = replay_cancel(&records, 4);
    assert_eq!(remaining.len(), 1);
    check_release(&remaining[0], 2, FIRST, "@counter@b");
    records.extend([
        history(2, unlock(FIRST, "@counter@b")),
        history(-1, grant(FIRST)),
    ]);
    assert!(replay_cancel(&records, 6).is_empty());
    records.push(history(-1, external("finish")));
    let final_actions = replay_cancel(&records, 7);
    assert_eq!(final_actions.len(), 1);
    check_complete(&final_actions[0], 3, "true");
}

#[test]
fn stale_grant_and_release_cannot_affect_a_successor() {
    let (mut turn, first, mut next) = held(&["successive"]);
    assert!(turn.release(first, &mut next).unwrap());
    let second = turn.acquire(&[id("successive")], CLOCK, &mut next).unwrap();
    assert_ne!(first, second);
    turn.observe(1, &unlock(FIRST, "@counter@successive"), &mut next)
        .unwrap();
    observe(&mut turn, &marker(2, SECOND, &["successive"]), &mut next);
    assert_eq!(
        turn.observe(-1, &grant(FIRST), &mut next).unwrap(),
        LockEvent::Consumed
    );
    assert_eq!(turn.phase(), Some(LockPhase::Waiting));
    assert_eq!(
        turn.observe(-1, &grant(SECOND), &mut next).unwrap(),
        LockEvent::Granted(second)
    );
    assert!(!turn.release(first, &mut next).unwrap());
    assert!(!turn.release(first, &mut next).unwrap());
    turn.observe(-1, &grant(FIRST), &mut next).unwrap();
    assert_eq!(turn.phase(), Some(LockPhase::Held));
    assert_eq!(
        turn.observe(-1, &external("finish"), &mut next).unwrap(),
        LockEvent::PassThrough
    );
    assert!(turn.release(second, &mut next).unwrap());
    assert!(!turn.release(second, &mut next).unwrap());
    let actions = turn
        .into_actions(next, Some(complete(r#""done""#)))
        .unwrap();
    assert_eq!(actions.len(), 2);
    check_release(&actions[0], 3, SECOND, "@counter@successive");
    check_complete(&actions[1], 4, r#""done""#);
}

#[test]
fn completion_after_unlock_replays_without_reopening_the_section() {
    let (mut turn, token, mut next) = held(&["unlock-before-await"]);
    let call_id = turn
        .call(&id("unlock-before-await"), "get", None, CLOCK, &mut next)
        .unwrap();
    turn.release(token, &mut next).unwrap();
    let sent = turn.into_actions(next, None).unwrap();
    assert_eq!(sent.len(), 2);
    let Message::EntityOperationCalled(call) = message(&sent[0]) else {
        panic!()
    };
    assert_eq!(sent[0].id, 1);
    assert_eq!(call.request_id, SECOND);
    assert_eq!(call.parent_execution_id.as_deref(), Some("execution"));
    check_release(&sent[1], 2, FIRST, "@counter@unlock-before-await");

    let (mut replay, token, mut next) = held(&["unlock-before-await"]);
    let pending = replay
        .call(&id("unlock-before-await"), "get", None, CLOCK, &mut next)
        .unwrap();
    replay.release(token, &mut next).unwrap();
    replay
        .observe(1, &Event::EntityOperationCalled(call.clone()), &mut next)
        .unwrap();
    replay
        .observe(2, &unlock(FIRST, "@counter@unlock-before-await"), &mut next)
        .unwrap();
    let done = Event::EntityOperationCompleted(EntityOperationCompletedEvent {
        request_id: call_id,
        output: None,
    });
    assert_eq!(
        replay.observe(-1, &done, &mut next).unwrap(),
        LockEvent::PassThrough
    );
    let Event::EntityOperationCompleted(response) = done else {
        panic!()
    };
    assert_eq!(response.request_id, pending);
    assert_eq!(replay.phase(), None);
    let actions = replay
        .into_actions(next, Some(complete(r#""done""#)))
        .unwrap();
    assert_eq!(actions.len(), 1);
    check_complete(&actions[0], 3, r#""done""#);
}

#[test]
fn completion_from_an_earlier_section_cannot_free_a_new_call() {
    let (mut turn, token, mut next) = held(&["a"]);
    let old = turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
    turn.release(token, &mut next).unwrap();
    let current = turn.acquire(&[id("a")], CLOCK, &mut next).unwrap();
    turn.observe(-1, &grant(&current.to_string()), &mut next)
        .unwrap();
    let new = turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
    let done = |request_id| {
        Event::EntityOperationCompleted(EntityOperationCompletedEvent {
            request_id,
            output: None,
        })
    };
    turn.observe(-1, &done(old), &mut next).unwrap();
    assert!(turn.call(&id("a"), "get", None, CLOCK, &mut next).is_err());
    turn.observe(-1, &done(new), &mut next).unwrap();
    turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
}

#[test]
fn replay_rejects_changed_marker_identity_set_or_unlock_target() {
    let mut turn = locks();
    let mut next = 0;
    let token = turn.acquire(&[id("a")], CLOCK, &mut next).unwrap();
    for bad in [
        marker(1, FIRST, &["a"]),
        marker(0, SECOND, &["a"]),
        marker(0, FIRST, &["b"]),
    ] {
        assert!(
            turn.observe(bad.event_id, bad.event_type.as_ref().unwrap(), &mut next)
                .is_err()
        );
    }
    observe(&mut turn, &marker(0, FIRST, &["a"]), &mut next);
    turn.observe(-1, &grant(FIRST), &mut next).unwrap();
    turn.release(token, &mut next).unwrap();
    assert!(
        turn.observe(1, &unlock(FIRST, "@counter@b"), &mut next)
            .is_err()
    );
    assert!(
        turn.observe(1, &unlock(SECOND, "@counter@a"), &mut next)
            .is_err()
    );
    let actions = turn.into_actions(next, None).unwrap();
    assert_eq!(actions.len(), 1);
    check_release(&actions[0], 1, FIRST, "@counter@a");
}

#[test]
fn legacy_event_sent_then_raised_resumes_a_locked_call() {
    let mut first = locks();
    let mut next = 1;
    first.acquire(&[id("myCounter")], CLOCK, &mut next).unwrap();
    let initial = first.into_actions(next, None).unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].id, 1);
    let Message::EntityLockRequested(requested) = message(&initial[0]) else {
        panic!()
    };
    let sent = Event::EventSent(EventSentEvent {
        instance_id: "@counter@myCounter".into(),
        input: Some(serde_json::json!({"id":requested.critical_section_id}).to_string()),
        ..Default::default()
    });
    let records = [
        history(1, sent),
        history(-1, external(&requested.critical_section_id)),
    ];
    let mut replay = EntityLocks::new(&request(&records, 0)).unwrap();
    let mut next = 1;
    let token = replay
        .acquire(&[id("myCounter")], CLOCK, &mut next)
        .unwrap();
    assert_eq!(
        replay.observe(-1, &external(FIRST), &mut next).unwrap(),
        LockEvent::PassThrough
    );
    assert_eq!(
        observe(&mut replay, &records[0], &mut next),
        LockEvent::Consumed
    );
    assert_eq!(
        observe(&mut replay, &records[1], &mut next),
        LockEvent::Granted(token)
    );
    replay
        .call(&id("myCounter"), "set", Some("1".into()), CLOCK, &mut next)
        .unwrap();
    let actions = replay.into_actions(next, None).unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].id, 2);
    let Message::EntityOperationCalled(call) = message(&actions[0]) else {
        panic!()
    };
    assert_eq!(
        call.target_instance_id.as_deref(),
        Some("@counter@myCounter")
    );
    assert_eq!(call.input.as_deref(), Some("1"));
}

#[test]
fn terminal_failure_releases_even_busy_members_before_completion() {
    let (mut turn, _, mut next) = held(&["a", "b"]);
    turn.call(&id("a"), "get", None, CLOCK, &mut next).unwrap();
    let end = CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Failed.into(),
        failure_details: Some(TaskFailureDetails {
            error_message: "output encoding failed".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let actions = turn.into_actions(next, Some(end)).unwrap();
    assert_eq!(actions.len(), 4);
    assert!(matches!(
        message(&actions[0]),
        Message::EntityOperationCalled(_)
    ));
    check_release(&actions[1], 2, FIRST, "@counter@a");
    check_release(&actions[2], 3, FIRST, "@counter@b");
    let Some(Action::CompleteOrchestration(failed)) = &actions[3].orchestrator_action_type else {
        panic!()
    };
    assert_eq!(actions[3].id, 4);
    assert_eq!(
        failed.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    assert_eq!(
        failed.failure_details.as_ref().unwrap().error_message,
        "output encoding failed"
    );
}

#[test]
fn terminal_failure_during_partial_acquisition_releases_the_entire_set() {
    let mut turn = locks();
    let mut next = 0;
    let token = turn.acquire(&[id("b"), id("a")], CLOCK, &mut next).unwrap();
    observe(&mut turn, &marker(0, FIRST, &["a", "b"]), &mut next);
    assert!(turn.cancel(token));
    let end = CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Failed.into(),
        ..Default::default()
    };
    let actions = turn.into_actions(next, Some(end)).unwrap();
    assert_eq!(actions.len(), 3);
    check_release(&actions[0], 1, FIRST, "@counter@a");
    check_release(&actions[1], 2, FIRST, "@counter@b");
}

#[test]
fn release_overflow_keeps_the_section_and_does_not_emit_a_prefix() {
    let (mut turn, token, _) = held(&["a", "b"]);
    let mut next = i32::MAX - 1;
    assert!(turn.release(token, &mut next).is_err());
    assert_eq!(turn.phase(), Some(LockPhase::Held));
    assert_eq!(next, i32::MAX - 1);
    assert!(turn.into_actions(next, None).unwrap().is_empty());
}
