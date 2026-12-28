//! Go internal/inmemory/{work,entity}_test.go, using the SDK worker's history rewrite.
use durabletask::{
    build_rewind_result,
    memory_rewind::*,
    wire::{
        OrchestrationStatus as S, history_event::EventType as E,
        orchestrator_action::OrchestratorActionType as A, work_item::Request, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use tonic::Code;

fn stamp(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}
fn event(id: i32, e: E) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(stamp(10)),
        event_type: Some(e),
    }
}
fn raised(name: &str) -> HistoryEvent {
    event(
        -1,
        E::EventRaised(EventRaisedEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}
fn identity(id: &str, exec: &str) -> OrchestrationInstance {
    OrchestrationInstance {
        instance_id: id.into(),
        execution_id: Some(exec.into()),
    }
}
fn parent() -> ParentInstanceInfo {
    ParentInstanceInfo {
        task_scheduled_id: 7,
        orchestration_instance: Some(identity("root", "old")),
        ..Default::default()
    }
}
fn start(id: &str, owner: Option<ParentInstanceInfo>) -> ExecutionStartedEvent {
    ExecutionStartedEvent {
        name: id.into(),
        orchestration_instance: Some(identity(id, "old")),
        parent_instance: owner,
        ..Default::default()
    }
}
fn store() -> RewindStore {
    let mut db = RewindStore::default();
    db.insert(start("root", None)).unwrap();
    db.commit_pending("root");
    db
}
fn finish(db: &mut RewindStore, id: &str, status: S) {
    db.finish(
        id,
        ExecutionCompletedEvent {
            orchestration_status: status.into(),
            result: (status == S::Completed).then(|| "done".into()),
            failure_details: (status == S::Failed).then(|| TaskFailureDetails {
                error_type: "failure".into(),
                ..Default::default()
            }),
        },
        stamp(5),
    )
}
fn fail(db: &mut RewindStore) {
    finish(db, "root", S::Failed)
}
fn begin(db: &mut RewindStore, id: &str) -> Result<(), Code> {
    db.rewind(
        RewindInstanceRequest {
            instance_id: id.into(),
            reason: Some("repaired".into()),
        },
        stamp(6),
    )
}
fn lease(db: &mut RewindStore, id: &str) -> WorkItem {
    db.lease(id, 1, 0, stamp(7)).unwrap()
}
fn request(item: &WorkItem) -> &OrchestratorRequest {
    let Some(Request::OrchestratorRequest(r)) = &item.request else {
        panic!()
    };
    r
}
fn reply(item: &WorkItem, exec: &str) -> OrchestratorResponse {
    let mut response = build_rewind_result(request(item), exec).unwrap();
    response.completion_token = item.completion_token.clone();
    response
}
fn replace(db: &mut RewindStore, item: &WorkItem, exec: &str) {
    db.replace(reply(item, exec), stamp(11)).unwrap()
}
fn recover(db: &mut RewindStore, id: &str, exec: &str) {
    begin(db, id).unwrap();
    let item = lease(db, id);
    replace(db, &item, exec)
}
fn pending(db: &RewindStore, id: &str) -> Vec<HistoryEvent> {
    db.instances[id].pending().cloned().collect()
}
fn assert_pair(item: &WorkItem) {
    let events = &request(item).new_events;
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[0].event_type,
        Some(E::OrchestratorStarted(_))
    ));
    assert!(
        matches!(&events[1].event_type,Some(E::ExecutionRewound(r)) if r.reason.as_deref()==Some("repaired"))
    );
}
#[test]
fn non_failed_states_are_unchanged() {
    for status in [
        S::Running,
        S::Pending,
        S::Completed,
        S::Canceled,
        S::Terminated,
        S::Suspended,
    ] {
        let mut db = store();
        db.instances.get_mut("root").unwrap().status = status;
        assert_eq!(begin(&mut db, "root"), Err(Code::FailedPrecondition));
        assert_eq!(db.instances["root"].status, status);
        assert!(pending(&db, "root").is_empty());
        assert!(db.instances["root"].rewind.is_none());
    }
}
#[test]
fn failure_supersedes_lifecycle_requests() {
    for e in [
        E::ExecutionSuspended(Default::default()),
        E::ExecutionTerminated(Default::default()),
    ] {
        let mut db = RewindStore::default();
        db.insert(start("root", None)).unwrap();
        let turn = lease(&mut db, "root");
        db.deliver("root", event(-1, e));
        assert_eq!(pending(&db, "root").len(), 1);
        db.commit_turn(&turn.completion_token).unwrap();
        fail(&mut db);
        assert_eq!(db.instances["root"].status, S::Failed);
        recover(&mut db, "root", "new");
        assert_eq!(db.instances["root"].status, S::Running);
        assert_eq!(pending(&db, "root"), [event_at_start()]);
    }
}
fn event_at_start() -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(stamp(11)),
        ..event(-1, E::OrchestratorStarted(Default::default()))
    }
}
fn activity(task_id: i32) -> ActivityRequest {
    ActivityRequest {
        task_id,
        name: "sibling".into(),
        input: Some("input".into()),
        orchestration_instance: Some(identity("root", "old")),
        ..Default::default()
    }
}
fn complete(db: &mut RewindStore, token: &str) {
    db.complete_activity(
        ActivityResponse {
            completion_token: token.into(),
            result: Some("kept".into()),
            ..Default::default()
        },
        stamp(9),
    )
    .unwrap()
}
#[test]
fn replacement_is_atomic_and_fences_old_activity() {
    let mut db = store();
    fail(&mut db);
    db.in_flight.insert("old".into(), activity(0));
    begin(&mut db, "root").unwrap();
    let root = &db.instances["root"];
    assert!(root.completion.is_none());
    assert_eq!(root.execution(), "old");
    let item = lease(&mut db, "root");
    assert_pair(&item);
    let good = reply(&item, "new");
    let Some(A::RewindOrchestration(action)) = &good.actions[0].orchestrator_action_type else {
        panic!()
    };
    for invalid in [
        None,
        Some(vec![]),
        Some(vec![request(&item).past_events[0].clone()]),
    ] {
        let mut bad = good.clone();
        if let Some(new_history) = invalid {
            bad.actions[0].orchestrator_action_type =
                Some(A::RewindOrchestration(RewindOrchestrationAction {
                    new_history,
                }));
        } else {
            bad.actions.clear()
        }
        assert_eq!(db.replace(bad, stamp(11)), Err(Code::InvalidArgument));
        assert!(db.lease("root", 2, 0, stamp(8)).is_none());
    }
    db.deliver("root", raised("during"));
    replace(&mut db, &item, "new");
    assert_eq!(db.instances["root"].execution(), "new");
    assert_eq!(db.instances["root"].history, action.new_history);
    complete(&mut db, "old");
    assert_eq!(pending(&db, "root"), [event_at_start(), raised("during")]);
}
#[test]
fn abandon_isolates_inbox_and_releases_capacity() {
    let mut db = store();
    fail(&mut db);
    for token in ["before", "during"] {
        db.in_flight.insert(token.into(), activity(99));
    }
    begin(&mut db, "root").unwrap();
    db.deliver("root", raised("before"));
    complete(&mut db, "before");
    let first = db.lease("root", 1, 1, stamp(7)).unwrap();
    assert_pair(&first);
    db.insert(start("other", None)).unwrap();
    assert!(db.lease("other", 1, 1, stamp(7)).is_none());
    assert_eq!(
        request(&db.lease("other", 2, 1, stamp(7)).unwrap()).instance_id,
        "other"
    );
    db.abandon(&first.completion_token).unwrap();
    let second = db.lease("root", 1, 1, stamp(8)).unwrap();
    assert_pair(&second);
    assert_ne!(first.completion_token, second.completion_token);
    db.deliver("root", raised("during"));
    complete(&mut db, "during");
    replace(&mut db, &second, "new");
    assert_eq!(
        pending(&db, "root"),
        [event_at_start(), raised("before"), raised("during")]
    );
}
#[test]
fn retained_activity_has_one_owner() {
    for mode in ["before", "during", "in-flight", "queued", "missing"] {
        let mut db = store();
        db.deliver(
            "root",
            event(
                3,
                E::TaskScheduled(TaskScheduledEvent {
                    name: "sibling".into(),
                    input: Some("input".into()),
                    ..Default::default()
                }),
            ),
        );
        db.commit_pending("root");
        fail(&mut db);
        let dispatched = activity(3);
        match mode {
            "queued" => db.queued.push(dispatched.clone()),
            "missing" => {}
            _ => {
                db.in_flight.insert("task".into(), dispatched.clone());
            }
        }
        if mode == "before" {
            complete(&mut db, "task");
        }
        begin(&mut db, "root").unwrap();
        let item = lease(&mut db, "root");
        assert_pair(&item);
        if mode == "during" {
            complete(&mut db, "task");
        }
        replace(&mut db, &item, "new");
        if mode == "in-flight" {
            assert_eq!(
                dispatched.orchestration_instance,
                Some(identity("root", "old"))
            );
            assert_eq!(
                db.in_flight["task"].orchestration_instance,
                Some(identity("root", "new"))
            );
            complete(&mut db, "task");
        }
        let inbox = pending(&db, "root");
        if matches!(mode, "queued" | "missing") {
            assert_eq!(db.queued.len(), 1);
            let a = &db.queued[0];
            assert_eq!(a.name, "sibling");
            assert_eq!(a.input.as_deref(), Some("input"));
            assert_eq!(a.orchestration_instance, Some(identity("root", "new")));
            assert_eq!(inbox.len(), 1);
        } else {
            assert!(db.queued.is_empty());
            assert_eq!(inbox.len(), 2);
            assert!(
                matches!(&inbox[1].event_type,Some(E::TaskCompleted(c)) if c.task_scheduled_id==3 && c.result.as_deref()==Some("kept"))
            );
        }
    }
}
#[test]
fn overdue_timer_recovers_original_deadline() {
    let mut db = store();
    db.deliver(
        "root",
        event(
            4,
            E::TimerCreated(TimerCreatedEvent {
                fire_at: Some(stamp(9)),
            }),
        ),
    );
    db.deliver(
        "root",
        event(
            -1,
            E::TaskFailed(TaskFailedEvent {
                task_scheduled_id: 5,
                ..Default::default()
            }),
        ),
    );
    db.commit_pending("root");
    fail(&mut db);
    recover(&mut db, "root", "new");
    assert!(db.instances["root"].pending().any(|e|matches!(&e.event_type,Some(E::TimerFired(t)) if t.timer_id==4 && t.fire_at==Some(stamp(9)))));
}
#[test]
fn entity_replies_survive_failure_but_obey_execution_fence() {
    for failed in [false, true] {
        for before in [false, true] {
            let mut db = store();
            let mut call = EntityOperationCalledEvent {
                request_id: "request".into(),
                parent_instance_id: Some("root".into()),
                parent_execution_id: Some("old".into()),
                ..Default::default()
            };
            db.deliver("root", event(1, E::EntityOperationCalled(call.clone())));
            db.commit_pending("root");
            let result = event(
                -1,
                if failed {
                    E::EntityOperationFailed(EntityOperationFailedEvent {
                        request_id: "request".into(),
                        ..Default::default()
                    })
                } else {
                    E::EntityOperationCompleted(EntityOperationCompletedEvent {
                        request_id: "request".into(),
                        ..Default::default()
                    })
                },
            );
            if before {
                db.respond(&call, result.clone())
            }
            fail(&mut db);
            if !before {
                db.respond(&call, result.clone())
            }
            assert_eq!(pending(&db, "root"), std::slice::from_ref(&result));
            recover(&mut db, "root", "new");
            let item = lease(&mut db, "root");
            assert!(request(&item).new_events.contains(&result));
            db.respond(&call, result.clone());
            assert!(pending(&db, "root").is_empty());
            db.commit_turn(&item.completion_token).unwrap();
            finish(&mut db, "root", S::Completed);
            call.parent_execution_id = Some("new".into());
            db.respond(&call, result);
            assert!(pending(&db, "root").is_empty());
        }
    }
}
fn created(id: &str, task: i32) -> HistoryEvent {
    event(
        task,
        E::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: id.into(),
            name: "child".into(),
            ..Default::default()
        }),
    )
}
fn tree() -> RewindStore {
    let mut db = store();
    db.deliver("root", created("child", 7));
    db.commit_pending("root");
    db.insert(start("child", Some(parent()))).unwrap();
    db.commit_pending("child");
    db
}
fn owner(db: &RewindStore) -> &str {
    let info = db.instances["child"].parent.as_ref().unwrap();
    let r = info.orchestration_instance.as_ref().unwrap();
    assert_eq!(r.instance_id, "root");
    assert_eq!(info.task_scheduled_id, 7);
    r.execution_id.as_deref().unwrap()
}
fn successful(db: &RewindStore) {
    let events = pending(db, "root");
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[1].event_type,Some(E::SubOrchestrationInstanceCompleted(c)) if c.task_scheduled_id==7 && c.result.as_deref()==Some("done"))
    );
}
#[test]
fn buffered_success_survives_purge() {
    for during in [false, true] {
        let mut db = tree();
        fail(&mut db);
        let item = during.then(|| {
            begin(&mut db, "root").unwrap();
            lease(&mut db, "root")
        });
        finish(&mut db, "child", S::Completed);
        db.instances.remove("child");
        if let Some(i) = item {
            replace(&mut db, &i, "new")
        } else {
            recover(&mut db, "root", "new")
        }
        assert!(!db.instances.contains_key("child"));
        successful(&db);
    }
}
#[test]
fn buffered_success_does_not_retarget_reused_id() {
    for related in [false, true] {
        let mut db = tree();
        fail(&mut db);
        finish(&mut db, "child", S::Completed);
        db.instances.remove("child");
        let info = related.then(parent);
        let mut replacement = start("child", info.clone());
        replacement.orchestration_instance = Some(identity("child", "other"));
        db.insert(replacement).unwrap();
        recover(&mut db, "root", "new");
        assert_eq!(db.instances["child"].execution(), "other");
        assert_eq!(db.instances["child"].parent, info);
        successful(&db);
    }
}
#[test]
fn recovered_success_supersedes_buffered_failure() {
    let mut db = tree();
    fail(&mut db);
    finish(&mut db, "child", S::Failed);
    recover(&mut db, "child", "recovered");
    finish(&mut db, "child", S::Completed);
    db.instances.remove("child");
    recover(&mut db, "root", "new");
    successful(&db);
}
fn start_owner(events: &[HistoryEvent]) -> &str {
    events
        .iter()
        .find_map(|e| {
            if let Some(E::ExecutionStarted(s)) = &e.event_type {
                s.parent_instance
                    .as_ref()?
                    .orchestration_instance
                    .as_ref()?
                    .execution_id
                    .as_deref()
            } else {
                None
            }
        })
        .unwrap()
}
#[test]
fn overlapping_rewrites_commit_the_current_parent() {
    let mut db = tree();
    fail(&mut db);
    finish(&mut db, "child", S::Failed);
    begin(&mut db, "child").unwrap();
    let item = lease(&mut db, "child");
    recover(&mut db, "root", "new");
    replace(&mut db, &item, "recovered");
    assert_eq!(owner(&db), "new");
    assert_eq!(start_owner(&db.instances["child"].history), "new");
    finish(&mut db, "child", S::Completed);
    successful(&db);
}
#[test]
fn committed_success_and_leased_sibling_are_distinct() {
    let mut db = store();
    db.deliver("root", created("done", 1));
    db.deliver("root", created("child", 7));
    let mut info = parent();
    info.task_scheduled_id = 1;
    db.insert(start("done", Some(info))).unwrap();
    db.commit_pending("done");
    finish(&mut db, "done", S::Completed);
    db.commit_pending("root");
    db.insert(start("child", Some(parent()))).unwrap();
    let item = lease(&mut db, "child");
    fail(&mut db);
    recover(&mut db, "root", "new");
    assert_eq!(db.instances["done"].status, S::Completed);
    assert!(pending(&db, "done").is_empty());
    assert_eq!(owner(&db), "new");
    assert_eq!(start_owner(&request(&item).new_events), "old");
    db.commit_turn(&item.completion_token).unwrap();
    assert_eq!(start_owner(&db.instances["child"].history), "new");
}
#[test]
fn late_terminal_result_precedes_later_mail() {
    for status in [S::Completed, S::Failed, S::Terminated] {
        let mut db = tree();
        fail(&mut db);
        finish(&mut db, "child", status);
        db.instances.get_mut("root").unwrap().take_pending();
        begin(&mut db, "root").unwrap();
        db.deliver("root", raised("later"));
        let item = lease(&mut db, "root");
        replace(&mut db, &item, "new");
        let p = pending(&db, "root");
        assert_eq!(p.len(), 3);
        assert_eq!(p[2], raised("later"));
        assert_eq!(db.instances["child"].status, status);
        if status == S::Completed {
            assert!(
                matches!(&p[1].event_type,Some(E::SubOrchestrationInstanceCompleted(c)) if c.result.as_deref()==Some("done"))
            )
        } else {
            assert!(
                matches!(&p[1].event_type,Some(E::SubOrchestrationInstanceFailed(c)) if c.failure_details.is_some())
            )
        }
    }
}
#[test]
fn repeated_parent_recovery_retargets_failed_child() {
    for buffered in [false, true] {
        let mut db = tree();
        fail(&mut db);
        finish(&mut db, "child", S::Failed);
        if !buffered {
            db.instances.get_mut("root").unwrap().take_pending();
        }
        recover(&mut db, "root", "new");
        assert_eq!(owner(&db), "new");
        let events = pending(&db, "root");
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[1].event_type,
            Some(E::SubOrchestrationInstanceFailed(_))
        ));
        db.commit_pending("root");
        for exec in ["second", "third"] {
            fail(&mut db);
            recover(&mut db, "root", exec);
            assert_eq!(owner(&db), exec);
            assert_eq!(
                db.instances["child"]
                    .rewind
                    .as_ref()
                    .unwrap()
                    .parent_execution_id
                    .as_deref(),
                Some(exec)
            );
            db.instances.get_mut("root").unwrap().take_pending();
        }
    }
}
#[test]
fn unrelated_children_block_admission() {
    for mismatch in ["parent", "execution", "task"] {
        let mut db = tree();
        finish(&mut db, "child", S::Failed);
        db.commit_pending("root");
        fail(&mut db);
        db.instances.remove("child");
        let mut info = parent();
        match mismatch {
            "parent" => info.orchestration_instance = Some(identity("other", "old")),
            "execution" => info.orchestration_instance = Some(identity("root", "other")),
            _ => info.task_scheduled_id += 1,
        }
        db.insert(start("child", Some(info.clone()))).unwrap();
        assert_eq!(begin(&mut db, "root"), Err(Code::AlreadyExists));
        assert_eq!(db.instances["child"].parent, Some(info));
        assert_eq!(db.instances["root"].status, S::Failed);
        assert!(db.instances["root"].rewind.is_none());
    }
}
#[test]
fn collision_at_commit_keeps_original_rewindable() {
    let mut db = tree();
    db.instances.remove("child");
    fail(&mut db);
    begin(&mut db, "root").unwrap();
    let item = lease(&mut db, "root");
    db.insert(start("child", None)).unwrap();
    replace(&mut db, &item, "discarded");
    let root = &db.instances["root"];
    assert_eq!(root.status, S::Failed);
    assert_eq!(root.execution(), "old");
    assert_eq!(failure(&db, "root"), "OrchestrationAlreadyExists");
    assert!(db.instances["child"].parent.is_none());
    db.instances.remove("child");
    recover(&mut db, "root", "new");
    assert_eq!(db.instances["root"].status, S::Running);
    assert_eq!(owner(&db), "new");
}
fn failure<'a>(db: &'a RewindStore, id: &str) -> &'a str {
    &db.instances[id]
        .completion
        .as_ref()
        .unwrap()
        .failure_details
        .as_ref()
        .unwrap()
        .error_type
}
#[test]
fn uncommitted_start_blocks_root_and_recursive_recovery() {
    for child in [false, true] {
        let mut db = store();
        db.deliver("root", created("child", 7));
        db.commit_pending("root");
        let mut s = start("child", child.then(parent));
        s.input = Some("x".repeat(4 << 20));
        db.insert(s).unwrap();
        assert!(db.lease("child", 1, 0, stamp(3)).is_none());
        assert_eq!(failure(&db, "child"), "OrchestrationWorkItemTooLarge");
        assert!(
            !db.instances["child"]
                .history
                .iter()
                .any(|e| matches!(e.event_type, Some(E::ExecutionStarted(_))))
        );
        let target = if child {
            db.commit_pending("root");
            fail(&mut db);
            "root"
        } else {
            "child"
        };
        assert_eq!(begin(&mut db, target), Err(Code::FailedPrecondition));
        for id in [target, "child"] {
            assert_eq!(db.instances[id].status, S::Failed);
            assert!(db.instances[id].rewind.is_none());
            assert!(db.lease(id, 1, 0, stamp(7)).is_none());
        }
    }
}
#[test]
fn recursive_stop_survives_recreation_and_rewrite() {
    for purge in [false, true] {
        for before in [false, true] {
            let mut db = tree();
            finish(&mut db, "child", S::Failed);
            db.commit_pending("root");
            fail(&mut db);
            if purge {
                db.instances.remove("child");
            }
            begin(&mut db, "root").unwrap();
            let stop = event(
                -1,
                E::ExecutionTerminated(ExecutionTerminatedEvent {
                    input: Some("stop".into()),
                    recurse: true,
                }),
            );
            if before {
                db.deliver("root", stop.clone())
            }
            let item = lease(&mut db, "root");
            if !before {
                db.deliver("root", stop.clone())
            }
            replace(&mut db, &item, "new");
            if !purge {
                assert!(pending(&db, "child").contains(&stop));
                let c = lease(&mut db, "child");
                replace(&mut db, &c, "new-child");
                assert!(pending(&db, "child").contains(&stop));
                let turn = lease(&mut db, "child");
                assert!(request(&turn).new_events.contains(&stop));
                db.commit_turn(&turn.completion_token).unwrap();
                db.finish(
                    "child",
                    ExecutionCompletedEvent {
                        orchestration_status: S::Terminated.into(),
                        result: Some("stop".into()),
                        ..Default::default()
                    },
                    stamp(12),
                );
            }
            let c = &db.instances["child"];
            assert_eq!(c.status, S::Terminated);
            assert_eq!(
                c.completion.as_ref().unwrap().result.as_deref(),
                Some("stop")
            );
            assert!(c.rewind.is_none());
        }
    }
}
#[test]
fn large_history_streams_separately() {
    let mut db = store();
    for _ in 0..5 {
        db.deliver(
            "root",
            event(
                -1,
                E::GenericEvent(GenericEvent {
                    data: Some("x".repeat(1 << 20)),
                }),
            ),
        )
    }
    db.commit_pending("root");
    fail(&mut db);
    begin(&mut db, "root").unwrap();
    let item = lease(&mut db, "root");
    assert_pair(&item);
    let r = request(&item);
    assert!(r.requires_history_streaming);
    assert!(r.past_events.is_empty());
    assert_eq!(r.execution_id.as_deref(), Some("old"));
}
#[test]
fn streamed_envelope_limit_is_inclusive() {
    let limit = 4 << 20;
    for extra in [0, 1] {
        let mut db = store();
        fail(&mut db);
        let root = &db.instances["root"];
        let history = root.history.clone();
        let completion = root.completion.clone();
        let completed_at = root.completed_at;
        let mut envelope = WorkItem {
            completion_token: "a".repeat(36),
            request: Some(Request::OrchestratorRequest(OrchestratorRequest {
                instance_id: "root".into(),
                execution_id: Some("old".into()),
                requires_history_streaming: true,
                entity_parameters: Some(OrchestratorEntityParameters {
                    entity_message_reorder_window: Some(Default::default()),
                }),
                new_events: vec![
                    HistoryEvent {
                        timestamp: Some(stamp(7)),
                        ..event_at_start()
                    },
                    HistoryEvent {
                        timestamp: Some(stamp(6)),
                        ..event(
                            -1,
                            E::ExecutionRewound(ExecutionRewoundEvent {
                                reason: Some("x".repeat(limit)),
                                ..Default::default()
                            }),
                        )
                    },
                ],
                ..Default::default()
            })),
        };
        let n = 2 * limit + extra - envelope.encoded_len();
        let Some(Request::OrchestratorRequest(r)) = &mut envelope.request else {
            panic!()
        };
        let Some(E::ExecutionRewound(e)) = &mut r.new_events[1].event_type else {
            panic!()
        };
        e.reason = Some("x".repeat(n));
        assert_eq!(envelope.encoded_len(), limit + extra);
        let req = RewindInstanceRequest {
            instance_id: "root".into(),
            reason: Some("x".repeat(n)),
        };
        assert!(req.encoded_len() <= limit);
        let result = db.rewind(req, stamp(6));
        if extra == 0 {
            result.unwrap();
            let item = lease(&mut db, "root");
            assert_eq!(item.encoded_len(), limit);
            assert!(request(&item).requires_history_streaming);
            assert!(request(&item).entity_parameters.is_some())
        } else {
            assert_eq!(result, Err(Code::InvalidArgument));
            let root = &db.instances["root"];
            assert_eq!(root.status, S::Failed);
            assert_eq!(root.history, history);
            assert_eq!(root.completion, completion);
            assert_eq!(root.completed_at, completed_at);
            assert!(root.rewind.is_none());
        }
    }
}
#[test]
fn oversized_inherited_reason_fails_only_the_attempt() {
    let mut db = tree();
    db.deliver("child", raised("preserved"));
    db.commit_pending("child");
    finish(&mut db, "child", S::Failed);
    db.commit_pending("root");
    fail(&mut db);
    let history = db.instances["child"].history.clone();
    db.rewind(
        RewindInstanceRequest {
            instance_id: "root".into(),
            reason: Some("x".repeat((4 << 20) - 512)),
        },
        stamp(6),
    )
    .unwrap();
    let item = lease(&mut db, "root");
    replace(&mut db, &item, &"a".repeat(1024));
    assert!(db.lease("child", 1, 1, stamp(7)).is_none());
    assert_eq!(failure(&db, "child"), "OrchestrationWorkItemTooLarge");
    let child = &db.instances["child"];
    assert!(child.rewind.is_none());
    assert_eq!(child.history.len(), history.len());
    assert_eq!(
        child.history[1..history.len() - 1],
        history[1..history.len() - 1]
    );
    begin(&mut db, "child").unwrap();
    assert_pair(&lease(&mut db, "child"));
}

#[test]
fn split_turn_preserves_marker_and_suffix_across_abandon() {
    let mut db = store();
    for name in ['a', 'b', 'c', 'd'] {
        db.deliver("root", raised(&name.to_string().repeat(1 << 20)));
    }
    let first = lease(&mut db, "root");
    assert!(first.encoded_len() <= 4 << 20);
    let batch = &request(&first).new_events;
    assert_eq!(batch.len(), 4);
    assert_eq!(batch[0].timestamp, Some(stamp(7)));
    assert!(request(&first).requires_history_streaming);
    db.deliver("root", raised("later"));
    db.abandon(&first.completion_token).unwrap();
    let retry = db.lease("root", 1, 0, stamp(12)).unwrap();
    assert_eq!(&request(&retry).new_events, batch);
    db.commit_turn(&retry.completion_token).unwrap();
    assert_eq!(&db.instances["root"].history[1..], batch.as_slice());
    let next = db.lease("root", 1, 0, stamp(13)).unwrap();
    assert_eq!(
        request(&next).new_events[1..],
        [raised(&"d".repeat(1 << 20)), raised("later")]
    );
    assert_eq!(request(&next).new_events[0].timestamp, Some(stamp(13)));
}

#[test]
fn undeliverable_event_fails_only_after_fitting_prefix() {
    let mut db = store();
    db.deliver("root", raised("first"));
    db.deliver("root", raised(&"x".repeat(4 << 20)));
    let first = lease(&mut db, "root");
    assert_eq!(request(&first).new_events[1..], [raised("first")]);
    db.commit_turn(&first.completion_token).unwrap();
    assert!(db.lease("root", 1, 0, stamp(8)).is_none());
    assert_eq!(failure(&db, "root"), "OrchestrationWorkItemTooLarge");
}

#[test]
fn unresolved_entity_call_blocks_entire_rewind_until_matching_result() {
    for id in ["root", "child"] {
        let mut db = tree();
        db.deliver(
            id,
            event(
                8,
                E::EntityOperationCalled(EntityOperationCalledEvent {
                    request_id: "needed".into(),
                    parent_instance_id: Some(id.into()),
                    parent_execution_id: Some("old".into()),
                    ..Default::default()
                }),
            ),
        );
        db.commit_pending(id);
        if id == "child" {
            finish(&mut db, "child", S::Failed);
            db.commit_pending("root");
        }
        fail(&mut db);
        let result = |key: &str| {
            event(
                -1,
                E::EntityOperationCompleted(EntityOperationCompletedEvent {
                    request_id: key.into(),
                    ..Default::default()
                }),
            )
        };
        db.deliver(id, result("other"));
        assert_eq!(begin(&mut db, "root"), Err(Code::FailedPrecondition));
        assert_eq!(db.instances["root"].status, S::Failed);
        assert_eq!(db.instances[id].status, S::Failed);
        db.deliver(id, result("needed"));
        recover(&mut db, "root", "new");
        if id == "child" {
            let child = lease(&mut db, id);
            replace(&mut db, &child, "new-child");
        }
        assert!(pending(&db, id).contains(&result("needed")));
    }
}

#[test]
fn recursive_stop_visits_descendants_without_invalidating_first_lease() {
    let mut db = tree();
    for (task, id) in [(1, "leased"), (2, "idle")] {
        db.deliver("child", created(id, task));
        db.insert(start(
            id,
            Some(ParentInstanceInfo {
                task_scheduled_id: task,
                orchestration_instance: Some(identity("child", "old")),
                ..Default::default()
            }),
        ))
        .unwrap();
    }
    db.commit_pending("child");
    let first = lease(&mut db, "leased");
    fail(&mut db);
    begin(&mut db, "root").unwrap();
    let item = lease(&mut db, "root");
    let stop = event(
        -1,
        E::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some("stop".into()),
            recurse: true,
        }),
    );
    db.deliver("root", stop.clone());
    replace(&mut db, &item, "new");
    let idle = &db.instances["idle"];
    assert_eq!(idle.status, S::Terminated);
    assert!(matches!(
        idle.history[0].event_type,
        Some(E::ExecutionStarted(_))
    ));
    assert_eq!(idle.history[1], stop);
    assert!(matches!(
        idle.history[2].event_type,
        Some(E::ExecutionCompleted(_))
    ));
    assert_eq!(pending(&db, "leased"), std::slice::from_ref(&stop));
    db.commit_turn(&first.completion_token).unwrap();
    assert_eq!(request(&lease(&mut db, "leased")).new_events[1], stop);
    assert!(pending(&db, "child").contains(&stop));
}
