// durabletask-go/internal/inmemory/{server,work,entity}_test.go and durabletasktest/host_test.go.
use anyhow::{Result, bail};
use durabletask::{
    HistoryError, HistoryQuery,
    activity_context::ActivityCall,
    local_host::LocalHost,
    memory_rewind::RewindStore,
    rollover::ContinueAsNew,
    start_request,
    task_registry::{ChildOptions, TaskRegistry},
    wire::{
        OrchestrationStatus as S, history_event::EventType as E,
        orchestrator_action::OrchestratorActionType as A,
        send_entity_message_action::EntityMessageType as M, work_item::Request, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tonic::Code;

fn start(h: &mut LocalHost, id: &str, name: &str, input: Value) {
    h.start(start_request(id, name, None, Some(input)).unwrap())
        .unwrap();
}
fn lease(h: &mut LocalHost, id: &str) -> WorkItem {
    h.lease(id, 1).unwrap()
}
fn turn(item: &WorkItem) -> &OrchestratorRequest {
    let Some(Request::OrchestratorRequest(req)) = &item.request else {
        panic!("expected orchestration")
    };
    req
}
fn activity(item: &WorkItem) -> &ActivityRequest {
    let Some(Request::ActivityRequest(req)) = &item.request else {
        panic!("expected activity")
    };
    req
}
fn response(item: &WorkItem, actions: Vec<A>) -> OrchestratorResponse {
    OrchestratorResponse {
        completion_token: item.completion_token.clone(),
        actions: actions
            .into_iter()
            .enumerate()
            .map(|(id, a)| OrchestratorAction {
                id: id as i32,
                orchestrator_action_type: Some(a),
            })
            .collect(),
        ..Default::default()
    }
}
fn commit(h: &mut LocalHost, id: &str, actions: Vec<A>) {
    let item = lease(h, id);
    h.complete(response(&item, actions)).unwrap();
}
fn schedule(name: &str) -> A {
    A::ScheduleTask(ScheduleTaskAction {
        name: name.into(),
        ..Default::default()
    })
}
fn child(id: &str) -> A {
    A::CreateSubOrchestration(CreateSubOrchestrationAction {
        instance_id: id.into(),
        name: "Child".into(),
        ..Default::default()
    })
}
fn end(status: S, result: &str) -> A {
    A::CompleteOrchestration(CompleteOrchestrationAction {
        orchestration_status: status.into(),
        result: Some(result.into()),
        ..Default::default()
    })
}
fn done(item: &WorkItem, result: &str) -> ActivityResponse {
    ActivityResponse {
        completion_token: item.completion_token.clone(),
        result: Some(result.into()),
        ..Default::default()
    }
}
fn event(kind: E) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(kind),
        ..Default::default()
    }
}
fn signal(name: &str) -> HistoryEvent {
    event(E::EventRaised(EventRaisedEvent {
        name: name.into(),
        input: None,
    }))
}
fn query(execution: &str) -> HistoryQuery {
    HistoryQuery::new(execution, 0, 0).unwrap()
}
fn output(h: &LocalHost, id: &str) -> Value {
    let i = h.instance(id).unwrap();
    assert_eq!(i.status, S::Completed, "{:?}", i.completion);
    serde_json::from_str(i.completion.as_ref().unwrap().result.as_deref().unwrap()).unwrap()
}
fn call(input: Value) -> ActivityCall {
    let mut call = ActivityCall::default();
    call.input = Some(input.to_string());
    call
}

#[test]
fn history_service_distinguishes_public_and_worker_reads() {
    let mut store = RewindStore::default();
    store
        .insert(ExecutionStartedEvent {
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "id".into(),
                execution_id: Some("current".into()),
            }),
            ..Default::default()
        })
        .unwrap();
    store
        .instances
        .get_mut("id")
        .unwrap()
        .history
        .push(signal("event"));
    let host = LocalHost::from_store(store, Timestamp::default());
    for (id, execution, worker, missing) in [
        ("id", None, false, false),
        ("id", Some("current"), false, false),
        ("id", Some("replaced"), false, false),
        ("missing", None, false, false),
        ("missing", Some("replaced"), false, false),
        ("id", Some("current"), true, false),
        ("id", Some("replaced"), true, true),
        ("missing", None, true, true),
    ] {
        let req = StreamInstanceHistoryRequest {
            instance_id: id.into(),
            execution_id: execution.map(str::to_owned),
            for_work_item_processing: worker,
        };
        let mut events = Vec::new();
        let result = host.stream_history(&req, |chunk| {
            events.extend(chunk.events);
            Ok(())
        });
        assert_eq!(result, if missing { Err(Code::NotFound) } else { Ok(()) });
        if id == "id" && !missing {
            assert_eq!(events, [signal("event")]);
        } else {
            assert!(events.is_empty());
        }
    }
}

#[test]
fn closed_stream_reissues_both_leases_in_order() {
    let mut h = LocalHost::default();
    start(&mut h, "id", "Flow", Value::Null);
    commit(&mut h, "id", vec![schedule("activity")]);
    let a = h.lease_activity(1).unwrap();
    h.raise("id", "A", None).unwrap();
    let o = lease(&mut h, "id");
    h.raise("id", "B", None).unwrap();
    h.close_stream(1);
    let next = h.lease("id", 2).unwrap();
    let next_a = h.lease_activity(2).unwrap();
    assert_ne!(o.completion_token, next.completion_token);
    assert_ne!(a.completion_token, next_a.completion_token);
    assert_eq!(activity(&next_a).name, "activity");
    let names: Vec<_> = turn(&next)
        .new_events
        .iter()
        .filter_map(|e| match &e.event_type {
            Some(E::EventRaised(v)) => Some(v.name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(names, ["A", "B"]);
    assert_eq!(h.complete(response(&o, vec![])), Err(Code::NotFound));
    assert_eq!(h.complete_activity(done(&a, "0")), Err(Code::NotFound));
    h.complete(response(&next, vec![])).unwrap();
    h.complete_activity(done(&next_a, "1")).unwrap();
}

#[test]
fn first_lease_recovery_keeps_original_start() {
    for abandon in [false, true] {
        let mut h = LocalHost::default();
        start(&mut h, "id", "Flow", Value::Null);
        let first = lease(&mut h, "id");
        let original = &turn(&first).new_events[1];
        h.close_stream(1);
        if abandon {
            let next = lease(&mut h, "id");
            h.abandon(&next.completion_token).unwrap();
        }
        h.terminate("id", None, false).unwrap();
        let i = h.instance("id").unwrap();
        assert_eq!(i.status, S::Terminated);
        assert_eq!(i.history.len(), 3);
        assert_eq!(&i.history[0], original);
        let Some(E::ExecutionStarted(start)) = &original.event_type else {
            panic!()
        };
        assert_eq!(
            start
                .orchestration_instance
                .as_ref()
                .unwrap()
                .execution_id
                .as_deref(),
            Some(i.execution())
        );
        assert!(matches!(
            i.history[1].event_type,
            Some(E::ExecutionTerminated(_))
        ));
        assert!(matches!(
            i.history[2].event_type,
            Some(E::ExecutionCompleted(_))
        ));
    }
}

#[test]
fn service_count_keeps_intervening_controls() {
    let mut store = RewindStore::default();
    store
        .insert(ExecutionStartedEvent {
            name: "flow".into(),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "id".into(),
                execution_id: Some("exec".into()),
            }),
            ..Default::default()
        })
        .unwrap();
    let pause = event(E::ExecutionSuspended(Default::default()));
    let timer = event(E::TimerFired(TimerFiredEvent {
        timer_id: 1,
        fire_at: None,
    }));
    store.deliver("id", pause.clone());
    store.deliver("id", timer.clone());
    let mut h = LocalHost::from_store(store, Timestamp::default());
    let item = lease(&mut h, "id");
    let mut r = response(&item, vec![]);
    r.num_events_processed = Some(1);
    h.complete(r).unwrap();
    let i = h.instance("id").unwrap();
    assert_eq!(i.history.len(), 4);
    assert_eq!(i.history[1], turn(&item).new_events[1]);
    assert_eq!(i.history[2], pause);
    assert_eq!(i.pending().collect::<Vec<_>>(), [&timer]);
}

#[test]
fn rollover_only_carries_instance_events() {
    let mut h = LocalHost::default();
    start(&mut h, "id", "Flow", Value::Null);
    commit(
        &mut h,
        "id",
        vec![
            schedule("a"),
            A::CreateTimer(CreateTimerAction {
                fire_at: Some(Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
            }),
        ],
    );
    let a = h.lease_activity(1).unwrap();
    h.raise("id", "next", None).unwrap();
    let item = lease(&mut h, "id");
    h.complete_activity(done(&a, "1")).unwrap();
    h.raise("id", "event", None).unwrap();
    h.advance_to(Timestamp {
        seconds: 1,
        nanos: 0,
    })
    .unwrap();
    let mut decision = CompleteOrchestrationAction {
        orchestration_status: S::ContinuedAsNew.into(),
        ..Default::default()
    };
    decision.carryover_events.push(signal("carryover"));
    h.complete(response(&item, vec![A::CompleteOrchestration(decision)]))
        .unwrap();
    let i = h.instance("id").unwrap();
    assert_ne!(Some(i.execution()), turn(&item).execution_id.as_deref());
    let pending = i.pending().collect::<Vec<_>>();
    assert_eq!(pending.len(), 3);
    assert!(matches!(
        pending[0].event_type,
        Some(E::ExecutionStarted(_))
    ));
    assert_eq!(*pending[1], signal("carryover"));
    assert!(matches!(&pending[2].event_type,Some(E::EventRaised(e)) if e.name=="event"));
}

#[test]
fn queued_activity_reports_current_execution_but_cannot_complete_it() {
    let mut h = LocalHost::default();
    start(&mut h, "id", "Flow", Value::Null);
    commit(&mut h, "id", vec![schedule("Q")]);
    let first = h.instance("id").unwrap().execution().to_owned();
    let queued = h.queued_activities()[0].clone();
    h.raise("id", "next", None).unwrap();
    commit(&mut h, "id", vec![end(S::ContinuedAsNew, "1")]);
    commit(&mut h, "id", vec![schedule("R")]);
    let second = h.instance("id").unwrap().execution().to_owned();
    assert_ne!(first, second);
    assert_eq!(h.queued_activities()[0], queued);
    for name in ["Q", "R"] {
        let item = h.lease_activity(1).unwrap();
        assert_eq!(activity(&item).name, name);
        assert_eq!(
            activity(&item)
                .orchestration_instance
                .as_ref()
                .unwrap()
                .execution_id
                .as_ref(),
            Some(&second)
        );
        assert_eq!(
            queued
                .orchestration_instance
                .as_ref()
                .unwrap()
                .execution_id
                .as_ref(),
            Some(&first)
        );
        h.complete_activity(done(&item, &json!(name).to_string()))
            .unwrap();
        let events = h.instance("id").unwrap().pending().collect::<Vec<_>>();
        if name == "Q" {
            assert!(events.is_empty());
        } else {
            assert_eq!(events.len(), 1);
            assert!(
                matches!(&events[0].event_type,Some(E::TaskCompleted(t)) if t.task_scheduled_id==0 && t.result.as_deref()==Some(r#""R""#))
            );
        }
    }
}

#[test]
fn stale_child_cannot_complete_reused_parent_task() {
    let mut h = LocalHost::default();
    start(&mut h, "parent", "Flow", Value::Null);
    commit(&mut h, "parent", vec![child("old")]);
    let old = lease(&mut h, "old");
    let initial = h.instance("parent").unwrap().execution().to_owned();
    h.raise("parent", "next", None).unwrap();
    commit(&mut h, "parent", vec![end(S::ContinuedAsNew, "1")]);
    assert_ne!(initial, h.instance("parent").unwrap().execution());
    commit(&mut h, "parent", vec![child("new")]);
    h.complete(response(&old, vec![end(S::Completed, r#""old""#)]))
        .unwrap();
    assert_eq!(h.instance("parent").unwrap().pending().count(), 0);
    commit(&mut h, "new", vec![end(S::Completed, r#""new""#)]);
    let results = h.instance("parent").unwrap().pending().collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert!(
        matches!(&results[0].event_type,Some(E::SubOrchestrationInstanceCompleted(t)) if t.task_scheduled_id==0 && t.result.as_deref()==Some(r#""new""#))
    );
}

#[test]
fn recursive_termination_respects_child_ownership_and_inflight_turns() {
    let mut h = LocalHost::default();
    start(&mut h, "parent", "Flow", Value::Null);
    let item = lease(&mut h, "parent");
    h.terminate("parent", None, true).unwrap();
    h.complete(response(&item, vec![child("late")])).unwrap();
    assert_eq!(h.instance("late").unwrap().status, S::Terminated);
    h.purge("late").unwrap();
    start(&mut h, "late", "Unrelated", Value::Null);
    commit(&mut h, "late", vec![]);
    h.terminate("parent", None, true).unwrap();
    let replacement = h.instance("late").unwrap();
    assert_eq!(replacement.status, S::Running);
    assert_eq!(replacement.pending().count(), 0);
}

#[test]
fn abandoned_terminal_activity_is_not_requeued() {
    let mut h = LocalHost::default();
    start(&mut h, "id", "Flow", Value::Null);
    commit(&mut h, "id", vec![schedule("activity")]);
    let a = h.lease_activity(1).unwrap();
    h.terminate("id", None, false).unwrap();
    commit(&mut h, "id", vec![end(S::Terminated, "null")]);
    h.abandon_activity(&a.completion_token).unwrap();
    assert!(h.queued_activities().is_empty());
    assert!(h.lease_activity(2).is_none());
}

#[test]
fn oversized_request_and_poison_work_are_bounded() {
    let mut h = LocalHost::default();
    let req = start_request("id", "Any", None, Some(json!("x".repeat(5 << 20)))).unwrap();
    assert_eq!(h.start(req), Err(Code::ResourceExhausted));
    assert!(h.instance("id").is_none());
    let mut store = RewindStore::default();
    store
        .insert(ExecutionStartedEvent {
            name: "flow".into(),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "id".into(),
                execution_id: Some("exec".into()),
            }),
            ..Default::default()
        })
        .unwrap();
    store.commit_pending("id");
    store.deliver(
        "id",
        event(E::EventRaised(EventRaisedEvent {
            name: "big".into(),
            input: Some("x".repeat(4 << 20)),
        })),
    );
    let mut h = LocalHost::from_store(store, Timestamp::default());
    assert!(h.lease("id", 1).is_none());
    let i = h.instance("id").unwrap();
    assert_eq!(i.status, S::Failed);
    assert_eq!(
        i.completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap()
            .error_type,
        "OrchestrationWorkItemTooLarge"
    );
    assert!(h.lease("id", 2).is_none());
}

#[test]
fn invalid_entity_actions_fail_before_any_effect() {
    let id = uuid::Uuid::new_v4().to_string();
    for message in [
        M::EntityOperationCalled(EntityOperationCalledEvent {
            request_id: "bad-id".into(),
            operation: "get".into(),
            target_instance_id: Some("@counter@a".into()),
            ..Default::default()
        }),
        M::EntityOperationSignaled(EntityOperationSignaledEvent {
            operation: "add".into(),
            target_instance_id: Some("@counter@a".into()),
            ..Default::default()
        }),
        M::EntityOperationCalled(EntityOperationCalledEvent {
            request_id: id.clone(),
            operation: "get".into(),
            target_instance_id: Some("counter".into()),
            ..Default::default()
        }),
        M::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: id,
            lock_set: vec!["@counter@a".into(), "not-an-entity".into()],
            ..Default::default()
        }),
    ] {
        let mut h = LocalHost::default();
        start(&mut h, "id", "Flow", Value::Null);
        commit(
            &mut h,
            "id",
            vec![
                schedule("must-not-run"),
                A::SendEntityMessage(SendEntityMessageAction {
                    entity_message_type: Some(message),
                }),
            ],
        );
        let i = h.instance("id").unwrap();
        assert_eq!(i.status, S::Failed);
        let failure = i
            .completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap();
        assert_eq!(failure.error_type, "InvalidEntityMessage");
        assert!(failure.is_non_retriable);
        assert!(h.queued_activities().is_empty());
        assert!(
            !i.history
                .iter()
                .any(|e| matches!(e.event_type, Some(E::TaskScheduled(_))))
        );
    }
}

#[test]
fn registry_runs_sequential_and_failing_activities() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_activity(
        "Hello",
        "",
        Some(Box::new(|_, input| {
            Ok(json!(format!("Hello, {}!", input.as_str().unwrap())))
        })),
    )?;
    registry.add_activity("Fail", "", Some(Box::new(|_, _| bail!("boom"))))?;
    registry.add_orchestrator(
        "Sequence",
        "",
        &["Hello"],
        Some(Box::new(|o, _| {
            let mut replies = vec![];
            for city in ["Tokyo", "London", "Seattle"] {
                replies.push(o.context.call_activity("Hello", &call(json!(city)), None)?);
            }
            Ok(Value::Array(replies))
        })),
    )?;
    registry.add_orchestrator(
        "CallsFail",
        "",
        &["Fail"],
        Some(Box::new(|o, _| {
            o.context
                .call_activity("Fail", &ActivityCall::default(), None)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "id", "Sequence", Value::Null);
    start(&mut h, "failed", "CallsFail", Value::Null);
    h.drive(&registry.executor(), 20)?;
    assert_eq!(
        output(&h, "id"),
        json!(["Hello, Tokyo!", "Hello, London!", "Hello, Seattle!"])
    );
    let history = h.history("id", &query(""))?;
    assert_eq!(
        history.execution_id.as_deref(),
        Some(h.instance("id").unwrap().execution())
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|e| matches!(e.event_type, Some(E::TaskScheduled(_))))
            .count(),
        3
    );
    assert!(matches!(
        history.events.last().unwrap().event_type,
        Some(E::ExecutionCompleted(_))
    ));
    let failed = h.instance("failed").unwrap();
    assert_eq!(failed.status, S::Failed);
    assert!(
        failed
            .completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("boom")
    );
    Ok(())
}

#[test]
fn registry_rollover_and_history_identity() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Counter",
        "",
        &[],
        Some(Box::new(|o, n| {
            let n = n.as_i64().unwrap();
            if n < 5 {
                o.context.continue_as_new(ContinueAsNew {
                    input: Some(json!(n + 1)),
                    ..Default::default()
                })?;
            }
            Ok(json!(n))
        })),
    )?;
    registry.add_orchestrator(
        "Waiter",
        "",
        &[],
        Some(Box::new(|o, n| {
            if n == 0 {
                o.context.wait_event("next")?;
                o.context.continue_as_new(ContinueAsNew {
                    input: Some(json!(1)),
                    ..Default::default()
                })?;
            }
            Ok(n)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "id", "Counter", json!(0));
    start(&mut h, "wait", "Waiter", json!(0));
    h.drive(&registry.executor(), 12)?;
    assert_eq!(output(&h, "id"), json!(5));
    let history = h.history("id", &query(""))?;
    assert_eq!(
        history.execution_id.as_deref(),
        Some(h.instance("id").unwrap().execution())
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|e| matches!(e.event_type, Some(E::ExecutionStarted(_))))
            .count(),
        1
    );
    let old = h.instance("wait").unwrap().execution().to_string();
    assert!(!old.is_empty());
    h.raise("wait", "next", None).unwrap();
    h.drive(&registry.executor(), 3)?;
    assert_eq!(output(&h, "wait"), json!(1));
    assert_ne!(h.instance("wait").unwrap().execution(), old);
    for id in [old.as_str(), "made-up"] {
        assert_eq!(
            h.history("wait", &query(id)),
            Err(HistoryError::ExecutionMismatch)
        );
    }
    let mut count = 0;
    assert_eq!(
        h.visit_history("wait", &query(&old), |_| count += 1),
        Err(HistoryError::ExecutionMismatch)
    );
    assert_eq!(count, 0);
    assert_eq!(
        h.history("wait", &query(""))?.execution_id.as_deref(),
        Some(h.instance("wait").unwrap().execution())
    );
    let missing = h.history("missing", &query(""))?;
    assert!(missing.execution_id.is_none() && missing.events.is_empty());
    assert_eq!(
        h.history("missing", &query(&old)),
        Err(HistoryError::ExecutionMismatch)
    );
    Ok(())
}

#[test]
fn child_results_and_failures_reach_the_parent() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Child",
        "",
        &[],
        Some(Box::new(|_, n| {
            let n = n.as_i64().unwrap();
            if n < 0 {
                bail!("negative input");
            }
            Ok(json!(n * 2))
        })),
    )?;
    registry.add_orchestrator(
        "Parent",
        "",
        &[],
        Some(Box::new(|o, input| {
            o.call_child(
                "Child",
                &ChildOptions {
                    instance_id: Some(format!("{}-child", o.context.instance_id)),
                    input: Some(input.to_string()),
                    ..Default::default()
                },
                None,
            )
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "good", "Parent", json!(21));
    start(&mut h, "bad", "Parent", json!(-1));
    h.drive(&registry.executor(), 10)?;
    assert_eq!(output(&h, "good"), json!(42));
    assert_eq!(
        h.instance("good-child")
            .unwrap()
            .parent
            .as_ref()
            .unwrap()
            .orchestration_instance
            .as_ref()
            .unwrap()
            .instance_id,
        "good"
    );
    let failed = h.instance("bad").unwrap();
    assert_eq!(failed.status, S::Failed);
    assert!(
        failed
            .completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("negative input")
    );
    Ok(())
}

#[test]
fn logical_time_advances_real_durable_waits() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "LongTimer",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.context.timer(Duration::from_secs(86400))?;
            Ok(json!("done"))
        })),
    )?;
    registry.add_orchestrator(
        "Approval",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.context.timer(Duration::from_millis(10))?;
            Ok(o.context
                .wait_any_event(&["Approve"], Duration::from_secs(5))?
                .unwrap()
                .1)
        })),
    )?;
    registry.add_orchestrator(
        "TimesOut",
        "",
        &[],
        Some(Box::new(|o, _| {
            Ok(json!(
                o.context
                    .wait_any_event(&["Never"], Duration::from_millis(10))?
                    .is_none()
            ))
        })),
    )?;
    let mut h = LocalHost::default();
    for name in ["LongTimer", "Approval", "TimesOut"] {
        start(&mut h, name, name, Value::Null);
    }
    h.raise("Approval", "Approve", Some(json!("alice")))
        .unwrap();
    h.drive(&registry.executor(), 6)?;
    h.advance_to(Timestamp {
        seconds: 0,
        nanos: 10_000_000,
    })
    .unwrap();
    h.drive(&registry.executor(), 6)?;
    assert_eq!(output(&h, "Approval"), json!("alice"));
    assert_eq!(output(&h, "TimesOut"), json!(true));
    assert_eq!(h.instance("LongTimer").unwrap().status, S::Running);
    h.advance_to(Timestamp {
        seconds: 86400,
        nanos: 0,
    })
    .unwrap();
    h.drive(&registry.executor(), 2)?;
    assert_eq!(output(&h, "LongTimer"), json!("done"));
    Ok(())
}

#[test]
fn oversized_history_and_pending_events_span_deliveries() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_activity("Echo", "", Some(Box::new(|_, input| Ok(input))))?;
    registry.add_orchestrator(
        "EchoHistory",
        "",
        &["Echo"],
        Some(Box::new(|o, mut input| {
            for _ in 0..8 {
                input = o.context.call_activity("Echo", &call(input), None)?;
            }
            Ok(json!(input.as_str().unwrap().len()))
        })),
    )?;
    registry.add_orchestrator(
        "TwoEvents",
        "",
        &[],
        Some(Box::new(|o, _| {
            let mut total = 0;
            for name in ["A", "B"] {
                total += o
                    .context
                    .wait_any_event(&[name], Duration::from_secs(60))?
                    .unwrap()
                    .1
                    .as_str()
                    .unwrap()
                    .len();
            }
            Ok(json!(total))
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "echo", "EchoHistory", json!("x".repeat(384 << 10)));
    h.drive(&registry.executor(), 20)?;
    assert_eq!(output(&h, "echo"), json!(384 << 10));
    let mut chunks = 0;
    h.stream_history(&query("").request("echo")?, |_| {
        chunks += 1;
        Ok(())
    })
    .unwrap();
    assert!(chunks > 1);
    let mut req = start_request("two", "TwoEvents", None, None)?;
    let due = Timestamp {
        seconds: 0,
        nanos: 500_000_000,
    };
    req.scheduled_start_timestamp = Some(due);
    h.start(req).unwrap();
    for name in ["A", "B"] {
        h.raise("two", name, Some(json!("x".repeat(3 << 20))))
            .unwrap();
    }
    assert_eq!(h.drive(&registry.executor(), 3)?, 0);
    h.advance_to(due).unwrap();
    assert_eq!(h.drive(&registry.executor(), 4)?, 2);
    assert_eq!(output(&h, "two"), json!(6 << 20));
    Ok(())
}

#[test]
fn final_decisions_record_but_do_not_dispatch_activities() -> Result<()> {
    let mut registry = TaskRegistry::default();
    let target = Arc::new(AtomicUsize::new(0));
    let control = Arc::new(AtomicUsize::new(0));
    for (name, seen) in [("Target", target.clone()), ("Control", control.clone())] {
        registry.add_activity(
            name,
            "",
            Some(Box::new(move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(Value::Null)
            })),
        )?;
    }
    registry.add_orchestrator(
        "Flow",
        "",
        &["Target", "Control"],
        Some(Box::new(|o, input| {
            if input == 1 {
                o.context
                    .call_activity("Control", &ActivityCall::default(), None)?;
                return Ok(input);
            }
            o.context
                .schedule_activity("Target", &ActivityCall::default())?;
            if input == 0 {
                o.context.continue_as_new(ContinueAsNew {
                    input: Some(json!(1)),
                    ..Default::default()
                })?;
            }
            Ok(json!("done"))
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "final", "Flow", Value::Null);
    start(&mut h, "next", "Flow", json!(0));
    h.drive(&registry.executor(), 8)?;
    assert_eq!(output(&h, "final"), json!("done"));
    assert_eq!(output(&h, "next"), json!(1));
    assert_eq!(target.load(Ordering::SeqCst), 0);
    assert_eq!(control.load(Ordering::SeqCst), 1);
    assert!(
        h.instance("final")
            .unwrap()
            .history
            .iter()
            .any(|e| matches!(&e.event_type,Some(E::TaskScheduled(t)) if t.name=="Target"))
    );
    Ok(())
}

#[test]
fn rewind_and_restart_refresh_execution_identity() -> Result<()> {
    let repaired = Arc::new(AtomicBool::new(false));
    let enabled = repaired.clone();
    let mut registry = TaskRegistry::default();
    registry.add_activity(
        "Flaky",
        "",
        Some(Box::new(move |_, _| {
            if !enabled.load(Ordering::SeqCst) {
                bail!("dependency unavailable");
            }
            Ok(Value::Null)
        })),
    )?;
    registry.add_orchestrator(
        "Counter",
        "",
        &["Flaky"],
        Some(Box::new(|o, input| {
            let n = input.as_i64().unwrap();
            if n < 2 {
                o.context.continue_as_new(ContinueAsNew {
                    input: Some(json!(n + 1)),
                    ..Default::default()
                })?;
            } else {
                o.context
                    .call_activity("Flaky", &ActivityCall::default(), None)?;
            }
            Ok(input)
        })),
    )?;
    let mut h = LocalHost::default();
    let mut ids = std::collections::HashSet::new();
    let mut check = |h: &LocalHost, id: &str, status: S| {
        let i = h.instance(id).unwrap();
        assert_eq!(i.status, status);
        assert_eq!(i.execution().len(), 32);
        assert!(
            i.execution()
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert!(ids.insert(i.execution().to_owned()));
    };
    start(&mut h, "id", "Counter", json!(2));
    start(&mut h, "other", "Counter", json!(0));
    h.drive(&registry.executor(), 16)?;
    check(&h, "id", S::Failed);
    check(&h, "other", S::Failed);
    assert_eq!(
        h.history("other", &query(""))?.execution_id.as_deref(),
        Some(h.instance("other").unwrap().execution())
    );
    h.restart("id").unwrap();
    h.drive(&registry.executor(), 8)?;
    check(&h, "id", S::Failed);
    repaired.store(true, Ordering::SeqCst);
    h.rewind("id", "repaired").unwrap();
    h.drive(&registry.executor(), 10)?;
    check(&h, "id", S::Completed);
    assert_eq!(output(&h, "id"), json!(2));
    Ok(())
}

#[test]
fn scheduled_pause_and_terminal_rewind_gate() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator("Done", "", &[], Some(Box::new(|_, _| Ok(Value::Null))))?;
    registry.add_orchestrator(
        "Waiting",
        "",
        &[],
        Some(Box::new(|o, _| o.context.wait_event("finish"))),
    )?;
    let mut h = LocalHost::default();
    assert_eq!(h.rewind("missing", ""), Err(Code::NotFound));
    start(&mut h, "done", "Done", Value::Null);
    start(&mut h, "waiting", "Waiting", Value::Null);
    h.drive(&registry.executor(), 4)?;
    for id in ["done", "waiting"] {
        assert_eq!(h.rewind(id, ""), Err(Code::FailedPrecondition));
    }
    h.suspend("waiting").unwrap();
    assert_eq!(h.rewind("waiting", ""), Err(Code::FailedPrecondition));
    h.terminate("waiting", None, false).unwrap();
    h.drive(&registry.executor(), 2)?;
    assert_eq!(h.instance("waiting").unwrap().status, S::Terminated);
    assert_eq!(h.rewind("waiting", ""), Err(Code::FailedPrecondition));
    let mut req = start_request("later", "Done", None, None)?;
    req.scheduled_start_timestamp = Some(Timestamp {
        seconds: 3600,
        nanos: 0,
    });
    h.start(req).unwrap();
    h.suspend("later").unwrap();
    assert!(h.lease("later", 1).is_none());
    h.resume("later").unwrap();
    assert_eq!(h.instance("later").unwrap().status, S::Pending);
    assert!(h.lease("later", 1).is_none());
    h.suspend("later").unwrap();
    h.terminate("later", None, false).unwrap();
    assert_eq!(h.instance("later").unwrap().status, S::Terminated);
    Ok(())
}

#[test]
fn suspension_and_recursive_stop_drive_registered_children() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Waiter",
        "",
        &[],
        Some(Box::new(|o, _| {
            Ok(o.context
                .wait_any_event(&["Go"], Duration::from_secs(60))?
                .unwrap()
                .1)
        })),
    )?;
    registry.add_orchestrator(
        "Parent",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.call_child(
                "Waiter",
                &ChildOptions {
                    instance_id: Some("child".into()),
                    ..Default::default()
                },
                None,
            )
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "id", "Waiter", Value::Null);
    h.drive(&registry.executor(), 2)?;
    h.suspend("id").unwrap();
    assert_eq!(h.instance("id").unwrap().status, S::Suspended);
    assert_eq!(h.purge("id"), Err(Code::FailedPrecondition));
    h.raise("id", "Go", Some(json!("done"))).unwrap();
    h.resume("id").unwrap();
    h.drive(&registry.executor(), 2)?;
    assert_eq!(output(&h, "id"), json!("done"));
    assert_eq!(h.suspend("id"), Err(Code::FailedPrecondition));
    start(&mut h, "parent", "Parent", Value::Null);
    h.drive(&registry.executor(), 4)?;
    assert_eq!(h.instance("child").unwrap().status, S::Running);
    h.terminate("parent", Some(r#""stopped""#.into()), true)
        .unwrap();
    h.drive(&registry.executor(), 6)?;
    for id in ["child", "parent"] {
        assert_eq!(h.instance(id).unwrap().status, S::Terminated);
    }
    Ok(())
}

#[test]
fn unsupported_hub_query_returns_unimplemented() {
    let err = LocalHost::default()
        .query(QueryInstancesRequest {
            query: Some(InstanceQuery {
                task_hub_names: vec!["hub".into()],
                ..Default::default()
            }),
        })
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<durabletask::ClientError>(),
        Some(&durabletask::ClientError::FeatureNotSupported)
    );
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        Code::Unimplemented
    );
}

#[test]
fn rewind_replays_only_failed_work_across_generations() -> Result<()> {
    for mode in ["activity", "child", "purged-child", "nested-child"] {
        let mut registry = TaskRegistry::default();
        let repaired = Arc::new(AtomicBool::new(false));
        let good = Arc::new(AtomicUsize::new(0));
        let parent_good = Arc::new(AtomicUsize::new(0));
        let failed = Arc::new(AtomicUsize::new(0));
        for (name, count, value) in [
            ("Good", good.clone(), "kept"),
            ("ParentGood", parent_good.clone(), "parent"),
        ] {
            registry.add_activity(
                name,
                "",
                Some(Box::new(move |_, _| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(json!(value))
                })),
            )?;
        }
        let fixed = repaired.clone();
        let calls = failed.clone();
        registry.add_activity(
            "Flaky",
            "",
            Some(Box::new(move |_, input| {
                calls.fetch_add(1, Ordering::SeqCst);
                if !fixed.load(Ordering::SeqCst) {
                    bail!("dependency unavailable")
                }
                Ok(json!(format!("recovered:{}", input.as_str().unwrap())))
            })),
        )?;
        registry.add_orchestrator(
            "Leaf",
            "",
            &["Good", "Flaky"],
            Some(Box::new(|o, input| {
                let first = o
                    .context
                    .call_activity("Good", &ActivityCall::default(), None)?;
                let result = o.context.call_activity("Flaky", &call(input), None)?;
                Ok(json!(format!(
                    "{}:{}",
                    first.as_str().unwrap(),
                    result.as_str().unwrap()
                )))
            })),
        )?;
        registry.add_orchestrator(
            "Parent",
            "",
            &["ParentGood"],
            Some(Box::new(move |o, input| {
                let first =
                    o.context
                        .call_activity("ParentGood", &ActivityCall::default(), None)?;
                let name = if mode == "nested-child" && o.context.instance_id == "root" {
                    "Parent"
                } else {
                    "Leaf"
                };
                let result = o.call_child(
                    name,
                    &ChildOptions {
                        instance_id: Some(format!("{}-child", o.context.instance_id)),
                        input: Some(input.to_string()),
                        ..Default::default()
                    },
                    None,
                )?;
                Ok(json!(format!(
                    "{}:{}",
                    first.as_str().unwrap(),
                    result.as_str().unwrap()
                )))
            })),
        )?;
        let depth = match mode {
            "activity" => 0,
            "nested-child" => 2,
            _ => 1,
        };
        let ids = &["root", "root-child", "root-child-child"][..=depth];
        let mut h = LocalHost::default();
        start(
            &mut h,
            "root",
            if depth == 0 { "Leaf" } else { "Parent" },
            json!("payload"),
        );
        h.drive(&registry.executor(), 32)?;
        let before: Vec<_> = ids
            .iter()
            .map(|id| {
                let i = h.instance(id).unwrap();
                assert_eq!(i.status, S::Failed);
                i.execution().to_owned()
            })
            .collect();
        let at = h.instance("root").unwrap().completed_at.unwrap();
        if mode == "purged-child" {
            h.purge("root-child").unwrap();
        }
        repaired.store(true, Ordering::SeqCst);
        h.rewind("root", "dependency repaired").unwrap();
        h.drive(&registry.executor(), 32)?;
        assert_eq!(
            output(&h, "root"),
            json!(format!("{}kept:recovered:payload", "parent:".repeat(depth)))
        );
        let root = h.instance("root").unwrap();
        assert!(root.completion.as_ref().unwrap().failure_details.is_none());
        let done = root.completed_at.unwrap();
        assert!((done.seconds, done.nanos) >= (at.seconds, at.nanos));
        assert_eq!(
            good.load(Ordering::SeqCst),
            if mode == "purged-child" { 2 } else { 1 }
        );
        assert_eq!(failed.load(Ordering::SeqCst), 2);
        assert_eq!(parent_good.load(Ordering::SeqCst), depth);
        for (index, id) in ids.iter().enumerate() {
            let history = h.history(id, &query(""))?;
            assert_ne!(history.execution_id.as_deref().unwrap(), before[index]);
            let mut markers = 0;
            for e in history.events {
                match e.event_type {
                    Some(E::TaskFailed(_) | E::SubOrchestrationInstanceFailed(_)) => {
                        panic!("stale failure in {id}")
                    }
                    Some(E::ExecutionRewound(r)) => {
                        markers += 1;
                        assert_eq!(r.reason.as_deref(), Some("dependency repaired"));
                    }
                    Some(E::ExecutionStarted(s)) if index > 0 => {
                        let owner = s.parent_instance.unwrap().orchestration_instance.unwrap();
                        assert_eq!(
                            owner.execution_id.as_deref(),
                            Some(h.instance(ids[index - 1]).unwrap().execution())
                        );
                    }
                    _ => {}
                }
            }
            assert_eq!(
                markers,
                if mode == "purged-child" && index > 0 {
                    0
                } else {
                    1
                }
            );
        }
    }
    Ok(())
}

#[test]
fn rewind_rejects_unrelated_child_until_purged() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Unrelated",
        "",
        &[],
        Some(Box::new(|o, _| o.context.wait_event("release"))),
    )?;
    registry.add_orchestrator("Child", "", &[], Some(Box::new(|_, _| Ok(json!("owned")))))?;
    registry.add_orchestrator(
        "Parent",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.call_child(
                "Child",
                &ChildOptions {
                    instance_id: Some("shared".into()),
                    ..Default::default()
                },
                None,
            )
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "shared", "Unrelated", Value::Null);
    h.drive(&registry.executor(), 2)?;
    let original = h.instance("shared").unwrap().execution().to_string();
    start(&mut h, "parent", "Parent", Value::Null);
    h.drive(&registry.executor(), 4)?;
    let parent = h.instance("parent").unwrap();
    assert_eq!(parent.status, S::Failed);
    assert!(
        parent
            .completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("already exists")
    );
    assert_eq!(h.rewind("parent", ""), Err(Code::AlreadyExists));
    let other = h.instance("shared").unwrap();
    assert_eq!(other.execution(), original);
    assert_eq!(other.status, S::Running);
    assert!(
        other
            .history
            .iter()
            .any(|e| matches!(&e.event_type, Some(E::ExecutionStarted(s)) if s.name=="Unrelated"))
    );
    h.raise("shared", "release", None).unwrap();
    h.drive(&registry.executor(), 2)?;
    h.purge("shared").unwrap();
    h.rewind("parent", "").unwrap();
    h.drive(&registry.executor(), 8)?;
    assert_eq!(output(&h, "parent"), json!("owned"));
    Ok(())
}

#[test]
fn query_restart_and_purge_terminal_instances() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator("Echo", "", &[], Some(Box::new(|_, v| Ok(v))))?;
    let mut h = LocalHost::default();
    for id in ["echo-0", "echo-1", "echo-2"] {
        start(&mut h, id, "Echo", json!("hi"));
    }
    h.drive(&registry.executor(), 4)?;
    assert_eq!(
        h.start(start_request("echo-0", "Echo", None, None)?),
        Err(Code::AlreadyExists)
    );
    assert!(matches!(h.metadata("missing"), Err(Code::NotFound)));
    let page = |token, fetch| {
        h.query(QueryInstancesRequest {
            query: Some(InstanceQuery {
                instance_id_prefix: Some("echo-".into()),
                max_instance_count: 2,
                continuation_token: token,
                fetch_inputs_and_outputs: fetch,
                ..Default::default()
            }),
        })
    };
    let first = page(None, true)?;
    assert_eq!(first.orchestration_state.len(), 2);
    assert_eq!(
        first.orchestration_state[0].output.as_deref(),
        Some(r#""hi""#)
    );
    assert!(
        first
            .continuation_token
            .as_ref()
            .is_some_and(|s| !s.is_empty())
    );
    let second = page(first.continuation_token, false)?;
    assert_eq!(second.orchestration_state.len(), 1);
    assert!(second.orchestration_state[0].output.is_none());
    assert!(second.continuation_token.is_none());
    let listed = h.list_instance_ids(ListInstanceIdsRequest {
        runtime_status: vec![S::Completed.into()],
        ..Default::default()
    })?;
    assert_eq!(listed.instance_ids, ["echo-0", "echo-1", "echo-2"]);
    let new_id = h.restart_as_new("echo-0").unwrap();
    assert_ne!(new_id, "echo-0");
    h.drive(&registry.executor(), 2)?;
    assert_eq!(output(&h, &new_id), json!("hi"));
    h.purge("echo-0").unwrap();
    assert_eq!(h.purge("echo-0"), Err(Code::NotFound));
    let result = h.purge_batch(&["echo-1", "echo-2"]).unwrap();
    assert_eq!(result.deleted_instance_count, 2);
    start(&mut h, "live", "Echo", Value::Null);
    let item = lease(&mut h, "live");
    assert!(h.metadata("live").unwrap().created_timestamp.is_some());
    let result = h
        .purge_filtered(&durabletask::PurgeFilter {
            runtime_status: vec![S::Completed],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(result.deleted_instance_count, 1);
    assert_eq!(result.is_complete, Some(true));
    assert!(h.instance("live").is_some());
    h.abandon(&item.completion_token).unwrap();
    Ok(())
}

#[test]
fn unsafe_rewind_fails_without_repeating_effects() -> Result<()> {
    for child in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut registry = TaskRegistry::default();
        for name in ["handled", "good", "terminal"] {
            let seen = calls.clone();
            registry.add_activity(
                name,
                "",
                Some(Box::new(move |_, _| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    if name != "good" {
                        bail!("{name}");
                    }
                    Ok(json!("kept"))
                })),
            )?;
        }
        registry.add_orchestrator(
            "Unsafe",
            "",
            &["handled", "good", "terminal"],
            Some(Box::new(|o, _| {
                let call = ActivityCall::default();
                match o.context.call_activity("handled", &call, None) {
                    Err(e) if e.to_string().contains("handled") => (),
                    Err(e) => return Err(e),
                    Ok(_) => bail!("expected a handled failure"),
                }
                o.context.call_activity("good", &call, None)?;
                o.context.call_activity("terminal", &call, None)
            })),
        )?;
        registry.add_orchestrator(
            "Parent",
            "",
            &[],
            Some(Box::new(|o, _| {
                o.call_child(
                    "Unsafe",
                    &ChildOptions {
                        instance_id: Some("unsafe-child".into()),
                        ..Default::default()
                    },
                    None,
                )
            })),
        )?;
        let mut h = LocalHost::default();
        start(
            &mut h,
            "root",
            if child { "Parent" } else { "Unsafe" },
            Value::Null,
        );
        h.drive(&registry.executor(), 16)?;
        let failed = h.instance("root").unwrap();
        assert_eq!(failed.status, S::Failed);
        let old = failed.execution().to_owned();
        h.rewind("root", "").unwrap();
        h.drive(&registry.executor(), 8)?;
        let root = h.instance("root").unwrap();
        assert_eq!(root.status, S::Failed);
        assert_eq!(root.execution() != old, child);
        let rejected = h
            .instance(if child { "unsafe-child" } else { "root" })
            .unwrap();
        let failure = rejected
            .completion
            .as_ref()
            .unwrap()
            .failure_details
            .as_ref()
            .unwrap();
        assert_eq!(failure.error_type, "UnsafeRewind");
        assert!(failure.is_non_retriable);
        assert!(
            failure
                .error_message
                .contains("cannot safely rewind this history")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
    Ok(())
}

// durabletask-go/durabletasktest/entity_test.go and internal/inmemory/entity_test.go.
use durabletask::{EntityId, SignalEntityOptions, local_host::entity_call_failure};
use prost::Message;

fn counter_registry() -> Result<TaskRegistry> {
    let mut r = TaskRegistry::default();
    r.add_entity(
        "counter",
        Some(Box::new(|ctx| {
            let n = ctx.state::<i64>()?.unwrap_or_default();
            match ctx.operation() {
                "add" => {
                    let v = n + ctx.input::<i64>()?;
                    ctx.set_state(&v)?;
                    Ok(Some(json!(v)))
                }
                "get" => Ok(Some(json!(n))),
                "delete" => {
                    ctx.delete_state();
                    Ok(None)
                }
                "fail" => bail!("counter failed"),
                "forward" => {
                    let target = EntityId::new("counter", &ctx.input::<String>()?)?;
                    ctx.signal(&target, "add", Some(json!(n)), None)?;
                    Ok(None)
                }
                "start" => {
                    let instance_id = ctx.input()?;
                    ctx.start_orchestration(StartNewOrchestrationAction {
                        instance_id,
                        name: "Echo".into(),
                        input: Some(n.to_string()),
                        ..Default::default()
                    })?;
                    Ok(None)
                }
                other => bail!("unknown operation {other}"),
            }
        })),
    )?;
    Ok(r)
}

fn msg(key: &str, op: &str, input: Value) -> SignalEntityRequest {
    SignalEntityOptions::default()
        .with_input(Some(input))
        .unwrap()
        .into_request(&EntityId::new("counter", key).unwrap(), op)
        .unwrap()
}
fn read_counter(h: &LocalHost, key: &str) -> Option<i64> {
    h.get_entity(&EntityId::new("counter", key).unwrap(), true)?
        .serialized_state?
        .parse()
        .ok()
}
fn batch(w: &WorkItem) -> &EntityRequest {
    let Some(Request::EntityRequestV2(r)) = &w.request else {
        panic!("not an entity request")
    };
    r
}
fn settle(h: &mut LocalHost, w: &WorkItem, r: &TaskRegistry) -> Result<()> {
    h.complete_entity(
        r.entities
            .execute_v2(batch(w).clone(), w.completion_token.clone())?,
    )
    .unwrap();
    Ok(())
}
fn entity_signal(e: &HistoryEvent) -> &EntityOperationSignaledEvent {
    let Some(E::EntityOperationSignaled(s)) = &e.event_type else {
        panic!("not a signal")
    };
    s
}
fn cleanup(h: &mut LocalHost) -> CleanEntityStorageResponse {
    h.clean_entity_storage(CleanEntityStorageRequest {
        remove_empty_entities: true,
        release_orphaned_locks: true,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn client_entity_signals_validate_and_respect_logical_deadlines() -> Result<()> {
    let r = counter_registry()?;
    let mut h = LocalHost::default();
    let id = EntityId::new("counter", "a")?;
    assert!(h.get_entity(&id, true).is_none());
    let mut first = msg("a", "add", json!(2));
    first.request_id = "bad-id".into();
    let err = h.signal_entity(first.clone()).unwrap_err();
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        Code::InvalidArgument
    );
    assert!(
        h.query_entities(QueryEntitiesRequest {
            query: Some(EntityQuery {
                include_transient: true,
                ..Default::default()
            })
        })?
        .entities
        .is_empty()
    );
    first.request_id.clear();
    h.signal_entity(first)?;
    let second = msg("a", "add", json!(3));
    let supplied = second.request_id.clone();
    h.signal_entity(second)?;
    let item = h.lease_entity(7).unwrap();
    let ops = &batch(&item).operation_requests;
    assert_eq!(ops.len(), 2);
    uuid::Uuid::parse_str(&entity_signal(&ops[0]).request_id)?;
    assert_eq!(entity_signal(&ops[1]).request_id, supplied);
    settle(&mut h, &item, &r)?;
    assert_eq!(read_counter(&h, "a"), Some(5));
    let meta = h.get_entity(&id, false).unwrap();
    assert_eq!(meta.instance_id, id.to_string());
    assert!(meta.serialized_state.is_none() && meta.locked_by.is_none());
    let mut bad = msg("a", "add", Value::Null);
    bad.name.clear();
    assert_eq!(
        h.signal_entity(bad)
            .unwrap_err()
            .downcast_ref::<durabletask::ClientError>(),
        Some(&durabletask::ClientError::InvalidArgument)
    );
    let mut later = msg("later", "add", json!(1));
    later.scheduled_time = Some(Timestamp {
        seconds: 0,
        nanos: 300_000_000,
    });
    h.signal_entity(later)?;
    h.advance_to(Timestamp {
        seconds: 0,
        nanos: 299_999_999,
    })
    .unwrap();
    assert_eq!(h.drive(&r.executor(), 3)?, 0);
    assert_eq!(read_counter(&h, "later"), None);
    h.advance_to(Timestamp {
        seconds: 0,
        nanos: 300_000_000,
    })
    .unwrap();
    h.drive(&r.executor(), 3)?;
    assert_eq!(read_counter(&h, "later"), Some(1));
    Ok(())
}

#[test]
fn workflow_signal_precedes_call_and_failures_are_typed() -> Result<()> {
    let mut r = counter_registry()?;
    r.add_orchestrator(
        "UseCounter",
        "",
        &[],
        Some(Box::new(|o, _| {
            let id = EntityId::new("counter", "orch")?;
            o.signal_entity(&id, "add", Some(&json!(10)))?;
            o.context.call_entity(&id, "add", Some(&json!(5)))
        })),
    )?;
    r.add_orchestrator(
        "CallFails",
        "",
        &[],
        Some(Box::new(|o, _| {
            match o
                .context
                .call_entity(&EntityId::new("counter", "f")?, "fail", None)
            {
                Err(e) => match entity_call_failure(&e) {
                    Some(details) => Ok(json!(details.error_message)),
                    None => Err(e),
                },
                Ok(_) => bail!("expected entity failure"),
            }
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "id", "UseCounter", Value::Null);
    start(&mut h, "bad", "CallFails", Value::Null);
    h.drive(&r.executor(), 12)?;
    assert_eq!(output(&h, "id"), json!(15));
    assert_eq!(read_counter(&h, "orch"), Some(15));
    assert_eq!(output(&h, "bad"), json!("counter failed"));
    Ok(())
}

#[test]
fn entity_forwards_state_starts_workflow_and_reports_conflict() -> Result<()> {
    let mut r = counter_registry()?;
    r.add_orchestrator("Echo", "", &[], Some(Box::new(|_, v| Ok(v))))?;
    r.add_orchestrator(
        "Waiter",
        "",
        &[],
        Some(Box::new(|o, _| o.context.wait_event("Continue"))),
    )?;
    r.add_entity(
        "starter",
        Some(Box::new(|ctx| {
            ctx.start_orchestration(StartNewOrchestrationAction {
                instance_id: "busy".into(),
                name: "Waiter".into(),
                ..Default::default()
            })?;
            Ok(None)
        })),
    )?;
    let mut h = LocalHost::default();
    h.signal_entity(msg("source", "add", json!(7)))?;
    h.signal_entity(msg("source", "forward", json!("target")))?;
    h.drive(&r.executor(), 4)?;
    assert_eq!(read_counter(&h, "target"), Some(7));
    h.signal_entity(msg("source", "start", json!("started-by-entity")))?;
    h.drive(&r.executor(), 4)?;
    assert_eq!(output(&h, "started-by-entity"), json!(7));
    start(&mut h, "busy", "Waiter", Value::Null);
    h.drive(&r.executor(), 2)?;
    let old = h.instance("busy").unwrap().execution().to_owned();
    h.signal_entity(SignalEntityRequest {
        instance_id: "@starter@a".into(),
        name: "start".into(),
        ..Default::default()
    })?;
    h.drive(&r.executor(), 3)?;
    assert_eq!(h.instance("busy").unwrap().execution(), old);
    let warnings = h.take_warnings();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains(r#"skipped orchestration "Waiter" started by entity "@starter@a": instance "busy" is already"#));
    h.raise("busy", "Continue", Some(json!(23))).unwrap();
    h.drive(&r.executor(), 2)?;
    assert_eq!(output(&h, "busy"), json!(23));
    Ok(())
}

#[test]
fn entity_pages_preserve_keys_state_and_transient_cleanup() -> Result<()> {
    let r = counter_registry()?;
    let mut h = LocalHost::default();
    for key in ["q4", "q1", "q2", "q5", "q3", "empty"] {
        h.signal_entity(msg(key, "add", json!(1)))?;
    }
    h.drive(&r.executor(), 8)?;
    let mut q = EntityQuery {
        instance_id_starts_with: Some("counter@q".into()),
        page_size: Some(2),
        include_state: true,
        ..Default::default()
    };
    let mut ids = vec![];
    for expected in [2, 2, 1] {
        let page = h.query_entities(QueryEntitiesRequest {
            query: Some(q.clone()),
        })?;
        assert_eq!(page.entities.len(), expected);
        for row in page.entities {
            assert_eq!(row.serialized_state.as_deref(), Some("1"));
            ids.push(row.instance_id);
        }
        q.continuation_token = page.continuation_token;
    }
    assert!(q.continuation_token.is_none());
    assert_eq!(
        ids,
        [
            "@counter@q1",
            "@counter@q2",
            "@counter@q3",
            "@counter@q4",
            "@counter@q5"
        ]
    );
    q.last_modified_from = Some(Timestamp {
        seconds: 3600,
        nanos: 0,
    });
    assert!(
        h.query_entities(QueryEntitiesRequest { query: Some(q) })?
            .entities
            .is_empty()
    );
    h.signal_entity(msg("empty", "delete", Value::Null))?;
    h.drive(&r.executor(), 2)?;
    assert_eq!(read_counter(&h, "empty"), None);
    let transient = QueryEntitiesRequest {
        query: Some(EntityQuery {
            instance_id_starts_with: Some("@counter@empty".into()),
            include_transient: true,
            include_state: true,
            ..Default::default()
        }),
    };
    let rows = h.query_entities(transient.clone())?.entities;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].serialized_state.is_none());
    assert_eq!(cleanup(&mut h).empty_entities_removed, 1);
    assert!(h.query_entities(transient)?.entities.is_empty());
    Ok(())
}

#[test]
fn rewind_keeps_committed_entity_result_without_incrementing_again() -> Result<()> {
    let mut r = counter_registry()?;
    let repaired = Arc::new(AtomicBool::new(false));
    let enabled = repaired.clone();
    r.add_activity(
        "Flaky",
        "",
        Some(Box::new(move |_, _| {
            if !enabled.load(Ordering::SeqCst) {
                bail!("dependency unavailable");
            }
            Ok(Value::Null)
        })),
    )?;
    r.add_orchestrator(
        "CallThenFail",
        "",
        &["Flaky"],
        Some(Box::new(|o, _| {
            let v = o.context.call_entity(
                &EntityId::new("counter", "rewind")?,
                "add",
                Some(&json!(1)),
            )?;
            o.context
                .call_activity("Flaky", &ActivityCall::default(), None)?;
            Ok(v)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "root", "CallThenFail", Value::Null);
    h.drive(&r.executor(), 8)?;
    assert_eq!(h.instance("root").unwrap().status, S::Failed);
    assert_eq!(read_counter(&h, "rewind"), Some(1));
    repaired.store(true, Ordering::SeqCst);
    h.rewind("root", "repaired").unwrap();
    h.drive(&r.executor(), 8)?;
    assert_eq!(output(&h, "root"), json!(1));
    assert_eq!(read_counter(&h, "rewind"), Some(1));
    Ok(())
}

#[test]
fn entity_lease_recovery_and_bounded_fifo() -> Result<()> {
    let mut h = LocalHost::default();
    h.set_entity_work_item_limit(1024).unwrap();
    for name in ["first", "second"] {
        h.signal_entity(msg("a", name, Value::Null))?;
    }
    let old = h.lease_entity(7).unwrap();
    assert_eq!(batch(&old).operation_requests.len(), 2);
    h.signal_entity(msg("a", "third", Value::Null))?;
    assert!(h.lease_entity(7).is_none());
    h.close_stream(7);
    let fresh = h.lease_entity(8).unwrap();
    assert_ne!(old.completion_token, fresh.completion_token);
    assert_eq!(
        h.complete_entity(EntityBatchResult {
            completion_token: old.completion_token,
            ..Default::default()
        }),
        Err(Code::NotFound)
    );
    let ops: Vec<_> = batch(&fresh)
        .operation_requests
        .iter()
        .map(|e| entity_signal(e).operation.as_str())
        .collect();
    assert_eq!(ops, ["first", "second", "third"]);
    h.complete_entity(EntityBatchResult {
        completion_token: fresh.completion_token,
        ..Default::default()
    })
    .unwrap();
    for n in 0..20 {
        h.signal_entity(msg("a", &n.to_string(), json!("x".repeat(200))))?;
    }
    let mut names = vec![];
    for stream in 1..=20 {
        let Some(work) = h.lease_entity(stream) else {
            break;
        };
        assert!(work.encoded_len() <= 1024);
        let rows = &batch(&work).operation_requests;
        assert!((1..20).contains(&rows.len()));
        names.extend(rows.iter().map(|e| entity_signal(e).operation.clone()));
        h.complete_entity(EntityBatchResult {
            completion_token: work.completion_token,
            ..Default::default()
        })
        .unwrap();
    }
    assert_eq!(names, (0..20).map(|n| n.to_string()).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn failed_batches_report_each_dropped_signal_and_share_long_errors() -> Result<()> {
    for (count, reason) in [(1, "boom".into()), (5, "e".repeat(16 << 10))] {
        let mut h = LocalHost::default();
        let mut ids = vec![];
        for _ in 0..count {
            let req = msg("a", "add", json!(1));
            ids.push(req.request_id.clone());
            h.signal_entity(req)?;
        }
        let work = h.lease_entity(1).unwrap();
        assert_eq!(batch(&work).operation_requests.len(), count);
        h.complete_entity(EntityBatchResult {
            completion_token: work.completion_token,
            entity_state: Some("99".into()),
            failure_details: Some(TaskFailureDetails {
                error_message: reason.clone(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(read_counter(&h, "a"), None);
        let log = h.take_warnings();
        assert_eq!(log.len(), count);
        assert_eq!(log.join("\n").matches(reason.as_str()).count(), 1);
        for (i, warning) in log.iter().enumerate() {
            assert!(warning.contains(&format!("dropped entity signal {}", ids[i])));
            assert!(warning.contains(r#"operation "add" on entity "@counter@a""#));
            if i > 0 {
                assert!(warning.contains(&format!(
                    "same batch failure as dropped entity signal {}",
                    ids[0]
                )));
                assert!(warning.len() < 512);
            }
        }
    }
    Ok(())
}

fn send_entity(m: M) -> A {
    A::SendEntityMessage(SendEntityMessageAction {
        entity_message_type: Some(m),
    })
}
fn lock(section: &str, keys: &[&str]) -> A {
    send_entity(M::EntityLockRequested(EntityLockRequestedEvent {
        critical_section_id: section.into(),
        lock_set: keys.iter().map(|key| format!("@counter@{key}")).collect(),
        ..Default::default()
    }))
}
fn unlock(section: &str, key: &str) -> A {
    send_entity(M::EntityUnlockSent(EntityUnlockSentEvent {
        critical_section_id: section.into(),
        target_instance_id: Some(format!("@counter@{key}")),
        ..Default::default()
    }))
}
fn invoke(key: &str, op: &str, input: Option<String>) -> A {
    send_entity(M::EntityOperationCalled(EntityOperationCalledEvent {
        request_id: uuid::Uuid::new_v4().to_string(),
        target_instance_id: Some(format!("@counter@{key}")),
        operation: op.into(),
        input,
        ..Default::default()
    }))
}
fn lock_owner(h: &LocalHost, key: &str) -> Option<String> {
    let q = EntityQuery {
        include_transient: true,
        instance_id_starts_with: Some(format!("@counter@{key}")),
        ..Default::default()
    };
    h.query_entities(QueryEntitiesRequest { query: Some(q) })
        .unwrap()
        .entities
        .into_iter()
        .next()
        .and_then(|e| e.locked_by)
}

#[test]
fn owner_calls_bypass_blocked_signals_and_cleanup_respects_pending_work() -> Result<()> {
    let mut h = LocalHost::default();
    let r = counter_registry()?;
    start(&mut h, "owner", "Workflow", Value::Null);
    commit(&mut h, "owner", vec![lock("cs", &["a"])]);
    assert_eq!(lock_owner(&h, "a").as_deref(), Some("owner"));
    h.signal_entity(msg("a", "add", json!(100)))?;
    assert!(h.lease_entity(1).is_none());
    commit(&mut h, "owner", vec![invoke("a", "add", Some("1".into()))]);
    let item = h.lease_entity(1).unwrap();
    let [op] = batch(&item).operation_requests.as_slice() else {
        panic!()
    };
    assert!(matches!(&op.event_type,Some(E::EntityOperationCalled(c)) if c.operation=="add"));
    settle(&mut h, &item, &r)?;
    assert_eq!(read_counter(&h, "a"), Some(1));
    commit(
        &mut h,
        "owner",
        vec![unlock("cs", "a"), end(S::Completed, "null")],
    );
    h.drive(&r.executor(), 4)?;
    assert_eq!(read_counter(&h, "a"), Some(101));
    start(&mut h, "gone", "Flow", Value::Null);
    commit(&mut h, "gone", vec![lock("orphan", &["b"])]);
    h.signal_entity(msg("b", "add", json!(2)))?;
    commit(&mut h, "gone", vec![end(S::Terminated, "null")]);
    h.purge("gone").unwrap();
    let cleaned = cleanup(&mut h);
    assert_eq!(cleaned.orphaned_locks_released, 1);
    assert_eq!(cleaned.empty_entities_removed, 0);
    assert_eq!(lock_owner(&h, "b"), None);
    let work = h.lease_entity(2).unwrap();
    assert_eq!(cleanup(&mut h).empty_entities_removed, 0);
    settle(&mut h, &work, &r)?;
    assert_eq!(read_counter(&h, "b"), Some(2));
    Ok(())
}

#[test]
fn lock_ownership_does_not_transfer_to_restarted_instance() {
    let mut h = LocalHost::default();
    start(&mut h, "owner", "Flow", Value::Null);
    commit(&mut h, "owner", vec![lock("old", &["a"])]);
    commit(&mut h, "owner", vec![end(S::Terminated, "null")]);
    h.restart("owner").unwrap();
    commit(&mut h, "owner", vec![invoke("a", "get", None)]);
    assert!(h.lease_entity(1).is_none());
    assert_eq!(cleanup(&mut h).orphaned_locks_released, 1);
    assert_eq!(lock_owner(&h, "a"), None);
    assert!(h.lease_entity(2).is_some());
}

#[test]
fn canceled_waiter_does_not_continue_acquiring_locks() {
    let mut h = LocalHost::default();
    start(&mut h, "holder", "Flow", Value::Null);
    start(&mut h, "waiter", "Flow", Value::Null);
    commit(&mut h, "holder", vec![lock("first", &["b"])]);
    commit(&mut h, "waiter", vec![lock("second", &["a", "b", "c"])]);
    assert_eq!(lock_owner(&h, "a").as_deref(), Some("waiter"));
    assert_eq!(lock_owner(&h, "b").as_deref(), Some("holder"));
    h.terminate("waiter", None, false).unwrap();
    commit(
        &mut h,
        "waiter",
        vec![
            unlock("second", "a"),
            unlock("second", "b"),
            unlock("second", "c"),
            end(S::Terminated, "null"),
        ],
    );
    commit(
        &mut h,
        "holder",
        vec![unlock("first", "b"), end(S::Completed, "null")],
    );
    let rows = h
        .query_entities(QueryEntitiesRequest {
            query: Some(EntityQuery {
                include_transient: true,
                ..Default::default()
            }),
        })
        .unwrap()
        .entities;
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|m| m.locked_by.is_none() && m.backlog_queue_size == 0)
    );
    let cleaned = cleanup(&mut h);
    assert_eq!(cleaned.orphaned_locks_released, 0);
    assert_eq!(cleaned.empty_entities_removed, 3);
}

#[test]
fn outstanding_calls_rebind_without_mutating_issued_requests() -> Result<()> {
    let r = counter_registry()?;
    let mut h = LocalHost::default();
    start(&mut h, "caller", "Flow", Value::Null);
    commit(&mut h, "caller", vec![lock("cs", &["a", "b"])]);
    commit(&mut h, "caller", vec![invoke("a", "add", Some("1".into()))]);
    let issued = h.lease_entity(1).unwrap();
    let old = h.instance("caller").unwrap().execution().to_owned();
    h.raise("caller", "fail", None).unwrap();
    commit(
        &mut h,
        "caller",
        vec![invoke("a", "add", Some("2".into())), end(S::Failed, "null")],
    );
    h.rewind("caller", "retry").unwrap();
    let rewrite = lease(&mut h, "caller");
    let mut replacement = durabletask::history_events::try_rewind(turn(&rewrite))?.unwrap();
    replacement.completion_token = rewrite.completion_token;
    let mut malformed = replacement.clone();
    let Some(A::RewindOrchestration(action)) = &mut malformed.actions[0].orchestrator_action_type
    else {
        panic!()
    };
    action
        .new_history
        .retain(|e| !matches!(e.event_type, Some(E::EntityOperationCalled(_))));
    assert_eq!(h.complete(malformed), Err(Code::InvalidArgument));
    assert_eq!(h.instance("caller").unwrap().execution(), old);
    h.complete(replacement).unwrap();
    let new = h.instance("caller").unwrap().execution().to_owned();
    assert_ne!(new, old);
    assert_eq!(cleanup(&mut h).orphaned_locks_released, 0);
    for key in ["a", "b"] {
        assert_eq!(lock_owner(&h, key).as_deref(), Some("caller"));
    }
    let called = |w: &WorkItem| match &batch(w).operation_requests[0].event_type {
        Some(E::EntityOperationCalled(c)) => c.clone(),
        _ => panic!(),
    };
    let first = called(&issued);
    assert_eq!(first.parent_execution_id, Some(old));
    settle(&mut h, &issued, &r)?;
    let queued = h.lease_entity(2).unwrap();
    let second = called(&queued);
    assert_eq!(second.parent_execution_id, Some(new));
    settle(&mut h, &queued, &r)?;
    let results: Vec<_> = h
        .instance("caller")
        .unwrap()
        .pending()
        .filter_map(|e| match &e.event_type {
            Some(E::EntityOperationCompleted(c)) => Some(c.request_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(results, [first.request_id, second.request_id]);
    assert_eq!(read_counter(&h, "a"), Some(3));
    Ok(())
}

#[test]
fn send_event_between_registered_orchestrations() -> Result<()> {
    let mut r = TaskRegistry::default();
    r.add_orchestrator(
        "Receiver",
        "",
        &[],
        Some(Box::new(|o, _| {
            Ok(o.context
                .wait_any_event(&["Message"], Duration::from_secs(5))?
                .unwrap()
                .1)
        })),
    )?;
    r.add_orchestrator(
        "Sender",
        "",
        &[],
        Some(Box::new(|o, id| {
            o.context
                .go_send_event(id.as_str().unwrap(), "Message", &"ping")?;
            Ok(Value::Null)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "receiver", "Receiver", Value::Null);
    h.drive(&r.executor(), 1)?;
    start(&mut h, "sender", "Sender", json!("receiver"));
    h.drive(&r.executor(), 4)?;
    assert_eq!(output(&h, "receiver"), json!("ping"));
    assert_eq!(h.instance("sender").unwrap().status, S::Completed);
    Ok(())
}

#[test]
fn blob_signal_admission_checks_current_state_and_recovers() -> Result<()> {
    let mut r = TaskRegistry::default();
    r.add_entity(
        "blob",
        Some(Box::new(|ctx| {
            if ctx.operation() == "send" {
                ctx.signal(
                    &EntityId::new("blob", "a")?,
                    "set",
                    Some(json!("x".repeat(2 << 20))),
                    None,
                )?;
            } else {
                let value = ctx.input::<String>()?;
                ctx.set_state(&value)?;
            }
            Ok(None)
        })),
    )?;
    let mut h = LocalHost::default();
    let (tx, rx) = std::sync::mpsc::channel();
    h.set_warning_logger(move |line| tx.send(line.to_owned()).unwrap());
    let id = EntityId::new("blob", "a")?;
    let set = |s: String| {
        SignalEntityOptions::default()
            .with_input(Some(s))
            .unwrap()
            .into_request(&id, "set")
            .unwrap()
    };
    let state = "s".repeat(3 << 20);
    h.signal_entity(set(state.clone()))?;
    h.drive(&r.executor(), 2)?;
    assert_eq!(
        h.get_entity(&id, true).unwrap().serialized_state,
        Some(json!(state).to_string())
    );
    let err = h.signal_entity(set("x".repeat(2 << 20))).unwrap_err();
    assert_eq!(
        err.downcast_ref::<durabletask::ClientError>(),
        Some(&durabletask::ClientError::InvalidArgument)
    );
    assert!(
        err.to_string()
            .contains("exceeds the 4194304-byte entity work item limit")
    );
    h.signal_entity(SignalEntityRequest {
        instance_id: "@blob@sender".into(),
        name: "send".into(),
        ..Default::default()
    })?;
    h.drive(&r.executor(), 4)?;
    let warnings = h.take_warnings();
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0].contains(r#"operation "set" on entity "@blob@a" has a 2097154-byte input"#)
    );
    let line = rx.try_recv()?;
    assert!(line.contains("level=WARN"));
    assert!(line.contains(r#"operation \"set\" on entity \"@blob@a\" has a 2097154-byte input"#));
    h.signal_entity(set("small".into()))?;
    h.drive(&r.executor(), 2)?;
    assert_eq!(
        h.get_entity(&id, true).unwrap().serialized_state.as_deref(),
        Some(r#""small""#)
    );
    Ok(())
}

#[test]
fn oversized_signal_and_call_do_not_starve_next_operation() -> Result<()> {
    let mut h = LocalHost::default();
    h.set_entity_work_item_limit(1024).unwrap();
    h.signal_entity(msg("a", "set", Value::Null))?;
    let lease = h.lease_entity(1).unwrap();
    h.complete_entity(EntityBatchResult {
        completion_token: lease.completion_token,
        entity_state: Some("s".repeat(600)),
        ..Default::default()
    })
    .unwrap();
    start(&mut h, "caller", "Flow", Value::Null);
    let id = uuid::Uuid::new_v4().to_string();
    commit(
        &mut h,
        "caller",
        vec![
            send_entity(M::EntityOperationSignaled(EntityOperationSignaledEvent {
                request_id: id.clone(),
                operation: "oversized".into(),
                input: Some("x".repeat(600)),
                target_instance_id: Some("@counter@a".into()),
                ..Default::default()
            })),
            invoke("a", "oversizedCall", Some("x".repeat(1024))),
        ],
    );
    h.signal_entity(msg("a", "next", Value::Null))?;
    let item = h.lease_entity(2).unwrap();
    assert!(item.encoded_len() <= 1024);
    let [only] = batch(&item).operation_requests.as_slice() else {
        panic!()
    };
    assert_eq!(entity_signal(only).operation, "next");
    {
        let caller = h.instance("caller").unwrap();
        let mut pending = caller.pending();
        let Some(E::EntityOperationFailed(f)) = &pending.next().unwrap().event_type else {
            panic!()
        };
        assert_eq!(
            f.failure_details.as_ref().unwrap().error_type,
            "EntityOperationTooLarge"
        );
        assert!(caller.history.iter().any(|e| {
            matches!(&e.event_type, Some(E::EntityOperationCalled(c)) if c.request_id == f.request_id)
        }));
        assert!(pending.next().is_none());
    }
    let log = h.take_warnings();
    assert_eq!(log.len(), 1);
    assert!(log[0].contains(&format!("dropped entity signal {id}")));
    assert!(log[0].contains(r#"operation "oversized" on entity "@counter@a" has a 600-byte input and the entity has 600 bytes of state"#));
    assert!(log[0].contains("exceeds the 1024-byte entity work item limit"));
    assert!(!log[0].contains("oversizedCall"));
    Ok(())
}

// Additional durabletasktest/host_test.go and activity_queue_test.go workflows.
use durabletask::{
    failure_properties::DurableError, streamed_history::WorkerLimits, task_cancel::Scopes,
};
use std::sync::{Mutex, mpsc};

#[test]
fn rejected_replacement_preserves_retryable_leaf_history() -> Result<()> {
    for child in [false, true] {
        let repaired = Arc::new(AtomicBool::new(false));
        let fixed = repaired.clone();
        let good = Arc::new(AtomicUsize::new(0));
        let calls = good.clone();
        let mut r = TaskRegistry::default();
        r.add_activity(
            "Good",
            "",
            Some(Box::new(move |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!("x".repeat(40_000)))
            })),
        )?;
        r.add_activity(
            "Flaky",
            "",
            Some(Box::new(move |_, _| {
                if !fixed.load(Ordering::SeqCst) {
                    bail!("dependency unavailable");
                }
                Ok(json!("recovered"))
            })),
        )?;
        r.add_orchestrator(
            "Leaf",
            "",
            &["Good", "Flaky"],
            Some(Box::new(|o, _| {
                o.context
                    .call_activity("Good", &ActivityCall::default(), None)?;
                o.context
                    .call_activity("Flaky", &ActivityCall::default(), None)
            })),
        )?;
        r.add_orchestrator(
            "Parent",
            "",
            &[],
            Some(Box::new(|o, _| {
                o.call_child(
                    "Leaf",
                    &ChildOptions {
                        instance_id: Some("leaf-child".into()),
                        ..Default::default()
                    },
                    None,
                )
            })),
        )?;
        let mut h = LocalHost::default();
        h.set_worker_limits(WorkerLimits::default().with_completion_bytes(64 * 1024)?);
        let leaf = if child { "leaf-child" } else { "root" };
        start(
            &mut h,
            "root",
            if child { "Parent" } else { "Leaf" },
            Value::Null,
        );
        h.drive(&r.executor(), 12)?;
        assert_eq!(h.instance("root").unwrap().status, S::Failed);
        let before = h.instance("root").unwrap().execution().to_owned();
        let original = h.instance(leaf).unwrap().execution().to_owned();
        repaired.store(true, Ordering::SeqCst);
        h.rewind("root", &"r".repeat(30_000)).unwrap();
        h.drive(&r.executor(), 12)?;
        let root = h.instance("root").unwrap();
        assert_eq!(root.status, S::Failed);
        assert_eq!(root.execution() != before, child);
        let rejected = h.instance(leaf).unwrap();
        assert_eq!(rejected.status, S::Failed);
        assert_eq!(rejected.execution(), original);
        assert_eq!(
            rejected
                .completion
                .as_ref()
                .unwrap()
                .failure_details
                .as_ref()
                .unwrap()
                .error_type,
            "OrchestratorResponseTooLarge"
        );
        assert!(
            !h.history(leaf, &query(""))?
                .events
                .iter()
                .any(|e| matches!(e.event_type, Some(E::ExecutionRewound(_))))
        );
        h.rewind("root", "short").unwrap();
        h.drive(&r.executor(), 16)?;
        assert_eq!(output(&h, "root"), json!("recovered"));
        assert_eq!(good.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[test]
fn registered_critical_section_defers_outside_signal_until_unlock() -> Result<()> {
    let mut r = counter_registry()?;
    r.add_orchestrator(
        "Transfer",
        "",
        &[],
        Some(Box::new(|o, _| {
            let a = EntityId::new("counter", "a")?;
            let b = EntityId::new("counter", "b")?;
            let section = {
                let mut scopes = Scopes::new(o.context)?;
                scopes.lock_entities(&scopes.root(), &[b.clone(), a.clone()], None)?
            };
            o.context.call_entity(&a, "add", Some(&json!(1)))?;
            o.context.call_entity(&b, "add", Some(&json!(1)))?;
            anyhow::ensure!(
                o.context
                    .wait_any_event(&["Continue"], Duration::from_secs(60))?
                    .is_some(),
                "transfer timed out"
            );
            let result = o.context.call_entity(&a, "add", Some(&json!(10)))?;
            anyhow::ensure!(o.context.unlock_entities(section)?, "lost lock");
            Ok(result)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "owner", "Transfer", Value::Null);
    h.drive(&r.executor(), 12)?;
    assert_eq!(read_counter(&h, "b"), Some(1));
    h.signal_entity(msg("a", "add", json!(100)))?;
    assert_eq!(h.drive(&r.executor(), 2)?, 0);
    let a = EntityId::new("counter", "a")?;
    let metadata = h.get_entity(&a, true).unwrap();
    assert_eq!(metadata.locked_by.as_deref(), Some("owner"));
    assert_eq!(metadata.backlog_queue_size, 1);
    assert_eq!(read_counter(&h, "a"), Some(1));
    h.raise("owner", "Continue", None).unwrap();
    h.drive(&r.executor(), 10)?;
    assert_eq!(output(&h, "owner"), json!(11));
    assert_eq!(read_counter(&h, "a"), Some(111));
    assert!(h.get_entity(&a, true).unwrap().locked_by.is_none());
    assert_eq!(read_counter(&h, "b"), Some(1));
    Ok(())
}

#[test]
fn terminated_registered_lock_waiter_leaves_only_empty_mailboxes() -> Result<()> {
    let mut r = counter_registry()?;
    r.add_orchestrator(
        "HoldLock",
        "",
        &[],
        Some(Box::new(|o, _| {
            {
                let mut scopes = Scopes::new(o.context)?;
                scopes.lock_entities(
                    &scopes.root(),
                    &[EntityId::new("counter", "locked")?],
                    None,
                )?;
            }
            Ok(json!(
                o.context
                    .wait_any_event(&["Release"], Duration::from_secs(60))?
                    .is_some()
            ))
        })),
    )?;
    let mut h = LocalHost::default();
    h.signal_entity(msg("empty", "add", json!(1)))?;
    h.drive(&r.executor(), 2)?;
    assert_eq!(read_counter(&h, "empty"), Some(1));
    h.signal_entity(msg("empty", "delete", Value::Null))?;
    h.drive(&r.executor(), 2)?;
    assert!(
        h.get_entity(&EntityId::new("counter", "empty")?, true)
            .is_none()
    );
    let list = |prefix: &str| QueryEntitiesRequest {
        query: Some(EntityQuery {
            instance_id_starts_with: Some(prefix.into()),
            include_transient: true,
            include_state: true,
            ..Default::default()
        }),
    };
    let empty = h.query_entities(list("counter@empty"))?.entities;
    assert_eq!(empty.len(), 1);
    assert!(empty[0].serialized_state.is_none());
    start(&mut h, "holder", "HoldLock", Value::Null);
    h.drive(&r.executor(), 4)?;
    assert_eq!(lock_owner(&h, "locked").as_deref(), Some("holder"));
    start(&mut h, "waiter", "HoldLock", Value::Null);
    h.drive(&r.executor(), 3)?;
    assert_eq!(h.instance("waiter").unwrap().status, S::Running);
    h.terminate("waiter", None, false).unwrap();
    h.drive(&r.executor(), 3)?;
    assert_eq!(h.instance("waiter").unwrap().status, S::Terminated);
    h.raise("holder", "Release", None).unwrap();
    h.drive(&r.executor(), 5)?;
    assert_eq!(output(&h, "holder"), json!(true));
    let rows = h.query_entities(list("counter@locked"))?.entities;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].locked_by.is_none());
    let result = cleanup(&mut h);
    assert_eq!(result.orphaned_locks_released, 0);
    assert_eq!(result.empty_entities_removed, 2);
    assert!(h.query_entities(list("counter"))?.entities.is_empty());
    Ok(())
}

#[test]
fn registered_fan_out_and_bounded_failure_preserve_task_results() -> Result<()> {
    let mut r = TaskRegistry::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    r.add_activity(
        "Square",
        "",
        Some(Box::new(|_, input| {
            let i = input.as_i64().unwrap();
            Ok(json!(i * i))
        })),
    )?;
    r.add_activity(
        "Big",
        "",
        Some(Box::new(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(json!("x".repeat(5 << 20)))
        })),
    )?;
    r.add_orchestrator(
        "FanOut",
        "",
        &["Square"],
        Some(Box::new(|o, _| {
            let mut s = Scopes::new(o.context)?;
            let root = s.root();
            let tasks = (0..10)
                .map(|i| s.start_typed_activity(&root, "Square", &i))
                .collect::<Result<Vec<_>>>()?;
            let mut total = 0;
            for task in tasks {
                total += s.wait(&task)?.as_i64().unwrap();
            }
            Ok(json!(total))
        })),
    )?;
    r.add_orchestrator(
        "CallsBig",
        "",
        &["Big"],
        Some(Box::new(|o, _| {
            let mut s = Scopes::new(o.context)?;
            let t = s.start_activity(&s.root(), "Big", &ActivityCall::default())?;
            match s.wait(&t) {
                Err(e) => match e.downcast_ref::<DurableError>() {
                    Some(DurableError::TaskFailed { details, .. }) => Ok(json!([
                        details.error_type,
                        details.error_message,
                        details.is_non_retriable
                    ])),
                    _ => Err(e),
                },
                Ok(_) => bail!("oversized activity unexpectedly succeeded"),
            }
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "fan", "FanOut", Value::Null);
    h.drive(&r.executor(), 1)?;
    assert_eq!(h.queued_activities().len(), 10);
    let leases = (0..10)
        .map(|_| h.lease_activity(1).unwrap())
        .collect::<Vec<_>>();
    for item in leases.into_iter().rev() {
        h.complete_activity(LocalHost::execute_activity(&r.executor(), item)?)
            .unwrap();
    }
    start(&mut h, "big", "CallsBig", Value::Null);
    h.drive(&r.executor(), 8)?;
    assert_eq!(output(&h, "fan"), json!(285));
    let failure = output(&h, "big");
    assert_eq!(failure[0], "ActivityResponseTooLarge");
    assert!(
        failure[1]
            .as_str()
            .unwrap()
            .contains("worker completion bound")
    );
    assert_eq!(failure[2], true);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn virtual_dispatch_advances_timers_and_honors_start_deadlines() -> Result<()> {
    let mut r = TaskRegistry::default();
    r.add_orchestrator(
        "LongTimer",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.context.timer(Duration::from_secs(86_400))?;
            Ok(json!("done"))
        })),
    )?;
    let mut h = LocalHost::default();
    let at = |seconds, nanos| Timestamp { seconds, nanos };
    let mut req = start_request("id", "LongTimer", None, None)?;
    req.scheduled_start_timestamp = Some(at(3600, 0));
    h.start(req).unwrap();
    h.suspend("id").unwrap();
    assert!(matches!(
        h.wait_for_start(&r.executor(), "id", at(0, 20_000_000), 4),
        Err(Code::DeadlineExceeded)
    ));
    h.resume("id").unwrap();
    assert_eq!(h.instance("id").unwrap().status, S::Pending);
    assert!(matches!(
        h.wait_for_start(&r.executor(), "id", at(0, 40_000_000), 4),
        Err(Code::DeadlineExceeded)
    ));
    h.suspend("id").unwrap();
    h.terminate("id", None, false).unwrap();
    assert_eq!(
        h.wait_for_start(&r.executor(), "id", at(0, 60_000_000), 4)
            .unwrap()
            .orchestration_status(),
        S::Terminated
    );
    start(&mut h, "day", "LongTimer", Value::Null);
    h.drive_virtual(&r.executor(), 4)?;
    assert_eq!(output(&h, "day"), json!("done"));
    assert_eq!(
        h.instance("day").unwrap().completed_at,
        Some(at(86_400, 40_000_000))
    );
    Ok(())
}

#[test]
fn failed_signal_completion_notifies_waiting_stream() -> Result<()> {
    let mut h = LocalHost::default();
    h.signal_entity(msg("a", "add", json!(1)))?;
    let item = h.lease_entity(7).unwrap();
    let mut changes = h.subscribe_work();
    assert!(!changes.has_changed()?);
    h.complete_entity(EntityBatchResult {
        completion_token: item.completion_token,
        failure_details: Some(TaskFailureDetails {
            error_message: "boom".into(),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    assert!(changes.has_changed()?);
    drop(changes.borrow_and_update());
    assert!(!changes.has_changed()?);
    Ok(())
}

// The caller controls when the first handler can return. Dropping release on
// an early error also unblocks the worker before the thread scope exits.
struct Gate {
    started: mpsc::Receiver<bool>,
    worker_finished: mpsc::Sender<bool>,
    release: mpsc::Sender<()>,
    calls: Arc<AtomicUsize>,
    returned: Arc<AtomicUsize>,
}
fn register_gate(r: &mut TaskRegistry, name: &'static str, result: &'static str) -> Result<Gate> {
    let (entered, started) = mpsc::channel();
    let worker_finished = entered.clone();
    let (release, rx) = mpsc::channel();
    let wait = Mutex::new(rx);
    let calls = Arc::new(AtomicUsize::new(0));
    let returned = Arc::new(AtomicUsize::new(0));
    let invoked = calls.clone();
    let finished = returned.clone();
    r.add_activity(
        name,
        "",
        Some(Box::new(move |_, _| {
            if invoked.fetch_add(1, Ordering::SeqCst) == 0 {
                entered.send(true)?;
                wait.lock().unwrap().recv()?;
            }
            finished.fetch_add(1, Ordering::SeqCst);
            Ok(json!(result))
        })),
    )?;
    Ok(Gate {
        started,
        worker_finished,
        release,
        calls,
        returned,
    })
}

fn run_while_blocked(
    h: &mut LocalHost,
    r: &TaskRegistry,
    gate: Gate,
    name: &str,
    run: impl FnOnce(&mut LocalHost) -> Result<()>,
) -> Result<()> {
    let item = h.lease_activity(9).unwrap();
    assert_eq!(activity(&item).name, name);
    std::thread::scope(|scope| -> Result<()> {
        let release = gate.release;
        let finished = gate.worker_finished;
        let work = scope.spawn(move || {
            let response = LocalHost::execute_activity(&r.executor(), item);
            let _ = finished.send(false);
            response
        });
        anyhow::ensure!(
            gate.started.recv()?,
            "activity returned before entering its handler"
        );
        run(h)?;
        assert_eq!(gate.returned.load(Ordering::SeqCst), 0);
        release.send(())?;
        let response = work.join().unwrap()?;
        h.complete_activity(response).unwrap();
        Ok(())
    })?;
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    assert_eq!(gate.returned.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn rewind_keeps_running_sibling_timer_and_message() -> Result<()> {
    let mut r = TaskRegistry::default();
    let gate = register_gate(&mut r, "Sibling", "sibling")?;
    let calls = gate.calls.clone();
    let repaired = Arc::new(AtomicBool::new(false));
    let fixed = repaired.clone();
    r.add_activity(
        "Flaky",
        "",
        Some(Box::new(move |_, _| {
            if !fixed.load(Ordering::SeqCst) {
                bail!("dependency unavailable");
            }
            Ok(json!("repaired"))
        })),
    )?;
    r.add_orchestrator(
        "Concurrent",
        "",
        &["Sibling", "Flaky"],
        Some(Box::new(|o, _| {
            let mut s = Scopes::new(o.context)?;
            let root = s.root();
            let sibling = s.start_activity(&root, "Sibling", &ActivityCall::default())?;
            let timer = s.timer(&root, Duration::from_secs(2))?;
            let flaky = s.start_activity(&root, "Flaky", &ActivityCall::default())?;
            let fixed = s.wait(&flaky)?;
            let message = s.listen(&root, "message")?;
            let message = s.wait(&message)?;
            let result = s.wait(&sibling)?;
            s.wait(&timer)?;
            Ok(json!(format!(
                "{}:{}:{}",
                fixed.as_str().unwrap(),
                result.as_str().unwrap(),
                message.as_str().unwrap()
            )))
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "id", "Concurrent", Value::Null);
    h.drive(&r.executor(), 1)?;
    run_while_blocked(&mut h, &r, gate, "Sibling", |h| {
        h.drive(&r.executor(), 4)?;
        let i = h.instance("id").unwrap();
        assert_eq!(i.status, S::Failed);
        assert!(
            i.history
                .iter()
                .any(|e| matches!(e.event_type, Some(E::TimerCreated(_))))
        );
        assert!(
            !i.history
                .iter()
                .any(|e| matches!(e.event_type, Some(E::TimerFired(_))))
        );
        let old = i.execution().to_owned();
        repaired.store(true, Ordering::SeqCst);
        h.rewind("id", "retry").unwrap();
        h.raise("id", "message", Some(json!("kept"))).unwrap();
        h.drive(&r.executor(), 6)?;
        assert_ne!(h.instance("id").unwrap().execution(), old);
        assert_eq!(h.instance("id").unwrap().status, S::Running);
        Ok(())
    })?;
    h.drive_virtual(&r.executor(), 6)?;
    assert_eq!(output(&h, "id"), json!("repaired:sibling:kept"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn terminal_transitions_isolate_queued_work_and_rewind_only_missing_results() -> Result<()> {
    for transition in ["failed", "terminated", "rewind", "restart"] {
        let mut r = TaskRegistry::default();
        let gate = register_gate(&mut r, "Blocker", "Blocker")?;
        let calls = gate.calls.clone();
        let completed = gate.returned.clone();
        let inputs = Arc::new(Mutex::new(Vec::new()));
        let seen = inputs.clone();
        r.add_activity(
            "Target",
            "",
            Some(Box::new(move |_, input| {
                seen.lock().unwrap().push(input);
                Ok(json!("Target"))
            })),
        )?;
        let other = Arc::new(AtomicUsize::new(0));
        for name in ["Other", "Control"] {
            let count = other.clone();
            r.add_activity(
                name,
                "",
                Some(Box::new(move |_, _| {
                    if name == "Other" {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(Value::Null)
                })),
            )?;
            r.add_orchestrator(
                name,
                "",
                &["Other", "Control"],
                Some(Box::new(move |o, _| {
                    o.context
                        .call_activity(name, &ActivityCall::default(), None)
                })),
            )?;
        }
        let repaired = Arc::new(AtomicBool::new(false));
        let fixed = repaired.clone();
        r.add_orchestrator(
            "Queue",
            "",
            &["Blocker", "Target"],
            Some(Box::new(move |o, _| {
                let mut s = Scopes::new(o.context)?;
                let root = s.root();
                let blocker = s.start_activity(&root, "Blocker", &ActivityCall::default())?;
                let input = if transition == "restart" {
                    let marker = s.listen(&root, "marker")?;
                    s.wait(&marker)?
                } else {
                    Value::Null
                };
                let target = s.start_typed_activity(&root, "Target", &input)?;
                let end = s.listen(&root, "end")?;
                s.wait(&end)?;
                if transition == "restart" {
                    return Ok(Value::Null);
                }
                if !fixed.load(Ordering::SeqCst) {
                    bail!("failed by test");
                }
                let first = s.wait(&blocker)?;
                let second = s.wait(&target)?;
                Ok(json!(format!(
                    "{}:{}",
                    first.as_str().unwrap(),
                    second.as_str().unwrap()
                )))
            })),
        )?;
        let mut h = LocalHost::default();
        h.set_activity_limit(1).unwrap();
        start(&mut h, "id", "Queue", Value::Null);
        h.drive(&r.executor(), 1)?;
        let before = h.instance("id").unwrap().execution().to_owned();
        run_while_blocked(&mut h, &r, gate, "Blocker", |h| {
            if transition == "restart" {
                h.raise("id", "marker", Some(json!("run1"))).unwrap();
                h.drive(&r.executor(), 4)?;
            } else {
                start(h, "other", "Other", Value::Null);
                h.drive(&r.executor(), 4)?;
                assert!(h.queued_activities().iter().any(|a| a.name == "Other"));
            }
            assert!(h.queued_activities().iter().any(|a| a.name == "Target"));
            if transition == "terminated" {
                h.terminate("id", None, false).unwrap();
            } else {
                h.raise("id", "end", None).unwrap();
            }
            h.drive(&r.executor(), 4)?;
            let i = h.instance("id").unwrap();
            assert_eq!(
                i.status,
                match transition {
                    "terminated" => S::Terminated,
                    "restart" => S::Completed,
                    _ => S::Failed,
                }
            );
            assert!(
                i.history
                    .iter()
                    .any(|e| matches!(&e.event_type,Some(E::TaskScheduled(t)) if t.name=="Target"))
            );
            if transition == "restart" {
                h.restart("id").unwrap();
                h.drive(&r.executor(), 2)?;
                assert_ne!(h.instance("id").unwrap().execution(), before);
                assert!(h.queued_activities().iter().any(|a| a.name == "Blocker"));
                h.raise("id", "marker", Some(json!("run2"))).unwrap();
                h.drive(&r.executor(), 2)?;
                assert!(h.queued_activities().iter().any(|a| a.name == "Target"));
            }
            start(h, "control", "Control", Value::Null);
            Ok(())
        })?;
        h.drive(&r.executor(), 16)?;
        assert_eq!(h.instance("control").unwrap().status, S::Completed);
        if transition == "restart" {
            assert_eq!(*inputs.lock().unwrap(), [json!("run2")]);
            continue;
        }
        assert_eq!(other.load(Ordering::SeqCst), 1);
        assert_eq!(h.instance("other").unwrap().status, S::Completed);
        assert!(inputs.lock().unwrap().is_empty());
        if transition == "rewind" {
            repaired.store(true, Ordering::SeqCst);
            h.rewind("id", "repair").unwrap();
            h.drive(&r.executor(), 10)?;
            assert_ne!(h.instance("id").unwrap().execution(), before);
            assert_eq!(output(&h, "id"), json!("Blocker:Target"));
            assert_eq!(inputs.lock().unwrap().len(), 1);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[test]
fn occupied_activity_slot_still_allows_nested_orchestration_dispatch() -> Result<()> {
    let host = Arc::new(Mutex::new(LocalHost::default()));
    let caller = host.clone();
    let mut r = TaskRegistry::default();
    let registry = Arc::new(std::sync::OnceLock::<std::sync::Weak<TaskRegistry>>::new());
    let nested = registry.clone();
    r.add_activity(
        "WaitForOrchestration",
        "",
        Some(Box::new(move |_, _| {
            let r = nested.get().unwrap().upgrade().unwrap();
            let mut h = caller.lock().unwrap();
            h.start(start_request("notify", "Notify", None, None)?)
                .unwrap();
            h.drive(&r.executor(), 4)?;
            anyhow::ensure!(
                h.instance("notify").unwrap().status == S::Completed,
                "nested work was blocked"
            );
            anyhow::ensure!(
                h.queued_activities().len() == 1,
                "second activity ran above the limit"
            );
            Ok(output(&h, "notify"))
        })),
    )?;
    r.add_activity("Other", "", Some(Box::new(|_, _| Ok(Value::Null))))?;
    r.add_orchestrator(
        "Notify",
        "",
        &[],
        Some(Box::new(|_, _| Ok(json!("notified")))),
    )?;
    r.add_orchestrator(
        "FanOut",
        "",
        &["WaitForOrchestration", "Other"],
        Some(Box::new(|o, _| {
            let mut s = Scopes::new(o.context)?;
            let root = s.root();
            let first =
                s.start_activity(&root, "WaitForOrchestration", &ActivityCall::default())?;
            let other = s.start_activity(&root, "Other", &ActivityCall::default())?;
            let output = s.wait(&first)?;
            s.wait(&other)?;
            Ok(output)
        })),
    )?;
    let r = Arc::new(r);
    registry.set(Arc::downgrade(&r)).unwrap();
    let item = {
        let mut h = host.lock().unwrap();
        h.set_activity_limit(1).unwrap();
        start(&mut h, "root", "FanOut", Value::Null);
        h.drive(&r.executor(), 1)?;
        h.lease_activity(7).unwrap()
    };
    let response = LocalHost::execute_activity(&r.executor(), item)?;
    let mut h = host.lock().unwrap();
    h.complete_activity(response).unwrap();
    h.drive(&r.executor(), 6)?;
    assert_eq!(output(&h, "root"), json!("notified"));
    Ok(())
}

// durabletasktest/host_test.go and entity_test.go. The failure happens while
// another registered handler still holds the original execution's work.
fn repairable_activity(r: &mut TaskRegistry) -> Result<Arc<AtomicBool>> {
    let repaired = Arc::new(AtomicBool::new(false));
    let available = repaired.clone();
    r.add_activity(
        "Flaky",
        "",
        Some(Box::new(move |_, _| {
            anyhow::ensure!(available.load(Ordering::SeqCst), "dependency unavailable");
            Ok(Value::Null)
        })),
    )?;
    Ok(repaired)
}

#[test]
fn rewind_consumes_child_completed_after_parent_failure() -> Result<()> {
    let mut r = TaskRegistry::default();
    let repaired = repairable_activity(&mut r)?;
    let gate = register_gate(&mut r, "ChildWork", "child result")?;
    let calls = gate.calls.clone();
    r.add_orchestrator(
        "Child",
        "",
        &["ChildWork"],
        Some(Box::new(|o, _| {
            o.context
                .call_activity("ChildWork", &ActivityCall::default(), None)
        })),
    )?;
    r.add_orchestrator(
        "Parent",
        "",
        &["Flaky"],
        Some(Box::new(|o, _| {
            let mut tasks = o.concurrent_tasks()?;
            let child = tasks.child(
                "Child",
                &ChildOptions {
                    instance_id: Some("late-child".into()),
                    ..Default::default()
                },
            )?;
            let flaky = tasks.activity("Flaky", &ActivityCall::default())?;
            tasks.wait(flaky)?;
            tasks.wait(child)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "parent", "Parent", Value::Null);
    h.drive(&r.executor(), 2)?;
    let flaky = h.lease_activity(3).unwrap();
    assert_eq!(activity(&flaky).name, "Flaky");
    run_while_blocked(&mut h, &r, gate, "ChildWork", |h| {
        h.complete_activity(LocalHost::execute_activity(&r.executor(), flaky)?)
            .unwrap();
        h.drive(&r.executor(), 3)?;
        assert_eq!(h.instance("parent").unwrap().status, S::Failed);
        assert_eq!(h.instance("late-child").unwrap().status, S::Running);
        Ok(())
    })?;
    h.drive(&r.executor(), 3)?;
    assert_eq!(output(&h, "late-child"), json!("child result"));
    let child = h.instance("late-child").unwrap().execution().to_owned();
    let parent = h.instance("parent").unwrap().execution().to_owned();
    repaired.store(true, Ordering::SeqCst);
    h.rewind("parent", "dependency recovered").unwrap();
    h.drive(&r.executor(), 8)?;
    assert_eq!(output(&h, "parent"), json!("child result"));
    assert_ne!(h.instance("parent").unwrap().execution(), parent);
    assert_eq!(h.instance("late-child").unwrap().execution(), child);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn rewind_consumes_late_entity_reply_once() -> Result<()> {
    let mut r = TaskRegistry::default();
    let repaired = repairable_activity(&mut r)?;
    let (entered, started) = mpsc::channel();
    let finished = entered.clone();
    let (release, blocked) = mpsc::channel();
    let blocked = Mutex::new(blocked);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    r.add_entity(
        "blocked",
        Some(Box::new(move |ctx| {
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                entered.send(true)?;
                blocked.lock().unwrap().recv()?;
            }
            ctx.set_state(&42)?;
            Ok(Some(json!(42)))
        })),
    )?;
    r.add_orchestrator(
        "Caller",
        "",
        &["Flaky"],
        Some(Box::new(|o, _| {
            let mut tasks = o.concurrent_tasks()?;
            let operation = tasks.entity(&EntityId::new("blocked", "a")?, "get", None)?;
            let flaky = tasks.activity("Flaky", &ActivityCall::default())?;
            tasks.wait(flaky)?;
            tasks.wait(operation)
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "caller", "Caller", Value::Null);
    h.drive(&r.executor(), 1)?;
    let lease = h.lease_entity(8).unwrap();
    std::thread::scope(|scope| -> Result<()> {
        let unblock = release;
        let entities = &r.entities;
        let worker = scope.spawn(move || {
            let response = entities.execute_v2(batch(&lease).clone(), lease.completion_token);
            let _ = finished.send(false);
            response
        });
        anyhow::ensure!(
            started.recv()?,
            "entity worker returned before handler entry"
        );
        h.drive(&r.executor(), 4)?;
        assert_eq!(h.instance("caller").unwrap().status, S::Failed);
        unblock.send(())?;
        h.complete_entity(worker.join().unwrap()?).unwrap();
        Ok(())
    })?;
    let id = EntityId::new("blocked", "a")?;
    assert_eq!(
        h.get_entity(&id, true).unwrap().serialized_state.as_deref(),
        Some("42")
    );
    repaired.store(true, Ordering::SeqCst);
    h.rewind("caller", "dependency recovered").unwrap();
    h.drive(&r.executor(), 8)?;
    assert_eq!(output(&h, "caller"), json!(42));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn oversized_registered_batch_fails_all_callers_and_discards_state() -> Result<()> {
    let mut r = TaskRegistry::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    r.add_entity(
        "large",
        Some(Box::new(move |ctx| {
            ctx.set_state(&(count.fetch_add(1, Ordering::SeqCst) + 1))?;
            Ok(Some(json!("x".repeat(1 << 20))))
        })),
    )?;
    r.add_orchestrator(
        "CallsLarge",
        "",
        &[],
        Some(Box::new(|o, _| {
            let id = EntityId::new("large", "a")?;
            o.signal_entity(&id, "get", None)?;
            let mut tasks = o.concurrent_tasks()?;
            let calls = (0..5)
                .map(|_| tasks.entity(&id, "get", None))
                .collect::<Result<Vec<_>>>()?;
            let mut failures = vec![];
            for call in calls {
                match tasks.wait(call) {
                    Ok(_) => bail!("oversized entity result was delivered"),
                    Err(error) => {
                        let Some(failure) = entity_call_failure(&error) else {
                            return Err(error);
                        };
                        failures.push(json!([
                            failure.error_type,
                            failure.error_message,
                            failure.is_non_retriable
                        ]));
                    }
                }
            }
            Ok(Value::Array(failures))
        })),
    )?;
    let mut h = LocalHost::default();
    let (tx, rx) = mpsc::channel();
    h.set_warning_logger(move |line| tx.send(line.to_owned()).unwrap());
    start(&mut h, "caller", "CallsLarge", Value::Null);
    h.drive(&r.executor(), 5)?;
    let output = output(&h, "caller");
    let failures = output.as_array().unwrap();
    assert_eq!(failures.len(), 5);
    for failure in failures {
        assert_eq!(failure[0], "EntityResultTooLarge");
        assert!(
            failure[1]
                .as_str()
                .unwrap()
                .contains("worker completion bound")
        );
        assert_eq!(failure[2], true);
    }
    assert_eq!(runs.load(Ordering::SeqCst), 6);
    assert!(
        rx.try_iter().any(
            |s| s.contains("failing the calls and dropping the signals of 6 entity operations")
        )
    );
    assert!(h.get_entity(&EntityId::new("large", "a")?, true).is_none());
    Ok(())
}

#[test]
fn concurrent_tasks_match_replies_by_request_and_reject_foreign_handles() -> Result<()> {
    let mut r = counter_registry()?;
    r.add_orchestrator(
        "Totals",
        "",
        &[],
        Some(Box::new(|o, _| {
            let id = EntityId::new("counter", "a")?;
            let mut tasks = o.concurrent_tasks()?;
            let first = tasks.entity(&id, "add", Some(&json!(2)))?;
            let second = tasks.entity(&id, "add", Some(&json!(7)))?;
            let last = tasks.wait(second)?;
            let initial = tasks.wait(first)?;
            let foreign = tasks.entity(&id, "get", None)?;
            let mut other = o.concurrent_tasks()?;
            anyhow::ensure!(other.wait(foreign).is_err(), "accepted a foreign handle");
            Ok(json!([initial, last]))
        })),
    )?;
    let mut h = LocalHost::default();
    start(&mut h, "totals", "Totals", Value::Null);
    h.drive(&r.executor(), 6)?;
    assert_eq!(output(&h, "totals"), json!([2, 9]));
    Ok(())
}

#[test]
fn disabled_logger_keeps_failed_signal_diagnostics_off_stderr() -> Result<()> {
    const CHILD: &str = "DURABLETASK_LOCAL_HOST_LOGGER_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let result = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "disabled_logger_keeps_failed_signal_diagnostics_off_stderr",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()?;
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(
            result.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(String::from_utf8_lossy(&result.stdout).contains("signal failure recorded"));
        return Ok(());
    }
    let mut r = TaskRegistry::default();
    r.entities
        .register_factory("target", |_| bail!("factory-error-marker"))?;
    let mut h = LocalHost::default();
    h.set_warning_logger(|line| eprintln!("{line}"));
    h.clear_warning_logger();
    h.signal_entity(
        SignalEntityOptions::default().into_request(&EntityId::new("target", "a")?, "op")?,
    )?;
    assert_eq!(h.drive(&r.executor(), 2)?, 1);
    let warnings = h.take_warnings();
    assert!(warnings.iter().any(
        |line| line.contains("dropped entity signal") && line.contains("factory-error-marker")
    ));
    println!("signal failure recorded");
    Ok(())
}

#[path = "local_host/tracing.rs"]
mod tracing;

#[path = "local_host/dialer.rs"]
mod dialer;
