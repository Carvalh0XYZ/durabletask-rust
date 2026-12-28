// Adapted from durabletask-go/task/{channel,select,task_completion,cancel}_test.go.
use anyhow::Result;
use durabletask::{
    Context, Workflow,
    channel_selection::{
        Choice::{Receive, Send, Task},
        Selections, Wait, try_typed,
    },
    channels::{
        Case, Channels, SelectError,
        Selected::{self, Received, Sent},
    },
    composition::{Semantics, State, TaskCollection},
    failure_properties::DurableError,
    replay_turn,
    task_cancel::{Canceled, Scopes},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use serde_json::{Value, json};
use std::{cell::Cell, collections::HashMap, rc::Rc};

struct Turn<F>(F);
impl<F: Fn(&mut Context<'_>) -> Result<Value>> Workflow for Turn<F> {
    const NAME: &'static str = "selection";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["work"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(ctx)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}
fn record(event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        timestamp: Some(prost_types::Timestamp::default()),
        event_type: Some(event),
    }
}
fn start() -> Vec<HistoryEvent> {
    vec![
        record(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
        record(Event::ExecutionStarted(ExecutionStartedEvent {
            name: "selection".into(),
            ..Default::default()
        })),
    ]
}
fn raised(name: &str, raw: &str) -> HistoryEvent {
    record(Event::EventRaised(EventRaisedEvent {
        name: name.into(),
        input: Some(raw.into()),
    }))
}
fn turn(
    past_events: Vec<HistoryEvent>,
    new_events: Vec<HistoryEvent>,
    run: impl Fn(&mut Context<'_>) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    replay_turn(
        &Turn(run),
        OrchestratorRequest {
            instance_id: "instance".into(),
            past_events,
            new_events,
            ..Default::default()
        },
    )
}
fn end(response: &OrchestratorResponse) -> &CompleteOrchestrationAction {
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(done)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("{response:?}")
    };
    done
}
fn value(response: &OrchestratorResponse) -> Value {
    let done = end(response);
    assert_eq!(
        done.orchestration_status,
        OrchestrationStatus::Completed as i32,
        "{done:?}"
    );
    serde_json::from_str(done.result.as_deref().unwrap()).unwrap()
}
fn both(
    history: Vec<HistoryEvent>,
    expected: &Value,
    run: impl Fn(&mut Context<'_>) -> Result<Value>,
) -> Result<()> {
    for (old, new) in [(history.clone(), vec![]), (vec![], history)] {
        assert_eq!(&value(&turn(old, new, &run)?), expected);
    }
    Ok(())
}
type Engine = Selections<i32>;
fn received(wait: &Wait<i32>) -> i32 {
    let Some(Ok((0, Received(n)))) = wait.outcome() else {
        panic!("missing receive")
    };
    *n
}
fn sent(wait: &Wait<i32>) {
    assert_eq!(wait.outcome(), Some(&Ok((0, Sent))));
}

#[test]
fn fifo_at_each_capacity() -> Result<()> {
    for capacity in [0, 1, 3] {
        for _ in 0..10 {
            both(start(), &json!([1, 2, 3]), |_| {
                let mut e = Engine::default();
                let root = e.scope();
                let q = e.channel(capacity);
                let sends = (1..=3)
                    .map(|v| e.select(&root, &[Send(q.clone(), v)]))
                    .collect::<Result<Vec<_>, _>>()?;
                assert_eq!(e.pending(), 3 - capacity);
                let mut values = vec![];
                for send in sends {
                    values.push(received(&e.select(&root, &[Receive(q.clone())])?));
                    sent(&send);
                }
                assert_eq!(e.buffered(&q)?, 0);
                e.finish_local()?;
                Ok(json!(values))
            })?;
        }
    }
    Ok(())
}
#[test]
fn oldest_blocked_sender_refills_before_newcomer() -> Result<()> {
    let mut e = Engine::default();
    let s = e.scope();
    let q = e.channel(1);
    sent(&e.select(&s, &[Send(q.clone(), 0)])?);
    let first = e.select(&s, &[Send(q.clone(), 1)])?;
    assert!(first.outcome().is_none());
    assert_eq!(received(&e.select(&s, &[Receive(q.clone())])?), 0);
    let second = e.select(&s, &[Send(q.clone(), 2)])?;
    sent(&first);
    assert!(second.outcome().is_none());
    for n in [1, 2] {
        assert_eq!(received(&e.select(&s, &[Receive(q.clone())])?), n);
    }
    sent(&second);
    e.finish_local()
}
#[test]
fn cross_channel_pair_commits_only_one_alternative() -> Result<()> {
    let mut e = Engine::default();
    let s = e.scope();
    let a = e.channel(0);
    let b = e.channel(0);
    let read = e.select(&s, &[Receive(b.clone()), Receive(a.clone())])?;
    sent(&e.select(&s, &[Send(a, 1), Send(b, 2)])?);
    assert_eq!(read.outcome(), Some(&Ok((1, Received(1)))));
    e.finish_local()
}
#[test]
fn mixed_groups_skip_self_and_preserve_peer_order() -> Result<()> {
    both(start(), &json!([100, 200]), |_| {
        let mut e = Engine::default();
        let s = e.scope();
        let q = e.channel(0);
        let first = e.select(&s, &[Receive(q.clone())])?;
        for offset in [100, 200] {
            let cases: Vec<_> = (0..128)
                .flat_map(|i| [Send(q.clone(), offset + i), Receive(q.clone())])
                .collect();
            let send = e.select(&s, &cases)?;
            if offset == 200 {
                assert!(send.outcome().is_none());
                let second = e.select(&s, &[Receive(q.clone())])?;
                sent(&send);
                e.finish_local()?;
                return Ok(json!([received(&first), received(&second)]));
            }
            sent(&send);
        }
        unreachable!()
    })
}
#[test]
fn many_alternatives_publish_one_result_per_group() -> Result<()> {
    for _ in 0..10 {
        both(start(), &json!(0), |_| {
            let mut e = Engine::default();
            let s = e.scope();
            let q = e.channel(0);
            let read = e.select(&s, &vec![Receive(q.clone()); 128])?;
            let sends: Vec<_> = (0..128).map(|i| Send(q.clone(), i)).collect();
            sent(&e.select(&s, &sends)?);
            e.finish_local()?;
            Ok(json!(received(&read)))
        })?;
    }
    Ok(())
}
#[test]
fn shared_cases_are_snapshotted_per_wait() -> Result<()> {
    let mut e = Engine::default();
    let s = e.scope();
    let q = e.channel(0);
    let mut cases = [Receive(q.clone())];
    let a = e.select(&s, &cases)?;
    let b = e.select(&s, &cases)?;
    cases[0] = Task(e.leaf());
    assert!(matches!(cases[0], Task(_)));
    for n in [1, 2] {
        sent(&e.select(&s, &[Send(q.clone(), n)])?);
    }
    assert_eq!((received(&a), received(&b)), (1, 2));
    e.finish_local()
}
#[test]
fn ready_task_preempts_both_sides() -> Result<()> {
    let mut e = Engine::default();
    let s = e.scope();
    let q = e.channel(0);
    let t = e.leaf();
    e.record(&t, Ok(json!(null)))?;
    for op in [Receive(q.clone()), Send(q, 42)] {
        let wait = e.select(&s, &[op, Task(t.clone())])?;
        assert_eq!(wait.outcome(), Some(&Ok((1, Selected::Task))));
    }
    e.finish_local()
}
#[test]
fn completed_peer_withdraws_send_before_next_receive() -> Result<()> {
    let mut e = Engine::default();
    let s = e.scope();
    let q = e.channel(0);
    let t = e.leaf();
    let old = e.select(&s, &[Send(q.clone(), 1), Task(t.clone())])?;
    assert!(old.outcome().is_none());
    e.record(&t, Ok(Value::Null))?;
    let read = e.select(&s, &[Receive(q.clone())])?;
    sent(&e.select(&s, &[Send(q, 2)])?);
    assert_eq!(old.outcome(), Some(&Ok((1, Selected::Task))));
    assert_eq!(received(&read), 2);
    e.finish_local()
}
#[test]
fn cancellation_removes_wait_and_allows_reuse() -> Result<()> {
    for capacity in [0, 1] {
        for sending in [false, true] {
            let mut e = Engine::default();
            let root = e.scope();
            let child = e.scope();
            let q = e.channel(capacity);
            if sending && capacity == 1 {
                sent(&e.select(&root, &[Send(q.clone(), 1)])?);
            }
            let op = if sending {
                Send(q.clone(), 2)
            } else {
                Receive(q.clone())
            };
            let wait = e.select(&child, &[op])?;
            assert!(wait.outcome().is_none());
            e.cancel(&child)?;
            assert_eq!(wait.outcome(), Some(&Err(SelectError::Canceled)));
            assert_eq!(e.pending(), 0);
            assert!(matches!(
                e.select(&child, &[Receive(q.clone())]),
                Err(SelectError::Canceled)
            ));
            if sending && capacity == 1 {
                assert_eq!(received(&e.select(&root, &[Receive(q.clone())])?), 1);
            }
            let send = e.select(&root, &[Send(q.clone(), 3)])?;
            assert_eq!(received(&e.select(&root, &[Receive(q)])?), 3);
            sent(&send);
            e.finish_local()?;
        }
    }
    Ok(())
}
#[test]
fn cancellation_keeps_committed_delivery() -> Result<()> {
    let mut e = Engine::default();
    let root = e.scope();
    let child = e.scope();
    let q = e.channel(0);
    let read = e.select(&child, &[Receive(q.clone())])?;
    sent(&e.select(&root, &[Send(q, 42)])?);
    e.cancel(&child)?;
    assert_eq!(received(&read), 42);
    e.finish_local()
}
#[test]
fn self_match_and_receive_cycle_fail_the_turn() -> Result<()> {
    for cycle in [false, true] {
        let response = turn(vec![], start(), |_| {
            let mut e = Engine::default();
            let s = e.scope();
            let a = e.channel(0);
            let b = e.channel(0);
            if cycle {
                let left = e.select(&s, &[Receive(b.clone())])?;
                let right = e.select(&s, &[Receive(a.clone())])?;
                if let Some(Ok((_, Received(n)))) = left.outcome() {
                    e.select(&s, &[Send(a, *n)])?;
                }
                if let Some(Ok((_, Received(n)))) = right.outcome() {
                    e.select(&s, &[Send(b, *n)])?;
                }
            } else {
                e.select(&s, &[Send(a.clone(), 1), Receive(a)])?;
            }
            e.finish_local()?;
            Ok(Value::Null)
        })?;
        let done = end(&response);
        assert_eq!(
            done.orchestration_status,
            OrchestrationStatus::Failed as i32
        );
        assert!(
            done.failure_details
                .as_ref()
                .unwrap()
                .error_message
                .contains("orchestration deadlock")
        );
    }
    Ok(())
}
#[test]
fn external_wait_unloads_then_replays_rendezvous() -> Result<()> {
    let retained = Rc::new(Cell::new(None));
    let run = |ctx: &mut Context<'_>| -> Result<Value> {
        let mut e = Engine::default();
        let s = e.scope();
        let q = e.channel(0);
        let read = e.select(&s, &[Receive(q.clone())])?;
        retained.set(Some(read.clone()));
        let n = serde_json::from_value(ctx.wait_event("value")?)?;
        sent(&e.select(&s, &[Send(q, n)])?);
        e.finish_local()?;
        Ok(json!(received(&read)))
    };
    assert!(turn(vec![], start(), run)?.actions.is_empty());
    assert_eq!(
        retained.take().unwrap().outcome(),
        Some(&Err(SelectError::Canceled))
    );
    assert_eq!(
        value(&turn(
            start(),
            vec![
                record(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
                raised("value", "9")
            ],
            run
        )?),
        json!(9)
    );
    Ok(())
}

#[test]
fn canceled_receive_leaves_valid_and_malformed_payloads_for_root() -> Result<()> {
    for raw in ["42", r#""not an integer""#] {
        let mut history = start();
        history.extend([raised("payload", raw), raised("ready", "null")]);
        both(history, &json!(true), |ctx| {
            let mut s = Scopes::new(ctx)?;
            let root = s.root();
            let ch = s.channel::<i32>("payload")?;
            let ready = s.listen(&root, "ready")?;
            s.wait(&ready)?;
            let child = s.child(&root)?;
            s.cancel(&child)?;
            let never = s.listen(&child, "never")?;
            assert!(s.wait(&never).unwrap_err().is::<Canceled>());
            assert!(s.receive(&child, &ch).unwrap_err().is::<Canceled>());
            let next = s.try_receive(&root, &ch);
            if raw == "42" {
                assert_eq!(next?, Some(42));
            } else {
                assert!(next.unwrap_err().is::<serde_json::Error>());
            }
            assert_eq!(s.try_receive(&root, &ch)?, None);
            Ok(json!(s.pending_waits() == 0))
        })?;
    }
    Ok(())
}
#[test]
fn typed_decode_consumes_once_and_preserves_syntax_error() -> Result<()> {
    fn check<T: serde::de::DeserializeOwned>(s: &mut Scopes<'_, '_>) -> Result<()> {
        let ch = s.channel::<T>("value")?;
        let root = s.root();
        let Err(err) = try_typed(s, &root, &ch) else {
            panic!("invalid JSON accepted")
        };
        assert!(
            err.to_string()
                .contains(&format!("as {}:", std::any::type_name::<T>()))
        );
        assert!(err.downcast_ref::<serde_json::Error>().unwrap().is_syntax());
        assert!(s.try_receive(&root, &ch)?.is_none());
        Ok(())
    }
    let mut history = start();
    for _ in 0..4 {
        history.extend([raised("VALUE", "!"), raised("ready", "null")]);
    }
    both(history, &json!(true), |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let ready = s.channel::<Value>("ready")?;
        s.receive(&root, &ready)?;
        check::<Value>(&mut s)?;
        s.receive(&root, &ready)?;
        check::<Box<i32>>(&mut s)?;
        s.receive(&root, &ready)?;
        check::<Vec<i32>>(&mut s)?;
        s.receive(&root, &ready)?;
        check::<HashMap<String, i32>>(&mut s)?;
        Ok(json!(true))
    })
}
#[test]
fn duplicate_event_wait_uses_one_receiver_and_first_position() -> Result<()> {
    for buffered in [false, true] {
        let mut history = start();
        history.push(raised("value", "42"));
        if buffered {
            history.push(raised("ready", "null"));
        }
        both(history, &json!([0, 42]), |ctx| {
            let mut s = Scopes::new(ctx)?;
            let root = s.root();
            let ch = s.channel::<i32>("value")?;
            if buffered {
                let gate = s.listen(&root, "ready")?;
                s.wait(&gate)?;
            }
            let observed = Rc::new(Cell::new(None));
            let signal = Rc::clone(&observed);
            s.enqueue(&root, move |s| {
                signal.set(Some(s.pending_waits()));
                Ok(())
            })?;
            let result = s.select_event(&root, &[ch.clone(), ch])?;
            assert_eq!(observed.get(), if buffered { None } else { Some(1) });
            assert_eq!(s.pending_waits(), 0);
            Ok(json!(result))
        })?;
    }
    Ok(())
}
#[test]
fn duplicate_task_wait_registers_once_and_dispatches_first() -> Result<()> {
    for ready in [false, true] {
        both(start(), &json!([0, 1]), |ctx| {
            ctx.task_scope(|s| {
                let task = s.new_task()?;
                if ready {
                    s.resolve(&task, "42".into())?;
                } else {
                    let destination = task.clone();
                    s.spawn(move |s| s.resolve(&destination, "42".into()))?;
                }
                let mut calls = 0;
                let mut at = None;
                s.select(&[task.clone(), task.clone()], |index| {
                    calls += 1;
                    at = Some(index);
                })?;
                assert!(s.progress().children.is_empty());
                assert_eq!(s.await_task(&task)?, "42");
                Ok(json!([at, calls]))
            })
        })?;
        let mut tasks = TaskCollection::<i32, ()>::new(Semantics::History);
        let task = tasks.leaf();
        if ready {
            tasks.record(&task, Ok(42))?;
        }
        let race = tasks.when_any(&[task.clone(), task.clone()])?;
        assert_eq!(tasks.dependents(&task)?, usize::from(!ready));
        if !ready {
            tasks.record(&task, Ok(42))?;
        }
        assert_eq!(tasks.state(&race)?, State::Winner(&task));
        assert_eq!(tasks.dependents(&task)?, 0);
    }
    Ok(())
}
#[test]
fn earlier_event_beats_later_task() -> Result<()> {
    let mut e = Channels::<(), (), ()>::new();
    let root = e.scope();
    let event = e.event();
    let task = e.leaf();
    let cases = [Case::Task(&task), Case::Event(&event)];
    assert_eq!(e.select(&root, &root, &cases)?, None);
    e.raise(&event, r#""event""#.into())?;
    e.record(&task, Ok(()))?;
    let Some((1, Selected::Event(raw))) = e.select(&root, &root, &cases)? else {
        panic!("event lost")
    };
    assert_eq!(serde_json::from_str::<String>(&raw)?, "event");
    assert_eq!(e.select(&root, &root, &cases)?, Some((0, Selected::Task)));
    Ok(())
}
fn failed(name: &str, id: i32) -> DurableError {
    DurableError::TaskFailed {
        name: name.into(),
        id,
        details: Box::new(TaskFailureDetails {
            error_type: name.into(),
            error_message: format!("{name} failed"),
            ..Default::default()
        }),
    }
}
#[test]
fn race_and_join_follow_history_order() -> Result<()> {
    let mut tasks = TaskCollection::<(), DurableError>::new(Semantics::History);
    let pair = [tasks.leaf(), tasks.leaf()];
    let race = tasks.when_any(&pair)?;
    tasks.record(&pair[1], Ok(()))?;
    tasks.record(&pair[0], Ok(()))?;
    assert_eq!(tasks.state(&race)?, State::Winner(&pair[1]));
    let pair = [tasks.leaf(), tasks.leaf()];
    let join = tasks.when_all(&pair)?;
    tasks.record(&pair[1], Err(failed("second", 1)))?;
    assert_eq!(tasks.state(&join)?, State::Pending);
    tasks.record(&pair[0], Err(failed("first", 0)))?;
    let State::Failed(error) = tasks.state(&join)? else {
        panic!("missing failure")
    };
    assert_eq!(
        error.to_string(),
        "Task 'second' (#1) failed with an unhandled exception: second failed"
    );
    Ok(())
}
#[test]
fn completion_reads_are_repeatable_and_preserve_typed_outcomes() -> Result<()> {
    for outcome in [
        Ok("done"),
        Err(anyhow::Error::new(failed("work", 0))),
        Err(std::io::Error::other("local failure").into()),
        Err(Canceled.into()),
    ] {
        let mut tasks = TaskCollection::new(Semantics::History);
        let leaf = tasks.leaf();
        for _ in 0..2 {
            assert!(matches!(tasks.state(&leaf)?, State::Pending));
        }
        let expected = outcome.as_ref().err().map(|e| e.to_string());
        tasks.record(&leaf, outcome)?;
        for _ in 0..2 {
            assert!(!matches!(tasks.state(&leaf)?, State::Pending));
            match (tasks.state(&leaf)?, expected.as_deref()) {
                (State::Value(value), None) => assert_eq!(*value, "done"),
                (State::Failed(error), Some(message)) => {
                    assert_eq!(error.to_string(), message);
                    match message {
                        "task canceled" => assert!(error.is::<Canceled>()),
                        "local failure" => assert!(error.is::<std::io::Error>()),
                        _ => assert!(error.is::<DurableError>()),
                    }
                }
                _ => panic!("outcome changed"),
            }
        }
    }
    Ok(())
}
#[test]
fn first_completion_survives_cancel_failure_and_duplicate() -> Result<()> {
    let mut tasks = TaskCollection::<_, anyhow::Error>::new(Semantics::History);
    let task = tasks.leaf();
    assert!(tasks.record(&task, Ok("first"))?);
    for late in [
        Err(Canceled.into()),
        Err(failed("late", 0).into()),
        Ok("second"),
    ] {
        assert!(!tasks.record(&task, late)?);
    }
    assert!(matches!(tasks.state(&task)?, State::Value(&"first")));
    let mut history = start();
    history.push(raised("value", r#""first""#));
    both(history, &json!("first"), |ctx| {
        let mut s = Scopes::new(ctx)?;
        let child = s.child(&s.root())?;
        let task = s.listen(&child, "value")?;
        assert_eq!(s.wait(&task)?, json!("first"));
        s.cancel(&child)?;
        s.run_ready()?;
        assert!(s.is_canceled(&child)?);
        s.wait(&task)
    })
}

fn scheduled(response: &OrchestratorResponse) {
    assert_eq!(response.actions.len(), 1);
    let Some(Action::ScheduleTask(action)) = &response.actions[0].orchestrator_action_type else {
        panic!("activity did not dispatch")
    };
    assert_eq!(action.name, "work");
}
#[test]
fn same_side_waits_stay_parked_through_dispatch() -> Result<()> {
    for capacity in [0, 1] {
        for sending in [false, true] {
            let response = turn(vec![], start(), |ctx| {
                let mut e = Engine::default();
                let s = e.scope();
                let q = e.channel(capacity);
                if sending && capacity == 1 {
                    sent(&e.select(&s, &[Send(q.clone(), 0)])?);
                }
                let op = if sending { Send(q, 1) } else { Receive(q) };
                let mut waits = vec![];
                for _ in 0..128 {
                    waits.push(e.select(&s, std::slice::from_ref(&op))?);
                }
                let mut scopes = Scopes::new(ctx)?;
                let work = scopes.activity(&scopes.root(), "work", Value::Null);
                assert_eq!(e.pending(), 128);
                for wait in waits {
                    assert!(wait.outcome().is_none());
                    assert_eq!(wait.polls(), 1);
                }
                work
            })?;
            scheduled(&response);
        }
    }
    Ok(())
}
#[test]
fn mixed_group_yields_to_activity_and_replays_once() -> Result<()> {
    let run = |ctx: &mut Context<'_>| -> Result<Value> {
        let mut e = Engine::default();
        let s = e.scope();
        let q = e.channel(0);
        let task = e.leaf();
        let mut cases: Vec<_> = (0..128)
            .flat_map(|n| [Send(q.clone(), n), Receive(q.clone())])
            .collect();
        cases.push(Task(task.clone()));
        let group = e.select(&s, &cases)?;
        assert_eq!(e.pending(), 1);
        assert_eq!(e.pending_operations(&q), (128, 128));
        assert!(group.outcome().is_none());
        assert!(e.result(&task)?.is_none());
        let mut scopes = Scopes::new(ctx)?;
        let result = scopes.activity(&scopes.root(), "work", Value::Null)?;
        assert!(e.record(&task, Ok(result))?);
        assert_eq!(group.outcome(), Some(&Ok((256, Selected::Task))));
        assert!(matches!(e.result(&task)?, Some(Ok(Value::Null))));
        assert_eq!(e.pending_operations(&q), (0, 0));
        e.finish_local()?;
        Ok(json!(
            group.outcome().and_then(|v| v.as_ref().ok()).map(|v| v.0)
        ))
    };
    scheduled(&turn(vec![], start(), run)?);
    let mut old = start();
    old.push(HistoryEvent {
        event_id: 0,
        ..record(Event::TaskScheduled(TaskScheduledEvent {
            name: "work".into(),
            ..Default::default()
        }))
    });
    let new = vec![
        record(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
        record(Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 0,
            result: None,
        })),
    ];
    let resumed = turn(old.clone(), new.clone(), run)?;
    assert_eq!(value(&resumed), json!(256));
    old.extend(new);
    assert_eq!(resumed, turn(old, vec![], run)?);
    Ok(())
}
