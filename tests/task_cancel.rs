// durabletask-go/task/{cancel,channel,select,external_event,coroutine_cancellation}_test.go
use anyhow::Result;
use durabletask::{
    Context, DeterministicMismatch, EntityId, Retry, Workflow,
    activity_context::ActivityCall,
    composition::Task,
    failure_properties::DurableError,
    replay_turn,
    retry_policy::{RetryOptions, RetryPolicy},
    rollover::ContinueAsNew,
    task_cancel::{Canceled, Scopes},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{cell::Cell, rc::Rc, time::Duration};

struct Scenario<F>(F);

impl<F: Fn(&mut Scopes<'_, '_>) -> Result<Value>> Workflow for Scenario<F> {
    const NAME: &'static str = "scopes";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["unused"];

    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(&mut Scopes::new(ctx)?)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(Timestamp {
            seconds: 100,
            nanos: 0,
        }),
        event_type: Some(event),
    }
}

fn start() -> Vec<HistoryEvent> {
    vec![
        record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
        record(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "scopes".into(),
                ..Default::default()
            }),
        ),
    ]
}

fn raised(name: &str, payload: &str) -> HistoryEvent {
    record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: Some(payload.into()),
        }),
    )
}

fn turn(
    past_events: Vec<HistoryEvent>,
    new_events: Vec<HistoryEvent>,
    f: impl Fn(&mut Scopes<'_, '_>) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    replay_turn(
        &Scenario(f),
        OrchestratorRequest {
            instance_id: "instance".into(),
            past_events,
            new_events,
            ..Default::default()
        },
    )
}

fn result(response: &OrchestratorResponse) -> Value {
    let Some(Action::CompleteOrchestration(end)) =
        &response.actions.last().unwrap().orchestrator_action_type
    else {
        panic!("missing completion {response:?}");
    };
    assert_eq!(
        end.orchestration_status,
        OrchestrationStatus::Completed as i32,
        "{end:?}"
    );
    serde_json::from_str(end.result.as_deref().unwrap()).unwrap()
}

fn both(events: Vec<HistoryEvent>, f: impl Fn(&mut Scopes<'_, '_>) -> Result<Value>) -> Result<()> {
    for (past, new) in [(vec![], events.clone()), (events, vec![])] {
        let response = turn(past, new, &f)?;
        assert_eq!(response.actions.len(), 1);
        assert_eq!(result(&response), json!(true));
        assert!(response.custom_status.is_none());
    }
    Ok(())
}

fn canceled<T>(outcome: Result<T>) -> bool {
    outcome.is_err_and(|e| e.is::<Canceled>())
}

#[test]
fn applied_cancellation_precedes_selection() -> Result<()> {
    for buffered in [false, true] {
        for (current, supplied) in [(true, false), (false, true), (true, true)] {
            let mut events = start();
            if buffered {
                events.push(raised("payload", "42"));
            }
            events.push(raised("ready", "null"));
            both(events, |s| {
                let root = s.root();
                let payload = s.channel::<i32>("payload")?;
                s.receive(&root, &s.channel::<Value>("ready")?)?;
                let child = s.child(&root)?;
                let runner = if current { &child } else { &root };
                let selector = if supplied {
                    child.clone()
                } else {
                    root.clone()
                };
                let observed = Rc::new(Cell::new(false));
                let flag = Rc::clone(&observed);
                let target = child.clone();
                let candidate = payload.clone();
                s.enqueue(runner, move |s| {
                    s.cancel(&target)?;
                    assert!(!s.is_canceled(&target)?);
                    let wait = s.listen(&target, "boundary")?;
                    assert!(canceled(s.wait(&wait)));
                    assert!(s.is_canceled(&target)?);
                    flag.set(canceled(s.select_event(&selector, &[candidate])));
                    Ok(())
                })?;
                s.run_ready()?;
                assert_eq!(s.pending_waits(), 0);
                assert_eq!(s.try_receive(&root, &payload)?, buffered.then_some(42));
                assert_eq!(s.try_receive(&root, &payload)?, None);
                Ok(json!(observed.get()))
            })?;
        }
    }
    Ok(())
}

#[test]
fn typed_receive_checks_cancellation_before_decoding() -> Result<()> {
    for raw in ["42", r#""not an integer""#] {
        let mut events = start();
        events.extend([raised("payload", raw), raised("ready", "null")]);
        both(events, |s| {
            let root = s.root();
            let channel = s.channel::<i32>("payload")?;
            s.receive(&root, &s.channel::<Value>("ready")?)?;
            let child = s.child(&root)?;
            s.cancel(&child)?;
            let wait = s.listen(&child, "never")?;
            assert!(canceled(s.wait(&wait)));
            assert!(canceled(s.receive(&child, &channel)));
            let read = s.try_receive(&root, &channel);
            if raw == "42" {
                assert_eq!(read?, Some(42));
            } else {
                assert!(read.unwrap_err().is::<serde_json::Error>());
            }
            Ok(json!(s.try_receive(&root, &channel)?.is_none()))
        })?;
    }
    Ok(())
}

#[test]
fn pending_cancel_allows_ready_selection_and_root_observation() -> Result<()> {
    let mut events = start();
    events.extend([raised("payload", "42"), raised("ready", "null")]);
    both(events, |s| {
        let root = s.root();
        let payload = s.channel::<i32>("payload")?;
        s.receive(&root, &s.channel::<Value>("ready")?)?;
        let child = s.child(&root)?;
        let wait = s.listen(&child, "never")?;
        s.cancel(&child)?;
        assert_eq!(s.select_event(&child, &[payload])?, (0, 42));
        assert!(canceled(s.wait(&wait)));
        assert_eq!(s.when_any(std::slice::from_ref(&wait))?, 0);
        Ok(json!(canceled(s.wait(&wait))))
    })
}

#[test]
fn inherited_cancellation_suppresses_new_work() -> Result<()> {
    for operation in ["activity", "sub-orchestration", "timer", "entity_call"] {
        both(start(), |s| {
            let child = s.child(&s.root())?;
            s.cancel(&child)?;
            let wait = s.listen(&child, "never")?;
            assert!(canceled(s.wait(&wait)));
            let count = s.scope_count();
            let late = s.child(&child)?;
            assert_eq!(s.scope_count(), count);
            let blocked = match operation {
                "activity" => canceled(s.activity(&late, "unused", Value::Null)),
                "sub-orchestration" => canceled(s.sub_orchestration(&late, "unused")),
                "timer" => canceled(s.timer(&late, Duration::from_secs(3600))),
                _ => canceled(s.call_entity(
                    &late,
                    &EntityId::new("counter", "canceled")?,
                    "get",
                    None,
                )),
            };
            Ok(json!(blocked))
        })?;
    }
    Ok(())
}

#[test]
fn queued_callbacks_skip_canceled_branches() -> Result<()> {
    for ordering in [
        "already-canceled",
        "cancel-before-enqueue",
        "cancel-after-enqueue",
    ] {
        both(start(), |s| {
            let root = s.root();
            let child = s.child(&root)?;
            if ordering != "cancel-after-enqueue" {
                s.cancel(&child)?;
            }
            if ordering == "already-canceled" {
                let wait = s.listen(&child, "never")?;
                assert!(canceled(s.wait(&wait)));
            }
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            s.enqueue(&child, move |s| {
                flag.set(true);
                s.set_status(json!("canceled callback ran"));
                Ok(())
            })?;
            s.cancel(&child)?;
            let sibling = Rc::new(Cell::new(false));
            let flag = Rc::clone(&sibling);
            s.enqueue(&root, move |_| {
                flag.set(true);
                Ok(())
            })?;
            s.run_ready()?;
            Ok(json!(!ran.get() && sibling.get()))
        })?;
    }
    Ok(())
}

#[test]
fn nested_timer_observes_boundary_and_detaches_late_child() -> Result<()> {
    for cancel_first in [false, true] {
        let response = turn(vec![], start(), |s| {
            let child = s.child(&s.root())?;
            if cancel_first {
                s.cancel(&child)?;
            }
            let grandchild = s.child(&child)?;
            assert!(!s.is_canceled(&grandchild)?);
            let timer = s.timer(&grandchild, Duration::from_secs(3600))?;
            if !cancel_first {
                s.cancel(&child)?;
            }
            assert!(canceled(s.wait(&timer)));
            let count = s.scope_count();
            let late = s.child(&grandchild)?;
            Ok(json!(s.is_canceled(&late)? && count == s.scope_count()))
        })?;
        assert_eq!(response.actions.len(), 2);
        assert!(matches!(
            response.actions[0].orchestrator_action_type,
            Some(Action::CreateTimer(_))
        ));
        assert_eq!(result(&response), json!(true));
    }
    Ok(())
}

#[test]
fn timer_action_survives_cancel_and_late_fire() -> Result<()> {
    fn run(s: &mut Scopes<'_, '_>) -> Result<Value> {
        let child = s.child(&s.root())?;
        let timer = s.timer(&child, Duration::from_secs(3600))?;
        s.cancel(&child)?;
        Ok(json!(canceled(s.wait(&timer))))
    }
    let first = turn(vec![], start(), run)?;
    assert_eq!(first.actions.len(), 2);
    assert_eq!(result(&first), json!(true));
    let Some(Action::CreateTimer(timer)) = &first.actions[0].orchestrator_action_type else {
        panic!("missing timer")
    };
    let fire_at = timer.fire_at;
    assert_eq!(fire_at.unwrap().seconds, 3700);
    let mut past = start();
    past.push(record(
        0,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    let second = turn(
        past,
        vec![
            start().remove(0),
            record(
                -1,
                Event::TimerFired(TimerFiredEvent {
                    timer_id: 0,
                    fire_at,
                }),
            ),
        ],
        run,
    )?;
    assert_eq!(second.actions.len(), 1);
    assert_eq!(result(&second), json!(true));
    Ok(())
}

#[test]
fn cancellation_race_uses_completion_order() -> Result<()> {
    for _ in 0..200 {
        let response = turn(vec![], start(), |s| {
            let child = s.child(&s.root())?;
            let first = s.timer(&child, Duration::from_secs(3600))?;
            let second = s.timer(&child, Duration::from_secs(7200))?;
            s.cancel(&child)?;
            assert_eq!(s.when_any(&[second.clone(), first.clone()])?, 1);
            Ok(json!(s.when_any(&[first, second])? == 0))
        })?;
        assert_eq!(result(&response), json!(true));
    }
    Ok(())
}

#[test]
fn registered_waiters_take_newest_first() -> Result<()> {
    for count in [2, 3] {
        let mut events = vec![start().remove(0)];
        events.extend((1..=count).map(|i| raised("signal", &format!(r#""event-{i}""#))));
        let response = turn(start(), events, |s| {
            let root = s.root();
            let waits = (0..count)
                .map(|i| s.listen(&root, if i == 0 { "signal" } else { "SIGNAL" }))
                .collect::<Result<Vec<_>>>()?;
            let mut values = vec![Value::Null; count];
            for i in (0..count).rev() {
                values[i] = s.wait(&waits[i])?;
            }
            Ok(Value::Array(values))
        })?;
        assert_eq!(
            result(&response),
            json!(
                (1..=count)
                    .rev()
                    .map(|i| format!("event-{i}"))
                    .collect::<Vec<_>>()
            )
        );
    }
    Ok(())
}

#[test]
fn canceled_waiter_leaves_live_sibling_across_turns() -> Result<()> {
    fn run(s: &mut Scopes<'_, '_>) -> Result<Value> {
        let root = s.root();
        let active = s.listen(&root, "signal")?;
        let child = s.child(&root)?;
        let removed = s.listen(&child, "signal")?;
        s.cancel(&child)?;
        assert!(canceled(s.wait(&removed)));
        assert_eq!(s.pending_waits(), 1);
        let value = s.wait(&active)?;
        assert_eq!(s.pending_waits(), 0);
        Ok(value)
    }
    assert!(turn(vec![], start(), run)?.actions.is_empty());
    let response = turn(
        start(),
        vec![start().remove(0), raised("signal", r#""delivered""#)],
        run,
    )?;
    assert_eq!(result(&response), json!("delivered"));
    Ok(())
}

#[test]
fn typed_channel_reuses_name_and_reports_bad_payload() -> Result<()> {
    let mut events = start();
    events.extend([
        raised("value", "1"),
        raised("VALUE", "2"),
        raised("value", r#""not-an-int""#),
    ]);
    both(events, |s| {
        let root = s.root();
        let channel = s.channel::<i32>("value")?;
        assert_eq!(channel, s.channel::<i32>("VALUE")?);
        assert_eq!(s.receive(&root, &channel)?, 1);
        assert_eq!(s.receive(&root, &channel)?, 2);
        Ok(json!(
            s.receive(&root, &channel)
                .unwrap_err()
                .is::<serde_json::Error>()
        ))
    })
}

#[test]
fn child_select_detaches_before_later_delivery() -> Result<()> {
    both(start(), |s| {
        let root = s.root();
        let child = s.child(&root)?;
        let receiver = child.clone();
        let payload = s.channel::<i32>("event")?;
        let started = Rc::new(Cell::new(false));
        let flag = Rc::clone(&started);
        s.enqueue(&child, move |s| {
            flag.set(true);
            s.select_event(&receiver, &[payload])?;
            panic!("canceled callback resumed successfully")
        })?;
        s.enqueue(&root, move |s| {
            assert_eq!(s.pending_waits(), 1);
            s.cancel(&child)
        })?;
        s.run_ready()?;
        Ok(json!(started.get() && s.pending_waits() == 0))
    })
}

#[test]
fn registered_typed_branches_follow_lifo() -> Result<()> {
    let response = turn(
        start(),
        vec![
            start().remove(0),
            raised("value", "1"),
            raised("value", "2"),
        ],
        |s| {
            let root = s.root();
            let channel = s.channel::<i32>("value")?;
            let results = Rc::new([Cell::new(0), Cell::new(0)]);
            for index in 0..2 {
                let output = Rc::clone(&results);
                let event = channel.clone();
                s.enqueue(&root, move |s| {
                    output[index].set(s.receive(&s.root(), &event)?);
                    Ok(())
                })?;
            }
            s.run_ready()?;
            Ok(json!([results[0].get(), results[1].get()]))
        },
    )?;
    assert_eq!(result(&response), json!([2, 1]));
    Ok(())
}

#[test]
fn sibling_timer_cancels_blocked_branch() -> Result<()> {
    for mode in ["pending", "buffered", "timer"] {
        let run = |s: &mut Scopes<'_, '_>| {
            let root = s.root();
            let child = s.child(&root)?;
            let receiver = child.clone();
            let canceled_branch = Rc::new(Cell::new(false));
            let seen = Rc::clone(&canceled_branch);
            s.enqueue(&child, move |s| {
                let task = if mode == "pending" {
                    s.listen(&receiver, "payload")?
                } else {
                    s.timer(&receiver, Duration::from_secs(3600))?
                };
                match s.wait(&task) {
                    Err(error) if error.is::<Canceled>() => (),
                    Err(error) => return Err(error),
                    Ok(_) => anyhow::bail!("expected cancellation"),
                }
                if mode == "buffered" {
                    assert!(canceled(s.listen(&receiver, "payload")));
                }
                seen.set(true);
                Ok(())
            })?;
            s.enqueue(&root, move |s| {
                let short = s.timer(&s.root(), Duration::from_secs(1))?;
                s.wait(&short)?;
                s.cancel(&child)
            })?;
            s.run_ready()?;
            assert!(canceled_branch.get());
            assert_eq!(s.pending_waits(), 0);
            if mode == "timer" {
                return Ok(json!(true));
            }
            let listener = s.listen(&root, "payload")?;
            s.wait(&listener)
        };
        let first = turn(vec![], start(), run)?;
        assert_eq!(first.actions.len(), if mode == "pending" { 1 } else { 2 });
        let mut past = start();
        let mut fired = None;
        for action in first.actions {
            let Some(Action::CreateTimer(timer)) = action.orchestrator_action_type else {
                panic!("unexpected action")
            };
            let fire_at = timer.fire_at;
            past.push(record(
                action.id,
                Event::TimerCreated(TimerCreatedEvent { fire_at }),
            ));
            fired = Some(record(
                -1,
                Event::TimerFired(TimerFiredEvent {
                    timer_id: action.id,
                    fire_at,
                }),
            ));
        }
        let mut new = vec![start().remove(0)];
        if mode == "buffered" {
            new.push(raised("payload", r#""value""#));
        }
        new.push(fired.unwrap());
        if mode == "pending" {
            new.push(raised("payload", r#""value""#));
        }
        let second = turn(past, new, run)?;
        assert_eq!(
            result(&second),
            if mode == "timer" {
                json!(true)
            } else {
                json!("value")
            }
        );
    }
    Ok(())
}

#[test]
fn root_and_child_observe_each_others_tasks() -> Result<()> {
    let mut events = start();
    events.extend([
        raised("root", "null"),
        raised("child", "null"),
        raised("value", "3"),
    ]);
    both(events, |s| {
        let root = s.root();
        let child = s.child(&root)?;
        let parent_task = s.listen(&root, "root")?;
        let child_task = s.listen(&child, "child")?;
        s.wait(&parent_task)?;
        s.wait(&child_task)?;
        let selected = Rc::new(Cell::new(0));
        if s.when_any(&[child_task])? == 0 {
            selected.set(1);
        }
        let count = Rc::clone(&selected);
        let scope = child.clone();
        s.enqueue(&child, move |s| {
            if s.when_any(&[parent_task])? == 0 {
                count.set(count.get() + 1);
            }
            let (_, value) = s.select_event(&scope, &[s.channel::<i32>("value")?])?;
            count.set(count.get() + value);
            Ok(())
        })?;
        s.run_ready()?;
        Ok(json!(selected.get() == 5))
    })
}

// A race leaves its losers scheduled, and their results can arrive anywhere in
// the later history. Failures to guard against: a loser rejects a finished
// workflow, a rollover or a termination; it is taken for the result or the
// schedule of the next call; it is lost before a later wait, or seen before
// its place in history; losers finish in another order than history records;
// an awaited event overtakes or trails a result; a canceled loser or a dropped
// `Scopes` blocks later work; suspension leaks or loses a result; tolerance
// for losers hides a changed schedule, an unknown task or a duplicate.
// Each accepted line matches the pinned Go executor over the same history. The
// one exception is `late_activity`: Go omits an empty output, Rust writes null.
type Flow = fn(&mut Context<'_>) -> Result<Value>;
const DAY: i64 = 86400;
struct Direct(Flow);
impl Workflow for Direct {
    const NAME: &'static str = "scopes";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["unused"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(ctx)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}
fn at(offset: i64) -> Option<Timestamp> {
    Some(Timestamp {
        seconds: 100 + offset,
        nanos: 0,
    })
}
fn work(
    acks: impl IntoIterator<Item = HistoryEvent>,
    offset: i64,
    results: impl IntoIterator<Item = HistoryEvent>,
) -> Vec<HistoryEvent> {
    let mut tick = start().remove(0);
    tick.timestamp = at(offset);
    acks.into_iter().chain([tick]).chain(results).collect()
}
fn sched<const N: usize>(ids: [i32; N]) -> Vec<HistoryEvent> {
    let named = |id| {
        let event = TaskScheduledEvent {
            name: "unused".into(),
            ..Default::default()
        };
        record(id, Event::TaskScheduled(event))
    };
    ids.map(named).to_vec()
}
fn done(id: i32) -> HistoryEvent {
    let event = TaskCompletedEvent {
        task_scheduled_id: id,
        result: Some((10 + id).to_string()),
    };
    record(-1, Event::TaskCompleted(event))
}
fn failed(id: i32) -> HistoryEvent {
    let event = TaskFailedEvent {
        task_scheduled_id: id,
        failure_details: Some(TaskFailureDetails {
            error_type: "Boom".into(),
            error_message: "boom".into(),
            ..Default::default()
        }),
    };
    record(-1, Event::TaskFailed(event))
}
fn created(id: i32, offset: i64) -> HistoryEvent {
    let fire_at = at(offset);
    record(id, Event::TimerCreated(TimerCreatedEvent { fire_at }))
}
fn fired(id: i32, offset: i64) -> HistoryEvent {
    let event = TimerFiredEvent {
        timer_id: id,
        fire_at: at(offset),
    };
    record(-1, Event::TimerFired(event))
}
fn transcript(response: &OrchestratorResponse) -> String {
    let actions = response.actions.iter().map(|action| {
        let text = match action.orchestrator_action_type.as_ref().unwrap() {
            Action::ScheduleTask(_) => "task".into(),
            Action::CreateSubOrchestration(_) => "child".into(),
            Action::SendEvent(_) => "send".into(),
            Action::CreateTimer(timer) => {
                format!("timer@{}", timer.fire_at.unwrap().seconds - 100)
            }
            Action::CompleteOrchestration(end) => {
                let status = end.orchestration_status().as_str_name().to_lowercase();
                let status = status.trim_start_matches("orchestration_status_");
                let result = end.result.as_deref().unwrap_or("-");
                match end.carryover_events.len() {
                    0 => format!("{status} {result}"),
                    count => format!("{status} {result} carry={count}"),
                }
            }
            other => panic!("unexpected action {other:?}"),
        };
        format!("{} {text}", action.id)
    });
    let text = actions.collect::<Vec<_>>().join("; ");
    if text.is_empty() { "-".into() } else { text }
}
fn replays(flow: Flow, turns: Vec<Vec<HistoryEvent>>) -> Result<String> {
    let mut past_events = Vec::new();
    let mut lines = Vec::new();
    for new_events in [vec![start()], turns].concat() {
        let request = OrchestratorRequest {
            instance_id: "instance".into(),
            past_events: past_events.clone(),
            new_events: new_events.clone(),
            ..Default::default()
        };
        lines.push(transcript(&replay_turn(&Direct(flow), request)?));
        past_events.extend(new_events);
    }
    Ok(lines.join(" | "))
}

fn activity(s: &mut Scopes<'_, '_>) -> Result<Task> {
    s.start_activity(&s.root(), "unused", &ActivityCall::default())
}
fn minute(s: &mut Scopes<'_, '_>) -> Result<Task> {
    s.timer(&s.root(), Duration::from_secs(60))
}
fn next(s: &mut Scopes<'_, '_>) -> Result<Value> {
    s.activity(&s.root(), "unused", Value::Null)
}
fn first(s: &mut Scopes<'_, '_>, tasks: &[Task]) -> Result<Value> {
    let index = s.when_any(tasks)?;
    s.wait(&tasks[index])
}
fn observed(s: &mut Scopes<'_, '_>, task: &Task) -> Result<Value> {
    match s.wait(task) {
        Err(error) if error.is::<Canceled>() => Ok(json!("canceled")),
        Err(error) if error.is::<DurableError>() => Ok(json!("caught")),
        outcome => outcome,
    }
}
fn winner(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    first(s, &tasks)
}
fn timer_loser(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, minute(s)?];
    first(s, &tasks)
}
fn following(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    Ok(json!([first(s, &tasks)?, next(s)?]))
}
fn scheduling(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    let won = first(s, &tasks)?;
    let third = activity(s)?;
    let _ = minute(s)?;
    s.send(&s.root(), "peer", "go", &7)?;
    // The result is already in this history, but behind the replay position.
    let before = s.is_completed(&tasks[1])?;
    let third = s.wait(&third)?;
    Ok(json!([won, before, third, s.is_completed(&tasks[1])?]))
}
fn later(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    Ok(json!([
        first(s, &tasks)?,
        next(s)?,
        observed(s, &tasks[1])?
    ]))
}
fn timer_later(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, minute(s)?];
    Ok(json!([
        first(s, &tasks)?,
        next(s)?,
        observed(s, &tasks[1])?
    ]))
}
fn order(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?, activity(s)?];
    Ok(json!([
        first(s, &tasks)?,
        next(s)?,
        s.when_any(&tasks[1..])?
    ]))
}
fn event_loser(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?, s.listen(&s.root(), "go")?];
    let (won, next) = (first(s, &tasks)?, next(s)?);
    let second = s.when_any(&tasks[1..])?;
    Ok(json!([won, next, second, s.wait(&tasks[2])?]))
}
fn child(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    let won = first(s, &tasks)?;
    s.sub_orchestration(&s.root(), "child")?;
    Ok(won)
}
fn canceled_loser(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let scope = s.child(&s.root())?;
    let tasks = [
        activity(s)?,
        s.start_activity(&scope, "unused", &ActivityCall::default())?,
        s.timer(&scope, Duration::from_secs(60))?,
    ];
    let won = first(s, &tasks)?;
    s.cancel(&scope)?;
    Ok(json!([
        won,
        observed(s, &tasks[1])?,
        next(s)?,
        observed(s, &tasks[1])?,
        observed(s, &tasks[2])?
    ]))
}
fn join(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let tasks = [activity(s)?, activity(s)?];
    let last = s.wait(&tasks[1])?;
    Ok(json!([s.wait(&tasks[0])?, last, next(s)?]))
}
// Only a failed activity loses its schedule in a rewind.
fn mixed(ctx: &mut Context<'_>) -> Result<Value> {
    let s = &mut Scopes::new(ctx)?;
    let failed = activity(s)?;
    let timer = minute(s)?;
    // Go sends an empty text for a nil payload.
    s.send(&s.root(), "peer", "go", &())?;
    let kept = activity(s)?;
    let kept = s.wait(&kept)?;
    s.wait(&timer)?;
    Ok(json!([kept, s.wait(&failed)?]))
}
fn rollover(ctx: &mut Context<'_>) -> Result<Value> {
    winner(ctx)?;
    ctx.continue_as_new(ContinueAsNew {
        input: Some(json!("next")),
        keep_events: true,
        ..Default::default()
    })?;
    Ok(Value::Null)
}
// The race owns its scopes. Direct calls and a second set of scopes follow it.
fn dropped(ctx: &mut Context<'_>) -> Result<Value> {
    let won = winner(ctx)?;
    let once = Retry {
        attempts: 1,
        delay: Duration::ZERO,
    };
    let third = ctx.activity("unused", Value::Null, once)?;
    let s = &mut Scopes::new(ctx)?;
    let task = activity(s)?;
    Ok(json!([won, third, s.wait(&task)?]))
}

#[test]
fn losers_settle_in_history_order_wherever_they_arrive() -> Result<()> {
    let pair = || sched([0, 1]);
    let timed = || [sched([0]), vec![created(1, 60)]].concat();
    let pause = || record(-1, Event::ExecutionSuspended(Default::default()));
    let resume = || record(-1, Event::ExecutionResumed(Default::default()));
    let kid = record(
        2,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            name: "child".into(),
            instance_id: "instance:0002".into(),
            ..Default::default()
        }),
    );
    let kid_done = record(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 2,
            result: None,
        }),
    );
    let sent = record(
        4,
        Event::EventSent(EventSentEvent {
            instance_id: "peer".into(),
            name: "go".into(),
            input: Some("7".into()),
        }),
    );
    let stop = record(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(r#""stopped""#.into()),
            ..Default::default()
        }),
    );
    let rewound = || record(-1, Event::ExecutionRewound(Default::default()));
    let marker = || record(-1, Event::GenericEvent(Default::default()));
    let notice = record(
        2,
        Event::EventSent(EventSentEvent {
            instance_id: "peer".into(),
            name: "go".into(),
            input: Some(String::new()),
        }),
    );
    let won = || work(pair(), 1, [done(0)]);
    let both = || work(pair(), 1, [done(0), done(1)]);
    let cases: Vec<(&str, Flow, Vec<Vec<HistoryEvent>>, &str)> = vec![
        (
            "same_turn",
            winner,
            vec![both()],
            "0 task; 1 task | 2 completed 10",
        ),
        (
            "second_wins",
            winner,
            vec![work(pair(), 1, [done(1), done(0)])],
            "0 task; 1 task | 2 completed 11",
        ),
        (
            "late_failure",
            winner,
            vec![work(pair(), 1, [done(0), failed(1)])],
            "0 task; 1 task | 2 completed 10",
        ),
        (
            "late_timer",
            timer_loser,
            vec![work(timed(), 60, [done(0), fired(1, 60)])],
            "0 task; 1 timer@60 | 2 completed 10",
        ),
        (
            "late_activity",
            timer_loser,
            vec![work(timed(), 60, [fired(1, 60), done(0)])],
            "0 task; 1 timer@60 | 2 completed null",
        ),
        (
            "before_schedule",
            following,
            vec![both(), work(sched([2]), 2, [done(2)])],
            "0 task; 1 task | 2 task | 3 completed [10,12]",
        ),
        (
            "during_activity",
            following,
            vec![
                won(),
                work(sched([2]), 2, [done(1)]),
                work([], 3, [done(2)]),
            ],
            "0 task; 1 task | 2 task | - | 3 completed [10,12]",
        ),
        (
            "failure_during_activity",
            following,
            vec![won(), work(sched([2]), 2, [failed(1), done(2)])],
            "0 task; 1 task | 2 task | 3 completed [10,12]",
        ),
        (
            "scheduling",
            scheduling,
            vec![
                both(),
                work(
                    [sched([2]), vec![created(3, 61), sent]].concat(),
                    2,
                    [done(2)],
                ),
            ],
            "0 task; 1 task | 2 task; 3 timer@61; 4 send | 5 completed [10,false,12,true]",
        ),
        (
            "awaited_same_turn",
            later,
            vec![both(), work(sched([2]), 2, [done(2)])],
            "0 task; 1 task | 2 task | 3 completed [10,12,11]",
        ),
        (
            "awaited",
            later,
            vec![
                won(),
                work(sched([2]), 2, [done(1)]),
                work([], 3, [done(2)]),
            ],
            "0 task; 1 task | 2 task | - | 3 completed [10,12,11]",
        ),
        (
            "awaited_failure",
            later,
            vec![won(), work(sched([2]), 2, [failed(1), done(2)])],
            r#"0 task; 1 task | 2 task | 3 completed [10,12,"caught"]"#,
        ),
        (
            "awaited_pending",
            later,
            vec![
                won(),
                work(sched([2]), 2, [done(2)]),
                work([], 3, [done(1)]),
            ],
            "0 task; 1 task | 2 task | - | 3 completed [10,12,11]",
        ),
        (
            "awaited_timer",
            timer_later,
            vec![
                work(timed(), 1, [done(0)]),
                work(sched([2]), 60, [fired(1, 60), done(2)]),
            ],
            "0 task; 1 timer@60 | 2 task | 3 completed [10,12,null]",
        ),
        (
            "completion_order",
            order,
            vec![
                work(sched([0, 1, 2]), 1, [done(0)]),
                work(sched([3]), 2, [done(2), done(1)]),
                work([], 3, [done(3)]),
            ],
            "0 task; 1 task; 2 task | 3 task | - | 4 completed [10,13,1]",
        ),
        (
            "completion_order_early",
            order,
            vec![
                work(sched([0, 1, 2]), 1, [done(0), done(2), done(1)]),
                work(sched([3]), 2, [done(3)]),
            ],
            "0 task; 1 task; 2 task | 3 task | 4 completed [10,13,1]",
        ),
        (
            "event_first",
            event_loser,
            vec![
                won(),
                work(sched([2]), 2, [raised("GO", "9"), done(1), done(2)]),
            ],
            "0 task; 1 task | 2 task | 3 completed [10,12,1,9]",
        ),
        (
            "event_second",
            event_loser,
            vec![
                work(pair(), 1, [done(0), done(1), raised("go", "9")]),
                work(sched([2]), 2, [done(2)]),
            ],
            "0 task; 1 task | 2 task | 3 completed [10,12,0,9]",
        ),
        (
            "during_child",
            child,
            vec![won(), work([kid], 2, [done(1), kid_done])],
            "0 task; 1 task | 2 child | 3 completed 10",
        ),
        (
            "canceled",
            canceled_loser,
            vec![
                work([pair(), vec![created(2, 60)]].concat(), 1, [done(0)]),
                work(sched([3]), 60, [done(1), fired(2, 60), done(3)]),
            ],
            r#"0 task; 1 task; 2 timer@60 | 3 task | 4 completed [10,"canceled",13,"canceled","canceled"]"#,
        ),
        (
            "rollover",
            rollover,
            vec![work(pair(), 1, [done(0), raised("x", "7"), done(1)])],
            r#"0 task; 1 task | 2 continued_as_new "next" carry=1"#,
        ),
        (
            "terminated",
            following,
            vec![work(pair(), 1, [done(0), done(1), stop])],
            r#"0 task; 1 task | 2 task; 3 terminated "stopped""#,
        ),
        (
            "suspended",
            later,
            vec![
                won(),
                work(sched([2]), 2, [pause(), done(1)]),
                work([], 3, [resume(), done(2)]),
            ],
            "0 task; 1 task | 2 task | - | 3 completed [10,12,11]",
        ),
        (
            "suspended_winner",
            later,
            vec![
                work(pair(), 1, [pause(), done(0), done(1)]),
                work([], 2, [resume()]),
                work(sched([2]), 3, [done(2)]),
            ],
            "0 task; 1 task | - | 2 task | 3 completed [10,12,11]",
        ),
        (
            "rewound_first",
            join,
            vec![
                work(sched([1]), 1, [done(1), rewound()]),
                work(sched([0]), 2, [done(0)]),
                work(sched([2]), 3, [done(2)]),
            ],
            "0 task; 1 task | 0 task | 2 task | 3 completed [10,11,12]",
        ),
        (
            "rewound_second",
            join,
            vec![
                work(sched([0]), 1, [done(0), rewound()]),
                work(sched([1]), 2, [done(1)]),
                work(sched([2]), 3, [done(2)]),
            ],
            "0 task; 1 task | 1 task | 2 task | 3 completed [10,11,12]",
        ),
        (
            "rewound_mixed",
            mixed,
            vec![
                work(
                    [vec![created(1, 60), notice], sched([3])].concat(),
                    60,
                    [fired(1, 60), done(3), rewound()],
                ),
                work(sched([0]), 61, [done(0)]),
            ],
            "0 task; 1 timer@60; 2 send; 3 task | 0 task | 4 completed [13,10]",
        ),
        (
            "marker",
            join,
            vec![
                work(
                    [vec![marker()], pair()].concat(),
                    1,
                    [marker(), done(0), done(1)],
                ),
                work(
                    [vec![marker()], sched([2])].concat(),
                    2,
                    [marker(), done(2)],
                ),
            ],
            "0 task; 1 task | 2 task | 3 completed [10,11,12]",
        ),
        // The Go equivalent has one context, so this row has no oracle line.
        (
            "dropped",
            dropped,
            vec![
                won(),
                work(sched([2]), 2, [done(2)]),
                work(sched([3]), 3, [done(1), done(3)]),
            ],
            "0 task; 1 task | 2 task | 3 task | 4 completed [10,12,13]",
        ),
        (
            "dropped_early",
            dropped,
            vec![
                both(),
                work(sched([2]), 2, [done(2)]),
                work(sched([3]), 3, [done(3)]),
            ],
            "0 task; 1 task | 2 task | 3 task | 4 completed [10,12,13]",
        ),
    ];
    let mut wrong = Vec::new();
    for (case, flow, turns, expected) in cases {
        let actual = replays(flow, turns).unwrap_or_else(|error| format!("error: {error:#}"));
        if actual != expected {
            wrong.push(format!("{case}: {actual}\n  expected {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

// Go also fails the first two histories. It accepts an unknown task, a duplicate
// and a wrong result kind, where Rust keeps its stricter identity checks.
#[test]
fn a_scoped_race_does_not_excuse_changed_history() {
    let mut renamed = sched([2]);
    if let Some(Event::TaskScheduled(event)) = &mut renamed[0].event_type {
        event.name = "other".into();
    }
    for (case, late) in [
        ("changed schedule", [vec![done(1)], renamed].concat()),
        ("extra schedule", [vec![done(1)], sched([5])].concat()),
        ("unknown task", vec![done(9)]),
        ("duplicate", vec![done(0)]),
        ("duplicate loser", vec![done(1), done(1)]),
        ("wrong kind", vec![fired(1, 60)]),
    ] {
        for flow in [winner as Flow, following, later, dropped] {
            let new = work(sched([0, 1]), 1, [vec![done(0)], late.clone()].concat());
            assert!(replays(flow, vec![new]).is_err(), "{case}");
        }
    }
}

// A worker may fail an instance only when the code cannot have written its
// history. Every doubtful history must stay an ordinary error: a duplicate,
// unknown or misplaced result, data that Go does not compare, an unreadable
// record, and any history that a rewind has rewritten.
#[test]
fn only_a_changed_schedule_is_a_deterministic_mismatch() {
    let other = || named(2, "other", None);
    let past = |late: Vec<HistoryEvent>| [vec![done(0), done(1)], late].concat();
    let rewound = record(-1, Event::ExecutionRewound(Default::default()));
    let marker = record(-1, Event::GenericEvent(Default::default()));
    let cases: Vec<(&str, Flow, Vec<HistoryEvent>, bool)> = vec![
        ("renamed activity", following, past(vec![other()]), true),
        (
            "timer for activity",
            following,
            past(vec![created(2, 60)]),
            true,
        ),
        ("later action", following, past(sched([3])), true),
        ("schedule after the end", winner, past(vec![other()]), true),
        ("repeated schedule", following, past(sched([1])), true),
        ("unknown result", winner, vec![done(0), done(9)], false),
        ("duplicate result", following, past(vec![done(0)]), false),
        ("wrong kind", winner, vec![done(0), fired(1, 60)], false),
        ("early result", following, past(vec![done(2)]), false),
        (
            "unreadable record",
            following,
            past(vec![other(), HistoryEvent::default()]),
            false,
        ),
        ("rewound", following, past(vec![other(), rewound]), false),
        ("marked", following, past(vec![other(), marker]), false),
    ];
    for (case, flow, late, certain) in cases {
        let error = replays(flow, vec![work(sched([0, 1]), 1, late)]).unwrap_err();
        assert_eq!(
            error.is::<DeterministicMismatch>(),
            certain,
            "{case}: {error}"
        );
    }
}

fn named(id: i32, name: &str, input: Option<&str>) -> HistoryEvent {
    let event = TaskScheduledEvent {
        name: name.into(),
        input: input.map(str::to_owned),
        ..Default::default()
    };
    record(id, Event::TaskScheduled(event))
}
fn kid(id: i32, name: &str, instance: &str) -> HistoryEvent {
    let event = SubOrchestrationInstanceCreatedEvent {
        name: name.into(),
        instance_id: instance.into(),
        input: Some("[ 1 ]".into()),
        ..Default::default()
    };
    record(id, Event::SubOrchestrationInstanceCreated(event))
}
fn kid_done(id: i32) -> HistoryEvent {
    let event = SubOrchestrationInstanceCompletedEvent {
        task_scheduled_id: id,
        result: Some((10 + id).to_string()),
    };
    record(-1, Event::SubOrchestrationInstanceCompleted(event))
}
fn drifted(ctx: &mut Context<'_>) -> Result<Value> {
    let once = RetryPolicy {
        max_attempts: 1,
        initial_retry_interval_ns: 1,
        ..Default::default()
    };
    let first = ctx.call_with_retry(
        "unused",
        Some(json!({"a": 1})),
        &RetryOptions::activity(&once)?,
    )?;
    let child = ctx.call_with_retry(
        "child",
        Some(json!([1])),
        &RetryOptions::sub_orchestration(&once)?,
    )?;
    ctx.timer(Duration::from_secs(60))?;
    Ok(json!([first, child]))
}

// Go matches a schedule by ID, kind, name and version. A history of another SDK
// can differ in JSON text, child ID or computed deadline and must still finish.
#[test]
fn only_the_kind_and_name_of_a_go_schedule_must_match() -> Result<()> {
    let task = || work([named(0, "unused", Some(r#"{ "a" : 2 }"#))], 1, [done(0)]);
    let child = || work([kid(1, "child", "elsewhere")], 2, [kid_done(1)]);
    // The service fired this timer at another time than the replay computes.
    let timer = || work([created(2, 30)], 30, [fired(2, 30)]);
    let lines = replays(drifted, vec![task(), child(), timer()]);
    assert_eq!(
        lines.unwrap_or_else(|error| error.to_string()),
        "0 task | 1 child | 2 timer@62 | 3 completed [10,11]"
    );
    for (case, turns) in [
        ("activity name", vec![vec![named(0, "other", None)]]),
        ("activity kind", vec![vec![kid(0, "unused", "")]]),
        ("child name", vec![task(), vec![kid(1, "other", "")]]),
        ("child kind", vec![task(), vec![named(1, "child", None)]]),
        ("timer kind", vec![task(), child(), sched([2])]),
    ] {
        let error = replays(drifted, turns).unwrap_err();
        assert!(error.is::<DeterministicMismatch>(), "{case}: {error}");
    }
    Ok(())
}

fn long(ctx: &mut Context<'_>) -> Result<Value> {
    ctx.timer(Duration::from_secs(5 * DAY as u64))?;
    Ok(json!(1))
}
fn long_wait(ctx: &mut Context<'_>) -> Result<Value> {
    let won = ctx.wait_any_event(&["go"], Duration::from_secs(5 * DAY as u64))?;
    Ok(json!(won.is_none()))
}
fn long_retry(ctx: &mut Context<'_>) -> Result<Value> {
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_retry_interval_ns: 5 * DAY * 1_000_000_000,
        ..Default::default()
    };
    ctx.call_with_retry("unused", None, &RetryOptions::activity(&policy)?)
}

// Go recomputes the logical deadline and never reads the recorded one. A part of
// a long delay ends it only at that deadline, or if the code made it the last.
// The transcripts come from the pinned Go executor.
#[test]
fn long_go_delays_follow_the_clock_and_the_recorded_firing() {
    let undated = || {
        let mut event = fired(0, 0);
        if let Some(Event::TimerFired(timer)) = &mut event.event_type {
            timer.fire_at = None;
        }
        event
    };
    let two_parts = || {
        vec![
            work([created(0, 2 * DAY)], 2 * DAY, [fired(0, 2 * DAY)]),
            work([created(1, 5 * DAY)], 5 * DAY, [fired(1, 5 * DAY)]),
        ]
    };
    let cases: Vec<(&str, Flow, Vec<Vec<HistoryEvent>>, &str)> = vec![
        (
            "shorter part",
            long,
            two_parts(),
            "0 timer@259200 | 1 timer@432000 | 2 completed 1",
        ),
        (
            "last part fires early",
            long,
            vec![
                work([created(0, 3 * DAY)], 3 * DAY, [fired(0, 3 * DAY)]),
                work([created(1, 4 * DAY)], 4 * DAY, [fired(1, 4 * DAY)]),
            ],
            "0 timer@259200 | 1 timer@432000 | 2 completed 1",
        ),
        (
            "one part",
            long,
            vec![work([created(0, 5 * DAY)], 5 * DAY, [fired(0, 5 * DAY)])],
            "0 timer@259200 | 1 completed 1",
        ),
        (
            "no firing time",
            long,
            vec![work([created(0, 3 * DAY)], 3 * DAY, [undated()])],
            "0 timer@259200 | 1 timer@432000",
        ),
        (
            "event wait",
            long_wait,
            two_parts(),
            "0 timer@259200 | 1 timer@432000 | 2 completed true",
        ),
        (
            "retry",
            long_retry,
            vec![
                work(sched([0]), 1, [failed(0)]),
                work([created(1, 2 * DAY)], 2 * DAY, [fired(1, 2 * DAY)]),
                work([created(2, 5 * DAY)], 5 * DAY, [fired(2, 5 * DAY)]),
                work(
                    [created(3, 5 * DAY + 1)],
                    5 * DAY + 1,
                    [fired(3, 5 * DAY + 1)],
                ),
                work(sched([4]), 5 * DAY + 2, [done(4)]),
            ],
            "0 task | 1 timer@259201 | 2 timer@432000 | 3 timer@432001 | 4 task | 5 completed 14",
        ),
    ];
    let mut wrong = vec![];
    for (case, flow, turns, expected) in cases {
        let actual = replays(flow, turns).unwrap_or_else(|error| error.to_string());
        if actual != expected {
            wrong.push(format!("{case}: {actual}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
