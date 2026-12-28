//! External event delivery across Python executor history boundaries.

use anyhow::{Result, bail};
use durabletask::{
    Context, WaitCancelled, Workflow,
    rollover::{ContinueAsNew, RolloverProtocol as Protocol},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::time::Duration;

const START: i64 = 1_767_225_600; // 2026-01-01T00:00:00Z

struct Flow<F>(F);

impl<F: Fn(&mut Context<'_>, Value) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "eternal";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("rollover does not execute activities")
    }
}

fn stamp(seconds: i64) -> Timestamp {
    Timestamp {
        seconds: START + seconds,
        nanos: 0,
    }
}

fn event(id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(stamp(0)),
        event_type: Some(kind),
    }
}

fn start(input: Option<&str>) -> Vec<HistoryEvent> {
    vec![
        event(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
        event(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "eternal".into(),
                version: Some("v1".into()),
                input: input.map(str::to_owned),
                ..Default::default()
            }),
        ),
    ]
}

fn raised(name: &str, input: Option<&str>) -> HistoryEvent {
    event(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: input.map(str::to_owned),
        }),
    )
}

fn timer(id: i32, seconds: i64) -> HistoryEvent {
    event(
        id,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(stamp(seconds)),
        }),
    )
}

fn fired(id: i32, seconds: i64) -> HistoryEvent {
    event(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: id,
            fire_at: Some(stamp(seconds)),
        }),
    )
}

fn request(past_events: Vec<HistoryEvent>, new_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "eternal-instance".into(),
        past_events,
        new_events,
        ..Default::default()
    }
}

fn run(
    turn: OrchestratorRequest,
    workflow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    let flow = Flow(workflow);
    Protocol::Python.replay_turn(&flow, turn)
}

fn completion(
    response: &OrchestratorResponse,
    expected: OrchestrationStatus,
) -> &CompleteOrchestrationAction {
    let [action] = response.actions.as_slice() else {
        panic!("expected exactly one action")
    };
    let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type else {
        panic!("expected completion")
    };
    assert_eq!(end.orchestration_status, i32::from(expected));
    end
}

fn payloads(end: &CompleteOrchestrationAction) -> Vec<(&str, Option<&str>)> {
    end.carryover_events
        .iter()
        .map(|record| {
            let Some(Event::EventRaised(e)) = &record.event_type else {
                panic!("only external events can cross generations")
            };
            (e.name.as_str(), e.input.as_deref())
        })
        .collect()
}

use OrchestrationStatus::{Completed, ContinuedAsNew, Failed, Terminated};
use std::cell::{Cell, RefCell};

const SECOND: Duration = Duration::from_secs(1);

fn split(mut history: Vec<HistoryEvent>, at: usize) -> OrchestratorRequest {
    let new = history.split_off(at);
    request(history, new)
}

fn rollover(ctx: &mut Context<'_>, keep_events: bool, input: Option<Value>) -> Result<Value> {
    ctx.continue_as_new(ContinueAsNew {
        keep_events,
        input,
        ..Default::default()
    })?;
    Ok(Value::Null)
}

#[test]
fn trailing_events_cannot_complete_waits_after_a_race() -> Result<()> {
    for cancel in [false, true] {
        for event_wins in [false, true] {
            for replay in [false, true] {
                for save in [false, true] {
                    let mut history = start(None);
                    history.push(timer(1, 1));
                    history.push(if event_wins {
                        raised("eVeNt", Some("0"))
                    } else {
                        fired(1, 1)
                    });
                    let raw = [Some("1"), Some("2"), None, Some(r#"{ "value": 3 }"#)];
                    history.extend(raw.map(|v| raised("eVeNt", v)));
                    let observed = RefCell::new(Vec::new());
                    let response = run(split(history, if replay { 5 } else { 3 }), |ctx, _| {
                        let waits = [ctx.register_event("EVENT")?, ctx.register_event("event")?];
                        let winner = ctx.race_event(&waits[0], SECOND)?;
                        assert_eq!(winner, event_wins.then(|| json!(0)));
                        if cancel {
                            for wait in &waits {
                                if !wait.is_complete() {
                                    assert!(wait.cancel());
                                }
                            }
                        }
                        observed.borrow_mut().extend(waits);
                        rollover(ctx, save, None)
                    })?;
                    let end = completion(&response, ContinuedAsNew);
                    assert_eq!(end.result, None);
                    let expected: Vec<_> = raw.into_iter().map(|v| ("event", v)).collect();
                    assert_eq!(payloads(end), if save { expected } else { vec![] });
                    let waits = observed.into_inner();
                    assert_eq!(waits.len(), 2);
                    if event_wins {
                        assert_eq!(waits[0].result()?, json!(0));
                    }
                    for wait in &waits[usize::from(event_wins)..] {
                        assert_eq!(wait.is_cancelled(), cancel);
                        assert_eq!(wait.is_complete(), cancel);
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn trailing_messages_keep_global_order_across_generations() -> Result<()> {
    let expected = [
        ("c", Some("0")),
        ("a", Some("1")),
        ("b", None),
        ("a", Some("null")),
        ("c", Some(r#"{ "value": 2 }"#)),
    ];
    for save in [false, true] {
        for replay in [false, true] {
            let mut history = start(None);
            history.extend([timer(1, 1), raised("C", Some("0")), fired(1, 1)]);
            history.extend(
                expected[1..]
                    .iter()
                    .map(|(name, v)| raised(&name.to_uppercase(), *v)),
            );
            let observed = RefCell::new(Vec::new());
            let flow = |ctx: &mut Context<'_>, input: Value| {
                if input == "next" {
                    let values = expected
                        .iter()
                        .map(|(name, _)| ctx.wait_event(name))
                        .collect::<Result<Vec<_>>>()?;
                    return Ok(Value::Array(values));
                }
                observed
                    .borrow_mut()
                    .extend([ctx.register_event("A")?, ctx.register_event("b")?]);
                ctx.timer(SECOND)?;
                rollover(ctx, save, Some(json!("next")))
            };
            let response = run(split(history, if replay { 6 } else { 4 }), flow)?;
            let end = completion(&response, ContinuedAsNew);
            assert_eq!(observed.borrow().len(), 2);
            assert!(observed.borrow().iter().all(|wait| !wait.is_complete()));
            if save {
                assert_eq!(payloads(end), expected);
                let mut next = start(end.result.as_deref());
                next.extend_from_slice(&end.carryover_events);
                let response = run(request(vec![], next), flow)?;
                let done = completion(&response, Completed);
                assert_eq!(
                    serde_json::from_str::<Value>(done.result.as_deref().unwrap())?,
                    json!([0,1,null,null,{"value":2}])
                );
                assert!(done.carryover_events.is_empty());
            } else {
                assert!(end.carryover_events.is_empty());
            }
        }
    }
    Ok(())
}

#[test]
fn live_waits_consume_messages_even_while_blocked_on_timer() -> Result<()> {
    for save in [false, true] {
        let mut history = start(None);
        history.extend([
            timer(1, 1),
            raised("event", Some("0")),
            raised("event", Some("1")),
            fired(1, 1),
            raised("event", Some("2")),
        ]);
        let observed = RefCell::new(Vec::new());
        let response = run(split(history, 4), |ctx, _| {
            observed
                .borrow_mut()
                .extend([ctx.register_event("event")?, ctx.register_event("event")?]);
            ctx.timer(SECOND)?;
            rollover(ctx, save, None)
        })?;
        let end = completion(&response, ContinuedAsNew);
        let waits = observed.into_inner();
        assert_eq!(waits[0].result()?, json!(0));
        assert_eq!(waits[1].result()?, json!(1));
        assert_eq!(
            payloads(end),
            if save {
                vec![("event", Some("2"))]
            } else {
                vec![]
            }
        );
    }
    Ok(())
}

#[test]
fn continuation_prevents_resume_before_workflow_return() -> Result<()> {
    for save in [false, true] {
        let mut history = start(None);
        history.extend([raised("event", Some("1")), raised("event", Some("2"))]);
        let resumed = Cell::new(false);
        let response = run(request(vec![], history), |ctx, _| {
            let wait = ctx.register_event("event")?;
            rollover(ctx, save, None)?;
            ctx.await_event(&wait)?;
            resumed.set(true);
            Ok(Value::Null)
        })?;
        let end = completion(&response, ContinuedAsNew);
        assert!(!resumed.get());
        assert_eq!(
            payloads(end),
            if save {
                vec![("event", Some("1")), ("event", Some("2"))]
            } else {
                vec![]
            }
        );
    }
    Ok(())
}

#[test]
fn terminal_decisions_leave_abandoned_waits_pending() -> Result<()> {
    for status in [Completed, Failed, Terminated] {
        let mut history = start(None);
        history.push(timer(1, 1));
        history.push(if status == Terminated {
            event(
                -1,
                Event::ExecutionTerminated(ExecutionTerminatedEvent {
                    input: Some(json!("terminated").to_string()),
                    recurse: true,
                }),
            )
        } else {
            fired(1, 1)
        });
        history.extend([raised("event", Some("1")), raised("event", Some("2"))]);
        let observed = RefCell::new(None);
        let resumed = Cell::new(0);
        let response = run(split(history, 3), |ctx, _| {
            let wait = ctx.register_event("event")?;
            observed.replace(Some(wait.clone()));
            assert_eq!(ctx.race_event(&wait, SECOND)?, None);
            resumed.set(resumed.get() + 1);
            if status == Failed {
                bail!("orchestrator failed")
            }
            Ok(json!("done"))
        })?;
        let end = completion(&response, status);
        assert!(end.carryover_events.is_empty());
        let wait = observed.into_inner().unwrap();
        assert!(!wait.is_complete() && !wait.is_cancelled());
        assert_eq!(resumed.get(), i32::from(status != Terminated));
        if status == Failed {
            assert_eq!(
                end.failure_details.as_ref().unwrap().error_message,
                "orchestrator failed"
            );
        } else {
            assert_eq!(
                end.result.as_deref(),
                Some(if status == Terminated {
                    r#""terminated""#
                } else {
                    r#""done""#
                })
            );
        }
    }
    Ok(())
}

#[test]
fn cancelled_wait_leaves_selective_fifo_intact() -> Result<()> {
    for replay in [false, true] {
        let mut history = start(None);
        history.extend([raised("live", Some("0")), timer(1, 1)]);
        history.extend(
            [
                ("A", "1"),
                ("b", "2"),
                ("a", "3"),
                ("C", "4"),
                ("B", "5"),
                ("A", "6"),
            ]
            .map(|(n, v)| raised(n, Some(v))),
        );
        history.extend([
            fired(1, 1),
            timer(2, 2),
            raised("c", Some("7")),
            raised("a", Some("8")),
            raised("b", Some("9")),
            fired(2, 2),
        ]);
        let response = run(split(history, if replay { 12 } else { 0 }), |ctx, _| {
            let live = ctx.wait_event("LIVE")?;
            let cancelled = ctx.register_event("C")?;
            assert!(cancelled.cancel());
            assert!(cancelled.is_cancelled());
            assert!(cancelled.result().unwrap_err().is::<WaitCancelled>());
            ctx.timer(SECOND)?;
            let values = json!([
                live,
                ctx.wait_event("a")?,
                ctx.wait_event("A")?,
                ctx.wait_event("c")?
            ]);
            ctx.timer(Duration::from_secs(2))?;
            rollover(ctx, true, Some(values))
        })?;
        let end = completion(&response, ContinuedAsNew);
        assert_eq!(response.actions[0].id, 3);
        assert_eq!(end.result.as_deref(), Some("[0,1,3,4]"));
        assert_eq!(
            payloads(end),
            [
                ("b", Some("2")),
                ("b", Some("5")),
                ("a", Some("6")),
                ("c", Some("7")),
                ("a", Some("8")),
                ("b", Some("9"))
            ]
        );
    }
    Ok(())
}

#[test]
fn external_wait_suspends_then_receives_live_or_buffered_payload() -> Result<()> {
    for buffered in [false, true] {
        let flow = |ctx: &mut Context<'_>, _: Value| {
            if buffered {
                ctx.timer(Duration::from_secs(86400))?;
            }
            let wait = ctx.register_event("my_event")?;
            ctx.await_event(&wait)
        };
        let mut history = start(None);
        let signal = raised("my_event", Some("42"));
        if buffered {
            history.push(signal.clone());
        }
        let first = run(request(vec![], history.clone()), flow)?;
        let new = if buffered {
            assert_eq!(first.actions.len(), 1);
            assert!(
                matches!(&first.actions[0].orchestrator_action_type,Some(Action::CreateTimer(t)) if t.fire_at == Some(stamp(86400)))
            );
            history.push(timer(1, 86400));
            fired(1, 86400)
        } else {
            assert!(first.actions.is_empty());
            signal
        };
        let result = run(request(history, vec![new]), flow)?;
        assert_eq!(completion(&result, Completed).result.as_deref(), Some("42"));
    }
    Ok(())
}

#[test]
fn approval_cancels_the_remaining_timeout_even_if_a_chunk_fires() -> Result<()> {
    for (delay, chunk) in [(3600, 3600), (10 * 86400, 3 * 86400)] {
        let flow = |ctx: &mut Context<'_>, _: Value| {
            let approval = ctx.register_event("approval")?;
            match ctx.race_event(&approval, Duration::from_secs(delay))? {
                Some(value) => {
                    assert_eq!(value, json!(true));
                    Ok(json!("approved"))
                }
                None => Ok(json!("timed out")),
            }
        };
        let mut past = start(None);
        let first = run(request(vec![], past.clone()), flow)?;
        assert_eq!(first.actions.len(), 1);
        assert_eq!(first.actions[0].id, 1);
        assert!(
            matches!(&first.actions[0].orchestrator_action_type,Some(Action::CreateTimer(t)) if t.fire_at==Some(stamp(chunk)))
        );
        past.push(timer(1, chunk));
        let mut new = vec![raised("approval", Some("true"))];
        if delay > 3600 {
            new.push(fired(1, chunk));
        }
        let result = run(request(past, new), flow)?;
        assert_eq!(
            completion(&result, Completed).result.as_deref(),
            Some(r#""approved""#)
        );
    }
    Ok(())
}

#[test]
fn first_turn_approval_skips_uncommitted_timer_and_leaves_later_events_alone() -> Result<()> {
    for registered in [true, false] {
        let mut history = start(Some(""));
        history.extend([raised("approval", Some("")), raised("later", Some("4"))]);
        let response = run(request(vec![], history), |ctx, input| {
            assert_eq!(input, Value::Null);
            let wait = ctx.register_event("later")?;
            if registered {
                let approval = ctx.register_event("approval")?;
                assert_eq!(ctx.race_event(&approval, SECOND)?, Some(Value::Null));
            } else {
                assert_eq!(
                    ctx.wait_any_event(&["approval"], SECOND)?,
                    Some((0, Value::Null))
                );
            }
            assert!(!wait.is_complete());
            rollover(ctx, true, None)
        })?;
        assert_eq!(response.actions[0].id, 2);
        assert_eq!(
            payloads(completion(&response, ContinuedAsNew)),
            [("later", Some("4"))]
        );
    }
    Ok(())
}

#[test]
fn long_timers_advance_from_each_firing_without_a_new_clock_event() -> Result<()> {
    const DAY: i64 = 86400;
    for race in [false, true] {
        let flow = |ctx: &mut Context<'_>, _: Value| {
            let ten_days = Duration::from_secs(864000);
            if race {
                let approval = ctx.register_event("approval")?;
                assert_eq!(ctx.race_event(&approval, ten_days)?, None);
            } else {
                ctx.timer(ten_days)?;
            }
            Ok(json!("done"))
        };
        let mut history = start(None);
        for (id, day) in [(1, 3), (2, 6), (3, 9), (4, 10)] {
            let result = run(
                split(history.clone(), if id == 1 { 0 } else { history.len() - 1 }),
                flow,
            )?;
            let [action] = result.actions.as_slice() else {
                panic!("expected a single timer")
            };
            assert_eq!(action.id, id);
            assert!(
                matches!(&action.orchestrator_action_type, Some(Action::CreateTimer(timer)) if timer.fire_at == Some(stamp(day * DAY)))
            );
            history.extend([timer(id, day * DAY), fired(id, day * DAY)]);
        }
        let at = history.len() - 1;
        let result = run(split(history, at), flow)?;
        assert_eq!(
            completion(&result, Completed).result.as_deref(),
            Some(r#""done""#)
        );
    }
    Ok(())
}
