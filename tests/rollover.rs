//! Sequential ContinueAsNew turns with generated history and completion messages.

use anyhow::{Result, bail};
use durabletask::{
    Context, Workflow, replay_turn,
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
    protocol: Protocol,
    turn: OrchestratorRequest,
    workflow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    let flow = Flow(workflow);
    if protocol == Protocol::Go {
        replay_turn(&flow, turn)
    } else {
        protocol.replay_turn(&flow, turn)
    }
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

fn keep(input: Option<Value>) -> ContinueAsNew {
    ContinueAsNew {
        input,
        keep_events: true,
        ..Default::default()
    }
}

#[test]
fn go_rollover_preserves_user_and_context_tags_and_migrates_version() -> Result<()> {
    let mut events = start(None);
    let Some(Event::ExecutionStarted(begin)) = events[1].event_type.as_mut() else {
        unreachable!()
    };
    begin.tags = [
        ("tenant".into(), "north".into()),
        (
            "__durabletask.context.field.correlation_id".into(),
            "42".into(),
        ),
        (
            "__durabletask.context.orchestration_version".into(),
            "obsolete".into(),
        ),
    ]
    .into();
    let response = run(Protocol::Go, request(vec![], events), |ctx, _| {
        ctx.set_status(json!("rotating"));
        ctx.continue_as_new(ContinueAsNew {
            input: Some(json!("next")),
            new_version: Some("v2".into()),
            ..Default::default()
        })?;
        Ok(json!("ignored"))
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(response.actions[0].id, 0);
    assert_eq!(response.custom_status.as_deref(), Some(r#""rotating""#));
    assert_eq!(end.result.as_deref(), Some(r#""next""#));
    assert_eq!(end.new_version.as_deref(), Some("v2"));
    assert_eq!(end.tags["tenant"], "north");
    assert_eq!(end.tags["__durabletask.context.field.correlation_id"], "42");
    assert!(
        !end.tags
            .contains_key("__durabletask.context.orchestration_version")
    );
    assert!(end.failure_details.is_none());
    Ok(())
}

#[test]
fn version_presence_and_raw_event_envelopes_follow_the_selected_protocol() -> Result<()> {
    let mut original = raised("WORK", Some("raw:unparsed"));
    original.event_id = 83;
    for (protocol, supplied, expected) in [
        (Protocol::Go, None, None),
        (Protocol::Go, Some(""), Some("")),
        (Protocol::Go, Some("  \t"), None),
        (Protocol::Go, Some(" v2 "), Some(" v2 ")),
        (Protocol::Python, Some(""), Some("")),
        (Protocol::Python, Some("  \t"), Some("  \t")),
    ] {
        let action = ContinueAsNew {
            input: None,
            keep_events: true,
            new_version: supplied.map(str::to_owned),
        }
        .into_action(
            7,
            protocol,
            &Default::default(),
            [timer(5, 1), original.clone()],
        )?;
        let Some(Action::CompleteOrchestration(end)) = action.orchestrator_action_type else {
            panic!("expected completion")
        };
        assert_eq!(action.id, 7);
        assert_eq!(end.new_version.as_deref(), expected);
        assert_eq!(end.result, None);
        if protocol == Protocol::Go {
            assert_eq!(end.carryover_events, [original.clone()]);
        } else {
            assert_eq!(payloads(&end), [("work", Some("raw:unparsed"))]);
            assert_eq!(end.carryover_events[0].event_id, -1);
            assert_eq!(
                end.carryover_events[0].timestamp,
                Some(Timestamp::default())
            );
        }
    }
    Ok(())
}

#[test]
fn python_timer_rollover_keeps_optional_version_and_three_buffered_events() -> Result<()> {
    for new_version in [None, Some("v2")] {
        for keep_events in [false, true] {
            let mut old = start(Some("1"));
            old.extend([
                raised("my_event", Some("42")),
                raised("my_event", Some("43")),
                raised("my_event", Some("44")),
                timer(1, 86_400),
            ]);
            let response = run(
                Protocol::Python,
                request(old, vec![fired(1, 86_400)]),
                |ctx, input| {
                    ctx.timer(Duration::from_secs(86_400))?;
                    ctx.continue_as_new(ContinueAsNew {
                        input: Some(json!(input.as_i64().unwrap() + 1)),
                        keep_events,
                        new_version: new_version.map(str::to_owned),
                    })?;
                    Ok(Value::Null)
                },
            )?;
            let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
            assert_eq!(end.result.as_deref(), Some("2"));
            assert_eq!(end.new_version.as_deref(), new_version);
            let expected = if keep_events {
                vec![
                    ("my_event", Some("42")),
                    ("my_event", Some("43")),
                    ("my_event", Some("44")),
                ]
            } else {
                vec![]
            };
            assert_eq!(payloads(end), expected);
        }
    }
    Ok(())
}

#[test]
fn python_global_order_is_stable_across_every_batch_split_and_timer_position() -> Result<()> {
    let raised_events = [
        raised("A", Some("1")),
        raised("b", Some("2")),
        raised("a", Some("3")),
    ];
    for timer_first in [true, false] {
        for split in [0, 1, 3] {
            for keep_events in [false, true] {
                let mut old = start(None);
                old.push(timer(1, 1));
                old.extend_from_slice(&raised_events[..split]);
                let mut new = raised_events[split..].to_vec();
                new.insert(if timer_first { 0 } else { new.len() }, fired(1, 1));
                let turn = request(old, new);
                let workflow = |ctx: &mut Context<'_>, _: Value| {
                    ctx.timer(Duration::from_secs(1))?;
                    ctx.continue_as_new(ContinueAsNew {
                        keep_events,
                        ..Default::default()
                    })?;
                    Ok(Value::Null)
                };
                let response = run(Protocol::Python, turn.clone(), workflow)?;
                assert_eq!(run(Protocol::Python, turn, workflow)?, response);
                let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
                assert_eq!(response.actions[0].id, 2);
                let expected = if keep_events {
                    vec![("a", Some("1")), ("b", Some("2")), ("a", Some("3"))]
                } else {
                    vec![]
                };
                assert_eq!(payloads(end), expected);
            }
        }
    }
    Ok(())
}

#[test]
fn go_same_batch_keeps_arrival_order_across_names_and_feeds_the_next_generation() -> Result<()> {
    let mut events = start(None);
    events.extend([raised("second", Some("2")), raised("first", Some("1"))]);
    let response = run(Protocol::Go, request(vec![], events), |ctx, _| {
        ctx.continue_as_new(keep(None))?;
        Ok(Value::Null)
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(payloads(end), [("second", Some("2")), ("first", Some("1"))]);
    let mut next = start(end.result.as_deref());
    next.extend_from_slice(&end.carryover_events);
    let response = run(Protocol::Go, request(vec![], next), |ctx, _| {
        Ok(json!([ctx.wait_event("FIRST")?, ctx.wait_event("second")?]))
    })?;
    let done = completion(&response, OrchestrationStatus::Completed);
    assert_eq!(done.result.as_deref(), Some("[1,2]"));
    assert!(done.carryover_events.is_empty());
    Ok(())
}

#[test]
fn go_intent_still_permits_delivery_and_replacement_until_return() -> Result<()> {
    let mut events = start(None);
    events.extend([raised("work", Some("1")), raised("work", Some("2"))]);
    let response = run(Protocol::Go, request(vec![], events), |ctx, _| {
        ctx.continue_as_new(keep(Some(json!(0))))?;
        let value = ctx.wait_event("work")?;
        ctx.continue_as_new(keep(Some(value)))?;
        Ok(Value::Null)
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(payloads(end), [("work", Some("2"))]);
    assert_eq!(end.result.as_deref(), Some("1"));
    Ok(())
}

#[test]
fn go_failure_discards_requested_rollover_and_its_buffered_events() -> Result<()> {
    let mut events = start(None);
    events.push(raised("other", Some("1")));
    let response = run(Protocol::Go, request(vec![], events), |ctx, _| {
        ctx.continue_as_new(keep(Some(json!(1))))?;
        bail!("orchestrator failed")
    })?;
    let end = completion(&response, OrchestrationStatus::Failed);
    assert_eq!(
        end.failure_details.as_ref().unwrap().error_message,
        "orchestrator failed"
    );
    assert!(end.carryover_events.is_empty());
    assert_eq!(end.result, None);
    Ok(())
}

#[test]
fn python_preserves_the_first_terminal_decision_on_later_failure() -> Result<()> {
    for before_failure in [false, true] {
        let response = run(Protocol::Python, request(vec![], start(None)), |ctx, _| {
            if before_failure {
                ctx.continue_as_new(keep(None))?;
            }
            bail!("orchestrator failed")
        })?;
        let expected = if before_failure {
            OrchestrationStatus::ContinuedAsNew
        } else {
            OrchestrationStatus::Failed
        };
        let end = completion(&response, expected);
        assert!(end.carryover_events.is_empty());
        assert_eq!(end.failure_details.is_some(), !before_failure);
    }
    Ok(())
}

#[test]
fn python_terminal_request_freezes_input_and_prevents_later_consumption() -> Result<()> {
    let mut events = start(None);
    events.extend([raised("event", Some("1")), raised("event", Some("2"))]);
    let response = run(Protocol::Python, request(vec![], events), |ctx, _| {
        ctx.continue_as_new(keep(Some(json!("first"))))?;
        ctx.continue_as_new(ContinueAsNew::default())?;
        ctx.wait_event("event")?;
        panic!("terminal wait resumed")
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(end.result.as_deref(), Some(r#""first""#));
    assert_eq!(payloads(end), [("event", Some("1")), ("event", Some("2"))]);
    Ok(())
}

#[test]
fn selective_fifo_removes_only_delivered_inputs_and_preserves_raw_payloads() -> Result<()> {
    let mut old = start(None);
    old.extend([
        raised("live", Some("0")),
        timer(0, 1),
        raised("A", Some("1")),
        raised("b", Some("2")),
        raised("a", Some("3")),
        raised("C", Some("4")),
        raised("B", Some("5")),
        raised("A", Some("6")),
        fired(0, 1),
        timer(1, 2),
    ]);
    let new = vec![
        raised("c", Some("7")),
        raised("a", Some("8")),
        raised("b", Some("9")),
        fired(1, 2),
        raised("b", None),
        raised("a", Some("null")),
        raised("b", Some(r#""hello\u0020world""#)),
        raised("a", Some(r#"{ "value" : [1, 2] }"#)),
        raised("a", Some(r#"{ "value" : [1, 2] }"#)),
    ];
    let response = run(Protocol::Go, request(old, new), |ctx, _| {
        let live = ctx.wait_event("LIVE")?;
        ctx.timer(Duration::from_secs(1))?;
        let consumed = json!([
            live,
            ctx.wait_event("a")?,
            ctx.wait_event("A")?,
            ctx.wait_event("c")?
        ]);
        ctx.timer(Duration::from_secs(2))?;
        ctx.continue_as_new(keep(Some(consumed)))?;
        Ok(Value::Null)
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(response.actions[0].id, 2);
    assert_eq!(end.result.as_deref(), Some("[0,1,3,4]"));
    assert_eq!(
        payloads(end),
        [
            ("b", Some("2")),
            ("B", Some("5")),
            ("A", Some("6")),
            ("c", Some("7")),
            ("a", Some("8")),
            ("b", Some("9")),
            ("b", None),
            ("a", Some("null")),
            ("b", Some(r#""hello\u0020world""#)),
            ("a", Some(r#"{ "value" : [1, 2] }"#)),
            ("a", Some(r#"{ "value" : [1, 2] }"#)),
        ]
    );
    Ok(())
}

#[test]
fn go_rollover_waits_for_outstanding_sequential_work_and_rejects_drift() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, _: Value| {
        ctx.continue_as_new(keep(None))?;
        ctx.timer(Duration::from_secs(1))?;
        Ok(Value::Null)
    };
    let waiting = run(Protocol::Go, request(vec![], start(None)), flow)?;
    assert!(matches!(
        waiting.actions.as_slice(),
        [OrchestratorAction {
            id: 0,
            orchestrator_action_type: Some(Action::CreateTimer(_))
        }]
    ));
    let mut bad = start(None);
    bad.push(timer(99, 1));
    assert!(run(Protocol::Go, request(bad, vec![]), flow).is_err());
    let mut unread = start(None);
    unread.push(timer(0, 1));
    let error = run(Protocol::Go, request(vec![], unread), |ctx, _| {
        ctx.continue_as_new(keep(None))?;
        Ok(Value::Null)
    })
    .unwrap_err();
    assert!(error.to_string().contains("unconsumed history"));
    Ok(())
}

#[test]
fn go_repeated_requests_preserve_options_and_distinguish_null_from_no_input() -> Result<()> {
    let mut events = start(None);
    events.push(raised("later", None));
    let response = run(Protocol::Go, request(vec![], events), |ctx, _| {
        ctx.continue_as_new(ContinueAsNew {
            new_version: Some(String::new()),
            ..keep(Some(json!("old")))
        })?;
        ctx.continue_as_new(ContinueAsNew {
            input: Some(Value::Null),
            ..Default::default()
        })?;
        Ok(Value::Null)
    })?;
    let end = completion(&response, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(end.new_version.as_deref(), Some(""));
    assert_eq!(end.result.as_deref(), Some("null"));
    assert_eq!(payloads(end), [("later", None)]);
    Ok(())
}

// Failure modes: a duplicate suspend can strand the workflow, an unpaired
// resume can release work twice, and termination can lose to a buffered event.
// A timer can steal a signal, a losing timer can break the next wait, or a
// consumed signal can reappear after rollover. Exercise actual replay turns.
fn pause() -> HistoryEvent {
    event(-1, Event::ExecutionSuspended(Default::default()))
}

fn resume() -> HistoryEvent {
    event(-1, Event::ExecutionResumed(Default::default()))
}

fn stop() -> HistoryEvent {
    event(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(r#""stopped""#.into()),
            recurse: true,
        }),
    )
}

#[test]
fn release_needs_only_one_resume_and_no_resume_without_a_hold() -> Result<()> {
    for holds in 0..=3 {
        let mut history = start(None);
        if holds == 0 {
            history.extend([resume(), resume()]);
        } else {
            history.extend(std::iter::repeat_with(pause).take(holds));
        }
        history.push(raised("release", Some(r#""payload""#)));
        let wait = |ctx: &mut Context<'_>, _| ctx.wait_event("release");
        if holds > 0 {
            let held = run(Protocol::Go, request(vec![], history.clone()), wait)?;
            assert!(held.actions.is_empty());
            history.push(resume());
        }
        let done = run(Protocol::Go, request(vec![], history), wait)?;
        assert_eq!(
            completion(&done, OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(r#""payload""#)
        );
    }
    Ok(())
}

#[test]
fn termination_displaces_release_and_discards_rollover_intent() -> Result<()> {
    for mut fresh in [
        vec![pause()],
        vec![pause(), pause()],
        vec![pause(), raised("finish", None)],
        vec![raised("finish", None)],
        vec![raised("other", Some("1"))],
    ] {
        let continuing = fresh.len() == 1
            && matches!(fresh[0].event_type.as_ref(), Some(Event::EventRaised(e)) if e.name=="other");
        fresh.push(stop());
        let response = run(Protocol::Go, request(start(None), fresh), |ctx, _| {
            if continuing {
                ctx.continue_as_new(keep(Some(json!(1))))?;
            }
            ctx.wait_event("finish")?;
            Ok(json!("natural"))
        })?;
        let end = completion(&response, OrchestrationStatus::Terminated);
        assert_eq!(end.result.as_deref(), Some(r#""stopped""#));
        assert!(end.carryover_events.is_empty());
    }
    Ok(())
}

fn commit_timeout(
    flow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<Vec<HistoryEvent>> {
    let mut past = start(None);
    let first = run(Protocol::Go, request(vec![], past.clone()), flow)?;
    let [action] = first.actions.as_slice() else {
        panic!("one durable timer expected")
    };
    let Some(Action::CreateTimer(clock)) = &action.orchestrator_action_type else {
        panic!("not a timer")
    };
    assert_eq!((action.id, clock.fire_at), (0, Some(stamp(3600))));
    past.push(timer(0, 3600));
    Ok(past)
}

#[test]
fn first_delivery_wins_all_signal_timeout_cancel_orders() -> Result<()> {
    let race = |ctx: &mut Context<'_>, _| {
        Ok(
            match ctx.wait_any_event(&["signal", "cancel"], Duration::from_secs(3600))? {
                Some((0, value)) => json!(format!("event:{}", value.as_str().unwrap())),
                Some((1, _)) => json!("canceled"),
                None => json!("timeout"),
                _ => unreachable!(),
            },
        )
    };
    let past = commit_timeout(race)?;
    let events = [
        raised("signal", Some(r#""value""#)),
        fired(0, 3600),
        raised("cancel", None),
    ];
    for (order, result) in [
        ([0, 1, 2], "event:value"),
        ([0, 2, 1], "event:value"),
        ([1, 0, 2], "timeout"),
        ([1, 2, 0], "timeout"),
        ([2, 0, 1], "canceled"),
        ([2, 1, 0], "canceled"),
    ] {
        let fresh = order.map(|i| events[i].clone()).to_vec();
        let answer = run(Protocol::Go, request(past.clone(), fresh), race)?;
        assert_eq!(
            completion(&answer, OrchestrationStatus::Completed).result,
            Some(json!(result).to_string())
        );
    }
    Ok(())
}

#[test]
fn losing_timer_cannot_complete_the_next_wait_or_hide_an_unknown_timer() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, _| {
        let first = ctx.wait_any_event(&["work", "WORK"], Duration::from_secs(3600))?;
        assert_eq!(first, Some((0, json!(1))));
        ctx.wait_event("next")
    };
    let past = commit_timeout(flow)?;
    let value = raised("wOrK", Some("1"));
    let answer = run(
        Protocol::Go,
        request(
            past.clone(),
            vec![value.clone(), fired(0, 3600), raised("next", Some("2"))],
        ),
        flow,
    )?;
    assert_eq!(
        completion(&answer, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some("2")
    );
    for stray in [
        vec![value.clone(), fired(9, 3600)],
        vec![value, fired(0, 3600), fired(0, 3600)],
    ] {
        assert!(run(Protocol::Go, request(past.clone(), stray), flow).is_err());
    }
    Ok(())
}

#[test]
fn timed_selection_carries_only_undelivered_events_in_arrival_order() -> Result<()> {
    let wait = |ctx: &mut Context<'_>, input: Value| {
        if !input.is_null() {
            return ctx.wait_event("work");
        }
        let selected = ctx.wait_any_event(&["work", "work"], Duration::from_secs(3600))?;
        ctx.continue_as_new(keep(Some(selected.map_or(json!(1), |(_, v)| v))))?;
        Ok(Value::Null)
    };
    let past = commit_timeout(wait)?;
    let fire = fired(0, 3600);
    let a = raised("work", Some("1"));
    let b = raised("other", Some("2"));
    let c = raised("WORK", Some("3"));
    let mut held = past.clone();
    held.extend([pause(), fire.clone(), a.clone(), b.clone()]);
    for (history, fresh) in [
        (
            past.clone(),
            vec![
                pause(),
                fire.clone(),
                a.clone(),
                b.clone(),
                resume(),
                c.clone(),
            ],
        ),
        (held, vec![resume(), c.clone()]),
    ] {
        let answer = run(Protocol::Go, request(history, fresh), wait)?;
        let end = completion(&answer, OrchestrationStatus::ContinuedAsNew);
        assert_eq!(end.carryover_events, [a.clone(), b.clone(), c.clone()]);
        assert_eq!(answer.num_events_processed, None);
    }
    let many = vec![
        raised("other", Some("0")),
        fire.clone(),
        a.clone(),
        b,
        c,
        raised("work", Some("4")),
    ];
    let answer = run(Protocol::Go, request(past.clone(), many), wait)?;
    let end = completion(&answer, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(
        payloads(end),
        [
            ("other", Some("0")),
            ("work", Some("1")),
            ("other", Some("2")),
            ("WORK", Some("3")),
            ("work", Some("4"))
        ]
    );
    let second = raised("work", Some("2"));
    let answer = run(
        Protocol::Go,
        request(past, vec![a, second.clone(), fire]),
        wait,
    )?;
    let end = completion(&answer, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(end.result.as_deref(), Some("1"));
    assert_eq!(end.carryover_events, [second]);
    Ok(())
}

#[test]
fn timeout_carries_later_work_to_the_next_generation_only_when_requested() -> Result<()> {
    for keep_events in [true, false] {
        let flow = |ctx: &mut Context<'_>, input: Value| {
            if !input.is_null() {
                return ctx.wait_event("work");
            }
            assert_eq!(
                ctx.wait_any_event(&["work"], Duration::from_secs(3600))?,
                None
            );
            ctx.continue_as_new(ContinueAsNew {
                input: Some(json!(1)),
                keep_events,
                ..Default::default()
            })?;
            Ok(Value::Null)
        };
        let past = commit_timeout(flow)?;
        let value = raised("work", Some("1"));
        let answer = run(
            Protocol::Go,
            request(past, vec![fired(0, 3600), value.clone()]),
            flow,
        )?;
        let end = completion(&answer, OrchestrationStatus::ContinuedAsNew);
        if keep_events {
            assert_eq!(end.carryover_events, [value]);
            let mut next = start(end.result.as_deref());
            next.extend(end.carryover_events.iter().cloned());
            let done = run(Protocol::Go, request(vec![], next), flow)?;
            assert_eq!(
                completion(&done, OrchestrationStatus::Completed)
                    .result
                    .as_deref(),
                Some("1")
            );
        } else {
            assert!(end.carryover_events.is_empty());
        }
    }
    Ok(())
}
