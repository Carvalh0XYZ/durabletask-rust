// durabletask-go/task/{history,timer,continue_as_new_events}_test.go
use anyhow::{Result, bail};
use durabletask::{
    Context, Workflow,
    rollover::ContinueAsNew,
    turn_history::{HistoryLimitExceeded, Limits, Outcome, Turn, unprocessed_events},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{cell::Cell, error::Error, time::Duration};

struct Flow<F>(F);

impl<F: Fn(&mut Context<'_>, Value) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "history";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

fn run(turn: Turn<'_>, f: impl Fn(&mut Context<'_>, Value) -> Result<Value>) -> Result<Outcome> {
    turn.replay(&Flow(f))
}

fn clock(seconds: i64) -> Timestamp {
    Timestamp {
        seconds: 1_700_000_000 + seconds,
        nanos: 0,
    }
}

fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(clock(0)),
        event_type: Some(event),
    }
}

fn marker(seconds: i64) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(clock(seconds)),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}

fn start() -> Vec<HistoryEvent> {
    vec![
        marker(0),
        record(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "history".into(),
                version: Some("v1".into()),
                input: Some("7".into()),
                ..Default::default()
            }),
        ),
    ]
}

fn raised(name: &str, raw: &str) -> HistoryEvent {
    record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: Some(raw.into()),
        }),
    )
}

fn request(past_events: Vec<HistoryEvent>, new_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        past_events,
        new_events,
        ..Default::default()
    }
}

fn limits(history: usize, turn: usize) -> Limits {
    Limits {
        max_history_events: history,
        max_events_per_turn: turn,
    }
}

fn wait(ctx: &mut Context<'_>, _: Value) -> Result<Value> {
    ctx.wait_event("never")
}

fn completion(outcome: &Outcome, status: OrchestrationStatus) -> &CompleteOrchestrationAction {
    let Some(Action::CompleteOrchestration(end)) = &outcome
        .response
        .actions
        .last()
        .unwrap()
        .orchestrator_action_type
    else {
        panic!("missing terminal decision {:?}", outcome.response);
    };
    assert_eq!(end.orchestration_status, status as i32, "{end:?}");
    assert_eq!(outcome.response.num_events_processed, None);
    end
}

fn limit_failure(outcome: &Outcome) {
    let end = completion(outcome, OrchestrationStatus::Failed);
    let failure = end.failure_details.as_ref().unwrap();
    assert_eq!(failure.error_type, "HistoryLimitExceeded");
    assert!(failure.is_non_retriable);
    assert!(end.carryover_events.is_empty());
    let error = outcome.limit_error.as_ref().unwrap();
    assert!(error.source().unwrap().is::<HistoryLimitExceeded>());
    assert_eq!(failure.error_message, error.to_string());
}

#[test]
fn default_and_handler_failures_are_non_retryable() -> Result<()> {
    let turn = || Turn::new(request(vec![], start()), limits(1, 0));
    limit_failure(&run(turn(), wait)?);
    let failed = run(turn().on_limit(&|_| bail!("checkpoint failed")), wait)?;
    limit_failure(&failed);
    assert!(
        failed
            .limit_error
            .unwrap()
            .to_string()
            .contains("checkpoint failed")
    );
    let panicked = run(turn().on_limit(&|_| panic!("checkpoint panic")), wait)?;
    limit_failure(&panicked);
    Ok(())
}

#[test]
fn checkpoint_keeps_only_unconsumed_envelopes_in_order() -> Result<()> {
    let mut events = start();
    let payloads = vec![raised("first", "1"), raised("second", "2")];
    events.extend(payloads.clone());
    events.push(marker(1));
    let calls = Cell::new(0);
    let outcome = run(
        Turn::new(request(vec![], events), limits(4, 0)).on_limit(&|info| {
            calls.set(calls.get() + 1);
            assert_eq!(info.instance_id, "instance");
            assert_eq!((info.name, info.version), ("history", "v1"));
            assert_eq!(info.usage.history_length, 5);
            assert_eq!(info.unprocessed_event_count, 2);
            let input: i32 = serde_json::from_str(info.serialized_input.unwrap())?;
            Ok(Some(json!(input + 1)))
        }),
        wait,
    )?;
    assert_eq!(calls.get(), 1);
    let end = completion(&outcome, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(end.result.as_deref(), Some("8"));
    assert_eq!(end.carryover_events, payloads);

    let mut new = vec![raised("consumed", "0")];
    new.extend(payloads.clone());
    let outcome = run(
        Turn::new(request(start(), new), limits(4, 2)).on_limit(&|info| {
            assert_eq!(info.unprocessed_event_count, 2);
            Ok(Some(json!("next")))
        }),
        |ctx, _| {
            ctx.wait_event("consumed")?;
            ctx.wait_event("never")
        },
    )?;
    assert_eq!(
        completion(&outcome, OrchestrationStatus::ContinuedAsNew).carryover_events,
        payloads
    );
    Ok(())
}

#[test]
fn impossible_checkpoint_fails_after_handler() -> Result<()> {
    let mut events = start();
    events.extend([raised("one", "1"), raised("two", "2")]);
    let called = Cell::new(false);
    let outcome = run(
        Turn::new(request(vec![], events), limits(3, 0)).on_limit(&|info| {
            assert_eq!(info.unprocessed_event_count, 2);
            called.set(true);
            Ok(Some(json!("checkpoint")))
        }),
        wait,
    )?;
    assert!(called.get());
    limit_failure(&outcome);
    Ok(())
}

#[test]
fn workflow_can_checkpoint_before_policy() -> Result<()> {
    let turn = Turn::new(request(vec![], start()), limits(1, 0));
    let usage = turn.usage();
    let outcome = run(turn, |ctx, _| {
        assert_eq!(usage.history_length, 2);
        if usage.history_limit_exceeded() {
            ctx.continue_as_new(ContinueAsNew {
                input: Some(json!("checkpoint")),
                keep_events: true,
                ..Default::default()
            })?;
        }
        Ok(Value::Null)
    })?;
    assert_eq!(
        completion(&outcome, OrchestrationStatus::ContinuedAsNew)
            .result
            .as_deref(),
        Some(r#""checkpoint""#)
    );
    Ok(())
}

#[test]
fn partial_service_count_excludes_controls() -> Result<()> {
    let mut events = start();
    events.extend([
        record(
            -1,
            Event::ExecutionSuspended(ExecutionSuspendedEvent::default()),
        ),
        record(
            -1,
            Event::ExecutionResumed(ExecutionResumedEvent::default()),
        ),
        record(-1, Event::GenericEvent(GenericEvent::default())),
        raised("first", "1"),
        raised("second", "2"),
    ]);
    let outcome = run(
        Turn::new(request(vec![], events), limits(0, 1)),
        |ctx, _| ctx.wait_event("second"),
    )?;
    assert_eq!(outcome.response.num_events_processed, Some(1));
    assert!(outcome.response.actions.is_empty());
    Ok(())
}

#[test]
fn redelivery_charges_only_new_work() -> Result<()> {
    let mut events = start();
    events.extend([raised("first", r#""one""#), raised("second", r#""two""#)]);
    for split in [0, 2, 3] {
        let req = request(events[..split].to_vec(), events[split..].to_vec());
        let turn = Turn::new(req, limits(4, 1));
        assert_eq!(turn.usage().history_length, 4);
        assert!(!turn.usage().history_limit_exceeded());
        let outcome = run(turn, |ctx, _| ctx.wait_event("second"))?;
        if split == 3 {
            assert_eq!(
                completion(&outcome, OrchestrationStatus::Completed)
                    .result
                    .as_deref(),
                Some(r#""two""#)
            );
        } else {
            assert_eq!(outcome.response.num_events_processed, Some(1));
            assert!(outcome.response.actions.is_empty());
        }
    }
    Ok(())
}

#[test]
fn metric_distinguishes_history_from_work_and_omits_full_ack() -> Result<()> {
    for policy in [limits(0, 0), limits(0, 2)] {
        let reported = Cell::new(None);
        let outcome = run(
            Turn::new(request(vec![], start()), policy).on_history(&|metric| {
                reported.set(Some((
                    metric.instance_id == "instance",
                    metric.usage.history_length,
                    metric.usage.processed_events,
                )));
            }),
            |_, _| Ok(json!("done")),
        )?;
        assert_eq!(reported.get(), Some((true, 2, 1)));
        assert_eq!(outcome.response.num_events_processed, None);
        assert_eq!(
            completion(&outcome, OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(r#""done""#)
        );
    }
    Ok(())
}

#[test]
fn completion_precedes_both_budgets() -> Result<()> {
    for policy in [limits(0, 2), limits(1, 0)] {
        let mut events = start();
        if policy.max_events_per_turn > 0 {
            events.extend([raised("go", r#""done""#), raised("extra", "1")]);
        }
        let calls = Cell::new(0);
        let outcome = run(
            Turn::new(request(vec![], events), policy).on_limit(&|_| {
                calls.set(calls.get() + 1);
                Ok(Some(json!("unexpected")))
            }),
            |ctx, _| {
                if policy.max_events_per_turn > 0 {
                    ctx.wait_event("go")
                } else {
                    Ok(json!("done"))
                }
            },
        )?;
        assert_eq!(calls.get(), 0);
        assert_eq!(
            completion(&outcome, OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(r#""done""#)
        );
    }
    Ok(())
}

#[test]
fn termination_after_admitted_work_precedes_both_budgets() -> Result<()> {
    for policy in [limits(0, 2), limits(1, 0)] {
        let mut events = start();
        if policy.max_events_per_turn > 0 {
            events.push(raised("extra", "1"));
        }
        events.push(record(
            -1,
            Event::ExecutionTerminated(ExecutionTerminatedEvent {
                input: Some(r#""killed""#.into()),
                recurse: false,
            }),
        ));
        if policy.max_events_per_turn > 0 {
            events.push(raised("after", "2"));
        }
        let outcome = run(
            Turn::new(request(vec![], events), policy).on_limit(&|_| Ok(Some(json!("unexpected")))),
            wait,
        )?;
        assert_eq!(
            completion(&outcome, OrchestrationStatus::Terminated)
                .result
                .as_deref(),
            Some(r#""killed""#)
        );
    }
    Ok(())
}

fn committed(first: Outcome, seconds: i64) -> (Vec<HistoryEvent>, Vec<HistoryEvent>) {
    assert_eq!(first.response.actions.len(), 1);
    let action = &first.response.actions[0];
    let Some(Action::CreateTimer(timer)) = &action.orchestrator_action_type else {
        panic!("missing timer")
    };
    assert_eq!(timer.fire_at, Some(clock(seconds)));
    let fire_at = timer.fire_at;
    let mut past = start();
    past.push(record(
        action.id,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    (
        past,
        vec![
            marker(seconds),
            record(
                -1,
                Event::TimerFired(TimerFiredEvent {
                    timer_id: action.id,
                    fire_at,
                }),
            ),
        ],
    )
}

#[test]
fn long_timer_replay_enforces_total_history_limit() -> Result<()> {
    fn timer(ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        ctx.timer_with_limit(7 * 3600 * 1_000_000_000, 3 * 3600 * 1_000_000_000)?;
        Ok(Value::Null)
    }
    let policy = limits(4, 0);
    let first = run(Turn::new(request(vec![], start()), policy), timer)?;
    let (past, new) = committed(first, 3 * 3600);
    let outcome = run(Turn::new(request(past, new), policy), timer)?;
    limit_failure(&outcome);
    assert_eq!(
        outcome
            .response
            .actions
            .iter()
            .map(|a| a.id)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    Ok(())
}

#[test]
fn timer_winner_retains_events_on_either_side_of_cap() -> Result<()> {
    fn race(ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        assert_eq!(
            ctx.wait_any_event(&["work"], Duration::from_secs(3600))?,
            None
        );
        ctx.continue_as_new(ContinueAsNew {
            input: Some(json!(1)),
            keep_events: true,
            ..Default::default()
        })?;
        Ok(Value::Null)
    }
    let first = run(Turn::new(request(vec![], start()), Limits::default()), race)?;
    let (past, mut new) = committed(first, 3600);
    let tail = vec![
        raised("work", "1"),
        raised("other", "2"),
        raised("work", "3"),
    ];
    new.extend(tail.clone());
    for cap in [1, 2] {
        let outcome = run(
            Turn::new(request(past.clone(), new.clone()), limits(0, cap)),
            race,
        )?;
        assert_eq!(
            completion(&outcome, OrchestrationStatus::ContinuedAsNew).carryover_events,
            tail
        );
    }
    Ok(())
}

#[test]
fn undrained_queues_precede_unread_new_events() {
    let resumed = raised("resumed", "1");
    let suspended = raised("suspended", "2");
    let tail = raised("tail", "3");
    for (ready, held) in [
        (vec![resumed.clone()], vec![]),
        (vec![], vec![suspended.clone()]),
    ] {
        let expected = vec![
            ready.first().or(held.first()).unwrap().clone(),
            tail.clone(),
        ];
        assert_eq!(
            unprocessed_events([], ready, held, [marker(1), tail.clone()]).collect::<Vec<_>>(),
            expected
        );
    }
}
