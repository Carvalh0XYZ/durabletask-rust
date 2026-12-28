// Microsoft durabletask-go/task/external_event_test.go, buffered FIFO scenario.
use anyhow::Result;
use durabletask::{
    Context, Workflow, replay_turn,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use serde_json::{Value, json};
use std::time::Duration;

struct Buffer;
impl Workflow for Buffer {
    const NAME: &'static str = "event-buffer";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        ctx.timer(Duration::from_secs(60))?;
        Ok(json!([
            ctx.wait_event("signal")?,
            ctx.wait_event("signal")?
        ]))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(prost_types::Timestamp {
            seconds: 100,
            nanos: 0,
        }),
        event_type: Some(event),
    }
}

#[test]
fn buffered_fifo() -> Result<()> {
    let turn = record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}));
    let start = record(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "event-buffer".into(),
            version: Some("1".into()),
            ..Default::default()
        }),
    );
    let mut req = OrchestratorRequest {
        instance_id: "event-buffer-instance".into(),
        new_events: vec![turn.clone(), start],
        ..Default::default()
    };
    let first = replay_turn(&Buffer, req.clone())?;
    let Some(Action::CreateTimer(timer)) = &first.actions[0].orchestrator_action_type else {
        panic!("expected timer")
    };
    let fire_at = timer.fire_at;
    assert_eq!(fire_at.unwrap().seconds, 160);
    req.past_events = std::mem::take(&mut req.new_events);
    req.past_events.push(record(
        0,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    let signal = |value: &str| {
        record(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: "signal".into(),
                input: Some(json!(value).to_string()),
            }),
        )
    };
    req.new_events = vec![
        turn,
        signal("buffered-1"),
        signal("buffered-2"),
        record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                fire_at,
                timer_id: 0,
            }),
        ),
    ];
    let final_turn = replay_turn(&Buffer, req)?;
    let Some(Action::CompleteOrchestration(end)) = &final_turn.actions[0].orchestrator_action_type
    else {
        panic!("expected completion")
    };
    assert_eq!(
        end.result.as_deref(),
        Some(r#"["buffered-1","buffered-2"]"#)
    );
    Ok(())
}

// Port of Microsoft durabletask-go/task/timer_test.go.
struct Timer {
    nanos: i64,
    legacy: bool,
}

impl Workflow for Timer {
    const NAME: &'static str = "long-timer";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["after-timer"];

    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        ctx.timer_with_limit(self.nanos, 3 * 3600 * 1_000_000_000)?;
        if self.legacy {
            return ctx.activity(
                "after-timer",
                Value::Null,
                durabletask::Retry {
                    attempts: 1,
                    delay: Duration::ZERO,
                },
            );
        }
        Ok(json!("done"))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

fn start_timer() -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "long-timer-instance".into(),
        new_events: vec![
            record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
            record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: Timer::NAME.into(),
                    version: Some("1".into()),
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}

fn result(response: OrchestratorResponse) -> String {
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("expected completion")
    };
    end.result.clone().unwrap()
}

fn fire(req: &mut OrchestratorRequest, id: i32, seconds: i64) {
    let fire_at = Some(prost_types::Timestamp { seconds, nanos: 0 });
    req.past_events.append(&mut req.new_events);
    req.past_events.push(record(
        id,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    let mut turn = record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}));
    turn.timestamp = fire_at;
    req.new_events = vec![
        turn,
        record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                fire_at,
                timer_id: id,
            }),
        ),
    ];
}

fn deadline(workflow: &Timer, req: &OrchestratorRequest) -> Result<i64> {
    let response = replay_turn(workflow, req.clone())?;
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CreateTimer(timer)) = &response.actions[0].orchestrator_action_type else {
        panic!("expected timer")
    };
    Ok(timer.fire_at.unwrap().seconds)
}

const HOUR: i64 = 3_600_000_000_000;

#[test]
fn split_timer() -> Result<()> {
    let workflow = Timer {
        nanos: 7 * HOUR,
        legacy: false,
    };
    let mut req = start_timer();
    for (id, hours) in [3, 6, 7].into_iter().enumerate() {
        let end = 100 + hours * 3600;
        assert_eq!(deadline(&workflow, &req)?, end);
        fire(&mut req, id as i32, end);
    }
    assert_eq!(result(replay_turn(&workflow, req)?), r#""done""#);
    Ok(())
}

#[test]
fn legacy_timer() -> Result<()> {
    let mut req = start_timer();
    fire(&mut req, 0, 100 + 7 * 3600);
    req.new_events[0].timestamp.as_mut().unwrap().seconds -= 1;
    req.new_events.extend([
        record(
            1,
            Event::TaskScheduled(TaskScheduledEvent {
                name: "after-timer".into(),
                version: Some("1".into()),
                ..Default::default()
            }),
        ),
        record(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 1,
                result: Some(r#""done""#.into()),
            }),
        ),
    ]);
    assert_eq!(
        result(replay_turn(
            &Timer {
                nanos: 7 * HOUR,
                legacy: true
            },
            req
        )?),
        r#""done""#
    );
    Ok(())
}

#[test]
fn early_timer() -> Result<()> {
    for (nanos, end) in [(0, 100), (-HOUR, 100 - 3600)] {
        assert_eq!(
            deadline(
                &Timer {
                    nanos,
                    legacy: false
                },
                &start_timer()
            )?,
            end
        );
    }
    Ok(())
}

// The service writes a clock before the first decision. A history without a
// usable one is damaged, so the workflow must not fail for it.
#[test]
fn a_damaged_clock_is_not_a_workflow_failure() -> Result<()> {
    let workflow = Timer {
        nanos: HOUR,
        legacy: false,
    };
    assert_eq!(deadline(&workflow, &start_timer())?, 100 + 3600);
    let mut missing = start_timer();
    missing.new_events.remove(0);
    let mut empty = start_timer();
    empty.new_events[0].timestamp = None;
    let mut invalid = start_timer();
    invalid.new_events[0].timestamp.as_mut().unwrap().seconds = i64::MAX;
    let mut accepted = vec![];
    for (case, request) in [("missing", missing), ("empty", empty), ("invalid", invalid)] {
        if replay_turn(&workflow, request).is_ok() {
            accepted.push(case);
        }
    }
    assert_eq!(accepted, [""; 0]);
    Ok(())
}
