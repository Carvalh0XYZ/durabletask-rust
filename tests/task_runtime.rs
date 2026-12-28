//! Inline Go task replay and host boundaries, including the external events sample.
use anyhow::{Result, bail};
use durabletask::{
    Context, EntityId, Workflow,
    activity_context::{ActivityCall, ActivityHost},
    channel_selection::{
        Choice::{Receive, Send, Task as OnTask},
        Selections,
    },
    channels::Selected,
    failure_details::InvalidArgument,
    failure_properties::DurableError,
    replay_turn,
    retry_policy::{RetryOptions, RetryPolicy},
    rollover::ContinueAsNew,
    task_cancel::{Canceled, Scopes},
    task_registry::{ChildOptions, TaskRegistry},
    task_runtime::*,
    task_teardown::TaskBlocked,
    turn_history::{Limits, Turn},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    cell::Cell,
    io::{self, BufReader, Read},
    rc::Rc,
    time::Duration,
};
const START: i64 = 946684800;
fn stamp(offset: i64) -> Timestamp {
    Timestamp {
        seconds: START + offset,
        nanos: 0,
    }
}
fn event(event_id: i32, e: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        timestamp: Some(stamp(0)),
        event_type: Some(e),
    }
}
fn turn() -> HistoryEvent {
    event(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
}
fn start() -> Vec<HistoryEvent> {
    vec![
        turn(),
        event(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "parent".into(),
                input: Some("3".into()),
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: "instance".into(),
                    execution_id: None,
                }),
                ..Default::default()
            }),
        ),
    ]
}
fn raised(name: &str, input: &str) -> HistoryEvent {
    event(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: Some(input.into()),
        }),
    )
}
fn scheduled(id: i32, name: &str) -> HistoryEvent {
    event(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}
fn done(id: i32, raw: &str) -> HistoryEvent {
    event(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(raw.into()),
        }),
    )
}
fn timer_created() -> HistoryEvent {
    event(
        0,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(stamp(3600)),
        }),
    )
}
fn fired() -> HistoryEvent {
    event(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: 0,
            fire_at: Some(stamp(3600)),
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
struct Flow<F>(F);
impl<F: Fn(&mut Context<'_>) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "parent";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["first", "second", "fails", "activity", "next"];
    fn run(&self, c: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(c)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("no activity execution in replay")
    }
}
fn run(
    events: Vec<HistoryEvent>,
    cut: usize,
    f: impl Fn(&mut Context<'_>) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    let mut old = events;
    let new = old.split_off(cut);
    replay_turn(&Flow(f), request(old, new))
}
fn action(a: &OrchestratorAction) -> &Action {
    a.orchestrator_action_type.as_ref().unwrap()
}
fn only(r: &OrchestratorResponse) -> &Action {
    assert_eq!(r.actions.len(), 1, "{r:?}");
    action(&r.actions[0])
}
fn end(r: &OrchestratorResponse, status: OrchestrationStatus) -> &CompleteOrchestrationAction {
    let Action::CompleteOrchestration(e) = only(r) else {
        panic!("{r:?}")
    };
    assert_eq!(e.orchestration_status, i32::from(status), "{e:?}");
    e
}
fn output(r: &OrchestratorResponse) -> Value {
    serde_json::from_str(
        end(r, OrchestrationStatus::Completed)
            .result
            .as_deref()
            .unwrap(),
    )
    .unwrap()
}
fn pair() -> Vec<HistoryEvent> {
    let mut h = start();
    h.extend([scheduled(0, "first"), scheduled(1, "second")]);
    h
}
#[test]
fn completion_queries_observe_the_current_history_position() -> Result<()> {
    let mut h = pair();
    h.extend([done(0, r#""one""#), done(1, r#""two""#)]);
    for split in [4, 6] {
        let r = run(h.clone(), split, |ctx| {
            let mut s = Scopes::new(ctx)?;
            let root = s.root();
            let a = s.start_activity(&root, "first", &ActivityCall::default())?;
            let b = s.start_activity(&root, "second", &ActivityCall::default())?;
            let before = s.is_completed(&a)? || s.is_completed(&b)?;
            assert_eq!(s.when_any(&[a.clone(), b.clone()])?, 0);
            let first = s.is_completed(&a)?;
            assert_eq!(first, s.is_completed(&a)?);
            let second = s.is_completed(&b)?;
            let v = s.wait(&a)?;
            let after = s.is_completed(&b)?;
            let w = s.wait(&b)?;
            Ok(json!([
                before,
                first,
                second,
                after,
                s.is_completed(&b)?,
                v,
                w
            ]))
        })?;
        assert_eq!(
            output(&r),
            json!([false, true, false, false, true, "one", "two"])
        );
    }
    Ok(())
}
#[test]
fn failed_and_canceled_handles_are_both_terminal() -> Result<()> {
    let mut h = start();
    h.extend([
        scheduled(0, "fails"),
        event(
            -1,
            Event::TaskFailed(TaskFailedEvent {
                task_scheduled_id: 0,
                failure_details: Some(TaskFailureDetails {
                    error_message: "failed".into(),
                    ..Default::default()
                }),
            }),
        ),
    ]);
    let r = run(h, 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let failed = s.start_activity(&root, "fails", &ActivityCall::default())?;
        let child = s.child(&root)?;
        let stopped = s.listen(&child, "never")?;
        s.cancel(&child)?;
        let before = s.is_completed(&failed)? || s.is_completed(&stopped)?;
        let failure = s.wait(&failed).unwrap_err();
        let canceled = s.wait(&stopped).unwrap_err();
        Ok(json!([
            before,
            s.is_completed(&failed)?,
            s.is_completed(&stopped)?,
            failure.is::<DurableError>(),
            canceled.is::<Canceled>()
        ]))
    })?;
    assert_eq!(output(&r), json!([false, true, true, true, true]));
    Ok(())
}
fn parallel(ctx: &mut Context<'_>) -> Result<Value> {
    let mut s = Scopes::new(ctx)?;
    let root = s.root();
    let mut batch = ActivityBatch::default();
    for name in ["first", "second"] {
        batch.spawn(&mut s, &root, name, ActivityCall::default())?;
    }
    batch.join(&mut s).map(Value::Array)
}
fn assert_pair(r: &OrchestratorResponse) {
    assert_eq!(r.actions.len(), 2);
    for (a, (id, name)) in r.actions.iter().zip([(0, "first"), (1, "second")]) {
        let Action::ScheduleTask(call) = action(a) else {
            panic!("{a:?}")
        };
        assert_eq!(a.id, id);
        assert_eq!(call.name, name);
    }
}
#[test]
fn queued_branches_start_in_id_order_and_join_in_history_order() -> Result<()> {
    assert_pair(&run(start(), 0, parallel)?);
    for reverse in [false, true] {
        let mut h = pair();
        h.push(turn());
        let a = done(0, r#""one""#);
        let b = done(1, r#""two""#);
        h.extend(if reverse { [b, a] } else { [a, b] });
        assert_eq!(
            output(&run(h, 4, parallel)?),
            if reverse {
                json!(["two", "one"])
            } else {
                json!(["one", "two"])
            }
        );
    }
    Ok(())
}
fn rendezvous(ctx: &mut Context<'_>) -> Result<Value> {
    let mut s = Scopes::new(ctx)?;
    let root = s.root();
    let mut batch = ActivityBatch::default();
    let mut channels = Selections::<Value>::default();
    let channel = channels.channel(0);
    let receiver = channels.scope();
    let senders = [channels.scope(), channels.scope()];
    for name in ["first", "second"] {
        batch.spawn(&mut s, &root, name, ActivityCall::default())?;
    }
    let mut results = Vec::new();
    for sender in senders {
        let receive = channels.select(&receiver, &[Receive(channel.clone())])?;
        let value = batch.next(&mut s)?.unwrap();
        let send = channels.select(&sender, &[Send(channel.clone(), value)])?;
        assert!(matches!(send.outcome(), Some(Ok((0, Selected::Sent)))));
        let Some(Ok((0, Selected::Received(value)))) = receive.outcome() else {
            panic!("blocked receive")
        };
        results.push(value.clone());
    }
    channels.finish_local()?;
    Ok(Value::Array(results))
}
#[test]
fn channel_results_survive_partial_turn_and_repeated_replay() -> Result<()> {
    assert_pair(&run(start(), 0, rendezvous)?);
    let mut h = pair();
    h.extend([turn(), done(1, "20")]);
    assert!(run(h.clone(), 4, rendezvous)?.actions.is_empty());
    h.extend([turn(), done(0, "10")]);
    let r = run(h.clone(), 6, rendezvous)?;
    assert_eq!(output(&r), json!([20, 10]));
    for _ in 0..20 {
        assert_eq!(run(h.clone(), h.len(), rendezvous)?, r);
    }
    Ok(())
}
#[test]
fn local_selects_make_progress_before_the_durable_timer() -> Result<()> {
    let ready = Cell::new(0);
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let timer = s.timer(&root, Duration::from_secs(3600))?;
        let mut c = Selections::default();
        let a = c.channel(0);
        let b = c.channel(0);
        let d = c.channel(0);
        let tick = c.leaf();
        let mut waits = vec![];
        for (tx, rx) in [(a.clone(), d.clone()), (b.clone(), a), (d, b)] {
            let branch = c.scope();
            waits.push(c.select(&branch, &[Send(tx, 1), Receive(rx), OnTask(tick.clone())])?);
        }
        ready.set(
            waits
                .iter()
                .filter(|w| matches!(w.outcome(), Some(Ok(_))))
                .count(),
        );
        let v = s.wait(&timer)?;
        c.record(&tick, Ok(v))?;
        Ok(json!(
            waits
                .iter()
                .filter(|w| matches!(w.outcome(), Some(Ok(_))))
                .count()
        ))
    };
    let first = run(start(), 0, flow)?;
    assert_eq!(ready.get(), 2);
    assert!(matches!(only(&first), Action::CreateTimer(_)));
    let mut h = start();
    h.extend([timer_created(), turn(), fired()]);
    assert_eq!(output(&run(h, 3, flow)?), json!(3));
    Ok(())
}
#[test]
fn deterministic_callbacks_preserve_action_and_send_order() -> Result<()> {
    let mut bytes = None;
    for _ in 0..100 {
        let response = run(start(), 0, |ctx| {
            let mut s = Scopes::new(ctx)?;
            let root = s.root();
            for _ in 0..4 {
                let scope = root.clone();
                s.enqueue(&root, move |s| {
                    let _task = s.start_activity(&scope, "activity", &ActivityCall::default())?;
                    Ok(())
                })?;
            }
            s.run_ready()?;
            Ok(Value::Null)
        })?;
        assert_eq!(response.actions.len(), 5);
        for (id, a) in (0..4).zip(&response.actions) {
            assert_eq!(a.id, id);
            assert!(matches!(action(a), Action::ScheduleTask(t) if t.name == "activity"));
        }
        let encoded = response.encode_to_vec();
        assert_eq!(bytes.get_or_insert_with(|| encoded.clone()), &encoded);
    }
    let r = run(start(), 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        for (name, input) in [("first", 1), ("second", 2)] {
            let scope = root.clone();
            s.enqueue(&root, move |s| s.send(&scope, "target", name, &input))?;
        }
        s.run_ready()?;
        Ok(Value::Null)
    })?;
    assert_eq!(r.actions.len(), 3);
    for (a, (id, name, data)) in r
        .actions
        .iter()
        .zip([(0, "first", "1"), (1, "second", "2")])
    {
        assert_eq!(a.id, id);
        let Action::SendEvent(sent) = action(a) else {
            panic!("{a:?}")
        };
        assert_eq!(sent.name, name);
        assert_eq!(sent.data.as_deref(), Some(data));
        assert_eq!(sent.instance.as_ref().unwrap().instance_id, "target");
    }
    assert!(matches!(
        action(&r.actions[2]),
        Action::CompleteOrchestration(_)
    ));
    Ok(())
}
#[test]
fn committed_send_is_not_reissued_and_mismatch_is_rejected() -> Result<()> {
    let mut h = start();
    h.push(event(
        0,
        Event::EventSent(EventSentEvent {
            instance_id: "target".into(),
            name: "ping".into(),
            input: Some("1".into()),
        }),
    ));
    let flow = |ctx: &mut Context<'_>| {
        ctx.go_send_event("target", "ping", &1)?;
        ctx.wait_event("done")
    };
    assert!(run(h.clone(), 3, flow)?.actions.is_empty());
    h[2].event_id = 1;
    assert!(run(h, 3, flow).is_err());
    Ok(())
}
#[test]
fn checkpoint_stop_is_observed_only_between_deliveries() -> Result<()> {
    let stop = || raised("Stop", "null");
    let point = |i, label| raised("Checkpoint", &json!({"index":i,"label":label}).to_string());
    for (batches, want) in [
        (
            vec![
                vec![point(1, "received")],
                vec![point(2, "validated")],
                vec![point(3, "approved")],
            ],
            Some(json!(["01:received", "02:validated", "03:approved"])),
        ),
        (
            vec![vec![stop()], vec![point(1, "received")]],
            Some(json!(["01:received"])),
        ),
        (
            vec![vec![stop(), point(1, "received")]],
            Some(json!(["01:received"])),
        ),
        (
            vec![
                vec![point(1, "received")],
                vec![stop()],
                vec![point(2, "validated")],
            ],
            Some(json!(["01:received", "02:validated"])),
        ),
        (
            vec![vec![stop()], vec![raised("Checkpoint", "{invalid")]],
            None,
        ),
    ] {
        let mut h = start();
        let checkpoint = |ctx: &mut Context<'_>| {
            let mut s = Scopes::new(ctx)?;
            let mut v = vec![];
            s.receive_until_stop::<Checkpoint>(&s.root(), "Checkpoint", "Stop", 3, |e| {
                v.push(format!("{:02}:{}", e.index, e.label));
                Ok(())
            })?;
            Ok(json!(v))
        };
        assert!(run(h.clone(), 0, checkpoint)?.actions.is_empty());
        let count = batches.len();
        for (i, batch) in batches.into_iter().enumerate() {
            let cut = h.len();
            h.push(turn());
            h.extend(batch);
            let r = run(h.clone(), cut, checkpoint)?;
            if i + 1 < count {
                assert!(r.actions.is_empty());
            } else if let Some(want) = &want {
                assert_eq!(&output(&r), want);
            } else {
                assert!(
                    end(&r, OrchestrationStatus::Failed)
                        .failure_details
                        .as_ref()
                        .unwrap()
                        .error_message
                        .contains("failed to decode task result")
                );
            }
        }
    }
    Ok(())
}
#[derive(serde::Deserialize)]
struct Checkpoint {
    index: i32,
    label: String,
}
struct Broken;
impl Read for Broken {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::other("input unavailable"))
    }
}
#[test]
fn input_errors_interrupt_the_wait_with_the_original_cause() {
    for (stage, reason, raised) in [
        ("read input", "EOF", false),
        ("read input", "input unavailable", false),
        ("raise event", "event rejected", true),
        ("", "", true),
    ] {
        let input: Box<dyn Read> = match reason {
            "EOF" => Box::new(io::empty()),
            "input unavailable" => Box::new(Broken),
            _ => Box::new(io::Cursor::new(b"Taylor\n")),
        };
        let wait = EventInput::default();
        let mut receiver = wait.subscribe();
        let called = Cell::new(false);
        wait.read_and_raise(BufReader::new(input), |ctx, name| {
            assert!(std::ptr::eq(ctx, &wait));
            called.set(true);
            assert_eq!(name, "Taylor");
            if reason == "event rejected" {
                bail!("event rejected")
            }
            Ok(())
        });
        assert_eq!(called.get(), raised);
        assert_eq!(receiver.has_changed().unwrap(), !stage.is_empty());
        let cause = receiver.borrow_and_update();
        if stage.is_empty() {
            assert!(cause.is_none());
        } else {
            let err = cause.as_ref().unwrap();
            assert!(err.to_string().contains(stage));
            if reason == "EOF" {
                assert_eq!(
                    err.downcast_ref::<io::Error>().unwrap().kind(),
                    io::ErrorKind::UnexpectedEof
                );
            } else {
                assert_eq!(err.root_cause().to_string(), reason);
            }
        }
    }
}
#[test]
fn raw_and_typed_status_use_distinct_wire_encodings() -> Result<()> {
    for (raw, value, expected) in [
        (
            true,
            json!(r#"{"stage":"halfway"}"#),
            r#"{"stage":"halfway"}"#,
        ),
        (false, json!({"stage":"halfway"}), r#"{"stage":"halfway"}"#),
        (true, json!("plain"), "plain"),
        (false, json!("plain"), r#""plain""#),
    ] {
        let r = run(start(), 0, |ctx| {
            ctx.task_scope(|scope| {
                if raw {
                    scope.set_status(value.as_str().unwrap())?;
                } else {
                    scope.set_status_value(&value)?;
                }
                Ok(Value::Null)
            })
        })?;
        assert_eq!(r.custom_status.as_deref(), Some(expected));
        end(&r, OrchestrationStatus::Completed);
    }
    Ok(())
}
struct BadInput;
impl serde::Serialize for BadInput {
    fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("bad option"))
    }
}
#[test]
fn typed_and_raw_child_inputs_validate_before_scheduling() -> Result<()> {
    for kind in ["raw", "typed", "invalid"] {
        let mut registry = TaskRegistry::default();
        registry.add_orchestrator(
            "parent",
            "",
            &[],
            Some(Box::new(move |ctx, _| {
                let call = match kind {
                    "raw" => ChildOptions {
                        input: Some(r#"{"value":7}"#.into()),
                        ..Default::default()
                    },
                    "typed" => ChildOptions::default().with_input(&json!({"value":42}))?,
                    _ => {
                        let error = ChildOptions::default().with_input(&BadInput).unwrap_err();
                        assert!(error.to_string().contains("failed to serialize input"));
                        assert!(error.is::<InvalidArgument>());
                        assert!(!error.is::<DurableError>());
                        return Ok(Value::Null);
                    }
                };
                ctx.schedule_child("child", &call)?;
                Ok(Value::Null)
            })),
        )?;
        let r = registry.executor().orchestrate(request(vec![], start()))?;
        if kind == "invalid" {
            end(&r, OrchestrationStatus::Completed);
            continue;
        }
        let Action::CreateSubOrchestration(c) = action(&r.actions[0]) else {
            panic!("{r:?}")
        };
        assert_eq!(c.name, "child");
        assert_eq!(
            c.input.as_deref(),
            Some(if kind == "raw" {
                r#"{"value":7}"#
            } else {
                r#"{"value":42}"#
            })
        );
    }
    Ok(())
}
#[test]
fn failed_rollover_serialization_does_not_carry_events() -> Result<()> {
    let mut h = start();
    h.push(raised("other", "1"));
    let r = run(h, 0, |ctx| {
        ctx.continue_typed(&BadInput, true)?;
        Ok(Value::Null)
    })?;
    assert!(
        end(&r, OrchestrationStatus::Failed)
            .carryover_events
            .is_empty()
    );
    Ok(())
}
#[test]
fn timer_winner_keeps_trailing_events_after_canceling_loser() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let mut scopes = Scopes::new(ctx)?;
        let root = scopes.root();
        let child = scopes.child(&root)?;
        let work = scopes.listen(&child, "work")?;
        let timer = scopes.timer(&root, Duration::from_secs(3600))?;
        assert_eq!(scopes.when_any(&[work, timer])?, 1);
        scopes.cancel(&child)?;
        scopes.run_ready()?;
        drop(scopes);
        ctx.continue_as_new(ContinueAsNew {
            input: Some(json!(1)),
            keep_events: true,
            ..Default::default()
        })?;
        Ok(Value::Null)
    };
    assert!(matches!(
        only(&run(start(), 0, flow)?),
        Action::CreateTimer(_)
    ));
    let mut h = start();
    let trailing = raised("work", "1");
    h.extend([timer_created(), turn(), fired(), trailing.clone()]);
    let r = run(h, 3, flow)?;
    assert_eq!(
        end(&r, OrchestrationStatus::ContinuedAsNew).carryover_events,
        [trailing]
    );
    Ok(())
}
#[test]
fn suspended_timed_wait_emits_no_timer_until_resume() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        Ok(ctx
            .wait_any_event(&["MyEvent"], Duration::from_secs(5))?
            .unwrap()
            .1)
    };
    let r = run(start(), 0, flow)?;
    assert_eq!(
        only(&r),
        &Action::CreateTimer(CreateTimerAction {
            fire_at: Some(stamp(5))
        })
    );
    let mut h = start();
    h.push(event(
        -1,
        Event::ExecutionSuspended(ExecutionSuspendedEvent::default()),
    ));
    assert!(run(h, 0, flow)?.actions.is_empty());
    Ok(())
}
#[test]
fn timer_limits_reject_overflow_and_cancel_before_later_chunks() -> Result<()> {
    let r = run(start(), 0, |ctx| {
        ctx.timer_with_limit(i64::MAX, i64::MAX)?;
        Ok(Value::Null)
    })?;
    assert_eq!(
        only(&r),
        &Action::CreateTimer(CreateTimerAction {
            fire_at: Some(Timestamp {
                seconds: 10170056836,
                nanos: 854775807
            })
        })
    );
    let mut h = start();
    h[0].timestamp = Some(Timestamp {
        seconds: 253402299000,
        nanos: 0,
    });
    let r = run(h, 0, |ctx| {
        let error = ctx.checked_timer(3_600_000_000_000, 0).unwrap_err();
        Ok(json!(error.is::<InvalidArgument>()))
    })?;
    assert_eq!(output(&r), json!(true));
    let r = run(start(), 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let child = s.child(&s.root())?;
        let timer = s.start_delay(
            &child,
            Duration::from_secs(7 * 3600),
            Duration::from_secs(3 * 3600),
        )?;
        s.cancel(&child)?;
        Ok(json!(timer.wait(&mut s).unwrap_err().is::<Canceled>()))
    })?;
    assert_eq!(r.actions.len(), 2);
    assert_eq!(
        action(&r.actions[0]),
        &Action::CreateTimer(CreateTimerAction {
            fire_at: Some(stamp(10800))
        })
    );
    let Action::CompleteOrchestration(c) = action(&r.actions[1]) else {
        panic!("{r:?}")
    };
    assert_eq!(c.result.as_deref(), Some("true"));
    Ok(())
}
#[test]
fn blocked_cleanup_cannot_overwrite_partial_or_history_limit_decisions() -> Result<()> {
    let flow = Flow(|ctx: &mut Context<'_>| {
        ctx.task_scope(|scope| {
            scope.set_status("waiting")?;
            scope.defer(|s| s.set_status("finished"))?;
            scope.wait_event("finish")
        })
    });
    for mode in ["partial", "continue", "failure"] {
        let mut h = start();
        let mut limits = Limits::default();
        if mode == "partial" {
            limits.max_events_per_turn = 1;
            h.push(raised("extra", "null"));
        } else {
            limits.max_history_events = 3;
            h.extend([turn(), turn()]);
        }
        let t = Turn::new(request(vec![], h), limits);
        let r = if mode == "continue" {
            t.on_limit(&|_| Ok(Some(json!("next")))).replay(&flow)?
        } else {
            t.replay(&flow)?
        }
        .response;
        assert_eq!(r.custom_status.as_deref(), Some("waiting"));
        match mode {
            "partial" => {
                assert!(r.actions.is_empty());
                assert_eq!(r.num_events_processed, Some(1));
            }
            "continue" => {
                end(&r, OrchestrationStatus::ContinuedAsNew);
            }
            _ => {
                end(&r, OrchestrationStatus::Failed);
            }
        }
    }
    Ok(())
}
#[test]
fn forced_unload_blocks_outbound_sends_and_scopes_without_mutation() -> Result<()> {
    for method in ["send", "signal", "scope"] {
        let mut h = start();
        h.push(raised("buffered", "7"));
        let req = request(vec![], h);
        let locks = Rc::new(durabletask::entity_locks::EntityLocks::new(&req)?);
        let checked = Rc::new(Cell::new(false));
        let marker = checked.clone();
        let r = replay_turn(
            &Flow(move |ctx: &mut Context<'_>| {
                ctx.task_scope(|s| {
                    s.set_status("live")?;
                    let _channel = s.channel("buffered")?;
                    let _pending = s.subscribe("pending")?;
                    let complete = s.new_task()?;
                    s.resolve(&complete, "42".into())?;
                    let checked = marker.clone();
                    let locks = locks.clone();
                    s.defer(move |s| {
                        let before = s.progress();
                        let err = match method {
                            "send" => s.send("target", "cleanup", &BadInput).unwrap_err(),
                            "signal" => s
                                .signal(
                                    &locks,
                                    &EntityId::new("counter", "teardown")?,
                                    "cleanup",
                                    None,
                                )
                                .unwrap_err(),
                            _ => s.scoped(|_| panic!("inactive scope entered")).unwrap_err(),
                        };
                        checked.set(err.is::<TaskBlocked>() && before == s.progress());
                        Err(err)
                    })?;
                    s.wait_event("never")
                })
            }),
            req,
        )?;
        assert!(checked.get());
        assert!(r.actions.is_empty());
        assert_eq!(r.custom_status.as_deref(), Some("live"));
    }
    Ok(())
}
#[test]
fn applied_cancellation_prevents_late_entity_signals() -> Result<()> {
    for replay in [false, true] {
        let req = if replay {
            request(start(), vec![])
        } else {
            request(vec![], start())
        };
        let locks = Rc::new(durabletask::entity_locks::EntityLocks::new(&req)?);
        let r = replay_turn(
            &Flow(|ctx: &mut Context<'_>| {
                let mut s = Scopes::new(ctx)?;
                let child = s.child(&s.root())?;
                s.cancel(&child)?;
                let never = s.listen(&child, "never")?;
                assert!(s.wait(&never).unwrap_err().is::<Canceled>());
                let late = s.child(&child)?;
                let target = EntityId::new("counter", "canceled")?;
                Ok(json!(
                    s.signal(&late, &locks, &target, "add", None)
                        .unwrap_err()
                        .is::<Canceled>()
                ))
            }),
            req,
        )?;
        assert_eq!(output(&r), json!(true));
    }
    Ok(())
}
#[test]
fn activity_tags_and_sequence_survive_cancellation_and_redelivery() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "v1",
        &["first", "next", "never"],
        Some(Box::new(|ctx, _| {
            let mut s = Scopes::new(ctx.context)?;
            let root = s.root();
            let mut call = ActivityCall::default();
            call.input = Some(r#""original""#.into());
            let first = s.start_activity(&root, "first", &call)?;
            let output = s.wait(&first)?;
            let child = s.child(&root)?;
            s.cancel(&child)?;
            let wait = s.listen(&child, "never")?;
            assert!(s.wait(&wait).unwrap_err().is::<Canceled>());
            assert!(
                s.start_activity(&child, "never", &call)
                    .unwrap_err()
                    .is::<Canceled>()
            );
            call.input = Some(output.to_string());
            let next = s.start_activity(&root, "next", &call)?;
            s.wait(&next)
        })),
    )?;
    let mut h = start();
    let tags = std::collections::HashMap::from([
        ("__durabletask.context.encoding".to_owned(), "1".to_owned()),
        (
            "__durabletask.context.field.tenant".into(),
            "retained".into(),
        ),
        ("user".into(), "retained".into()),
    ]);
    let Some(Event::ExecutionStarted(e)) = &mut h[1].event_type else {
        unreachable!()
    };
    e.version = Some("v1".into());
    e.tags = tags.clone();
    h.push(event(
        0,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "first".into(),
            version: Some("v1".into()),
            input: Some(r#""original""#.into()),
            tags: tags.clone(),
            ..Default::default()
        }),
    ));
    let executor = registry.executor();
    let result = done(0, r#""output""#);
    let first = executor.orchestrate(request(h.clone(), vec![result.clone()]))?;
    h.push(result);
    assert_eq!(first, executor.orchestrate(request(h, vec![]))?);
    let Action::ScheduleTask(next) = only(&first) else {
        panic!("{first:?}")
    };
    assert_eq!(first.actions[0].id, 1);
    assert_eq!(next.name, "next");
    assert_eq!(next.version.as_deref(), Some("v1"));
    assert_eq!(next.input.as_deref(), Some(r#""output""#));
    assert_eq!(next.tags, tags);
    Ok(())
}
fn activity_request(id: i32) -> ActivityRequest {
    ActivityRequest {
        name: "failing".into(),
        task_id: id,
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "instance".into(),
            execution_id: None,
        }),
        ..Default::default()
    }
}
#[test]
fn host_attaches_properties_only_to_ordinary_failures() -> Result<()> {
    let r = ActivityHost::default().execute_checked(
        activity_request(1),
        |_, _| -> Result<Value> { bail!("boom") },
        |_| std::collections::BTreeMap::from([("code".into(), json!("E42"))]),
    )?;
    assert_eq!(
        r.failure_details.unwrap().properties["code"].kind,
        Some(prost_types::value::Kind::StringValue("E42".into()))
    );
    Ok(())
}
#[test]
fn handler_or_provider_panics_cannot_reenter_the_property_provider() -> Result<()> {
    for kind in ["error", "serialization", "panic"] {
        let calls = Cell::new(0);
        let r = ActivityHost::default().execute_checked(
            activity_request(7),
            |_, _| match kind {
                "error" => bail!("activity failed"),
                "serialization" => Ok(BadInput),
                _ => std::panic::panic_any("panic detail ".repeat(4096)),
            },
            |_| {
                calls.set(calls.get() + 1);
                std::panic::panic_any("panic detail ".repeat(4096))
            },
        )?;
        assert_eq!(calls.get(), usize::from(kind != "panic"));
        assert_eq!(r.task_id, 7);
        assert!(r.result.is_none());
        let d = r.failure_details.unwrap();
        assert_eq!(d.error_type, "TaskActivityPanic");
        assert!(d.error_message.contains("panic: panic detail"));
        assert!(d.error_message.len() <= 16384);
        let stack = d.stack_trace.unwrap();
        assert!(!stack.is_empty() && stack.len() <= 16384);
        assert!(d.inner_failure.is_none() && d.properties.is_empty() && !d.is_non_retriable);
    }
    Ok(())
}
#[test]
fn durable_task_categories_and_entity_errors_keep_wire_context() {
    let details = TaskFailureDetails {
        error_type: "Example.Error".into(),
        error_message: "boom".into(),
        ..Default::default()
    };
    let task = DurableError::TaskFailed {
        name: "ChargeCard".into(),
        id: 3,
        details: Box::new(details.clone()),
    };
    assert_eq!(
        task.to_string(),
        "Task 'ChargeCard' (#3) failed with an unhandled exception: boom"
    );
    let operation = EntityFailure {
        entity: EntityId::new("account", "123").unwrap(),
        operation: "withdraw".into(),
        details,
    };
    assert_eq!(
        operation.to_string(),
        "Operation 'withdraw' of entity '@account@123' failed: boom"
    );
    for (kind, category) in [
        ("ActivityTaskNotFound", FailureCategory::NotRegistered),
        ("VersionMismatch", FailureCategory::VersionMismatch),
    ] {
        let error = DurableError::TaskFailed {
            name: "missing".into(),
            id: 0,
            details: Box::new(TaskFailureDetails {
                error_type: kind.into(),
                error_message: "missing".into(),
                is_non_retriable: kind == "ActivityTaskNotFound",
                ..Default::default()
            }),
        };
        assert_eq!(error.category(), Some(category));
        assert_eq!(error.non_retriable(), kind == "ActivityTaskNotFound");
    }
}

struct Wrapped<T>(durabletask::channel_selection::Choice<T>);
impl<T> std::borrow::Borrow<durabletask::channel_selection::Choice<T>> for Wrapped<T> {
    fn borrow(&self) -> &durabletask::channel_selection::Choice<T> {
        &self.0
    }
}
#[test]
fn embedded_cases_dispatch_once_on_live_and_replayed_history() -> Result<()> {
    for kind in ["task", "event", "channel"] {
        let mut h = start();
        if kind != "channel" {
            h.extend([scheduled(0, "first"), raised("value", "1"), done(0, "null")]);
        }
        for cut in [0, h.len()] {
            let r = run(h.clone(), cut, |ctx| {
                let mut s = Scopes::new(ctx)?;
                let root = s.root();
                let mut channels = Selections::<i32>::default();
                let branch = channels.scope();
                let mut calls = 0;
                if kind == "channel" {
                    let port = channels.channel(0);
                    let sender = channels.scope();
                    let send = Send(port.clone(), 1);
                    let offered = channels.select(&sender, &[send.clone(), send])?;
                    s.select_scoped(
                        &mut channels,
                        &branch,
                        &[Wrapped(Receive(port))],
                        |_, effect| {
                            let Selected::Received(v) = effect else {
                                panic!("expected receive")
                            };
                            calls += *v;
                        },
                    )?;
                    assert!(matches!(offered.outcome(), Some(Ok((_, Selected::Sent)))));
                } else {
                    let work = s.start_activity(&root, "first", &ActivityCall::default())?;
                    s.wait(&work)?;
                    let observed = if kind == "event" {
                        s.listen(&root, "value")?
                    } else {
                        work
                    };
                    let value = s.select_scoped(
                        &mut channels,
                        &branch,
                        &[Wrapped(OnTask(observed.clone()))],
                        |_, effect| {
                            assert_eq!(effect, &Selected::Task);
                            1
                        },
                    )?;
                    calls += if kind == "event" {
                        serde_json::from_value::<i32>(s.wait(&observed)?)?
                    } else {
                        value
                    };
                }
                Ok(json!(calls))
            })?;
            assert_eq!(output(&r), json!(1));
        }
    }
    Ok(())
}
#[test]
fn stop_event_beats_idle_channel_and_outstanding_timer() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let timer = s.timer(&root, Duration::from_secs(3600))?;
        let stop = s.listen(&root, "stop")?;
        let mut channels = Selections::<i32>::default();
        let port = channels.channel(0);
        let branch = channels.scope();
        let index = s.select_scoped(
            &mut channels,
            &branch,
            &[Receive(port), OnTask(stop.clone()), OnTask(timer)],
            |index, _| index,
        )?;
        if index == 1 {
            assert_eq!(s.wait(&stop)?, json!("requested"));
        }
        let label = ["channel", "stop", "timer"][index];
        Ok(json!(label))
    };
    assert!(matches!(
        only(&run(start(), 0, flow)?),
        Action::CreateTimer(_)
    ));
    let mut h = start();
    h.extend([turn(), raised("stop", r#""requested""#)]);
    let r = run(h, 2, flow)?;
    let Action::CompleteOrchestration(e) = action(r.actions.last().unwrap()) else {
        panic!("{r:?}")
    };
    assert_eq!(
        e.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert_eq!(e.result.as_deref(), Some(r#""stop""#));
    Ok(())
}
#[test]
fn channel_select_carries_only_the_event_after_the_timer() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let timer = s.timer(&root, Duration::from_secs(3600))?;
        let work = s.listen(&root, "work")?;
        let mut local = Selections::<i32>::default();
        let branch = local.scope();
        let winner = s.select_scoped(
            &mut local,
            &branch,
            &[OnTask(timer), OnTask(work)],
            |i, _| i,
        )?;
        assert_eq!(winner, 0);
        drop(s);
        ctx.continue_as_new(ContinueAsNew {
            input: Some(json!(1)),
            keep_events: true,
            ..Default::default()
        })?;
        Ok(Value::Null)
    };
    assert!(matches!(
        only(&run(start(), 0, flow)?),
        Action::CreateTimer(_)
    ));
    let mut h = start();
    let trailing = raised("work", "1");
    h.extend([timer_created(), turn(), fired(), trailing.clone()]);
    let r = run(h, 3, flow)?;
    assert_eq!(
        end(&r, OrchestrationStatus::ContinuedAsNew).carryover_events,
        [trailing]
    );
    Ok(())
}
#[test]
fn read_only_entity_preserves_absence_and_raw_state() -> Result<()> {
    use durabletask::entity_dispatch::EntityRegistry;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    for state in [None, Some("42")] {
        let mut registry = EntityRegistry::default();
        let invoked = Arc::new(AtomicBool::new(false));
        let called = invoked.clone();
        registry.register("counter", move |ctx| {
            assert_eq!(ctx.has_state(), state.is_some());
            assert_eq!(ctx.raw_state(), state);
            called.store(true, Ordering::SeqCst);
            let absent: Option<i32> = None;
            Ok(absent)
        })?;
        let r = registry.execute(
            EntityBatchRequest {
                instance_id: "@counter@key".into(),
                entity_state: state.map(str::to_owned),
                operations: vec![OperationRequest {
                    operation: "get".into(),
                    request_id: "c0862ebd-81ac-416c-85cf-7fe5e1501281".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            String::new(),
        )?;
        assert!(!r.requires_state);
        assert!(invoked.load(Ordering::SeqCst));
        assert_eq!(r.results.len(), 1);
        let Some(operation_result::ResultType::Success(success)) = &r.results[0].result_type else {
            panic!("{r:?}")
        };
        assert_eq!(success.result, None);
        assert_eq!(r.entity_state.as_deref(), state);
    }
    Ok(())
}

use durabletask::{
    entity_locks::LockPhase, task_teardown::WaitGroup,
    wire::send_entity_message_action::EntityMessageType as EntityMessage,
};

struct PanicOutput;
impl serde::Serialize for PanicOutput {
    fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        panic!("result serialization panic")
    }
}

fn panic_end(response: &OrchestratorResponse, expected: &str, id: i32) {
    let last = response.actions.last().unwrap();
    assert_eq!(last.id, id);
    let Action::CompleteOrchestration(end) = action(last) else {
        panic!("{response:?}")
    };
    assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
    assert!(end.carryover_events.is_empty());
    assert!(end.result.is_none());
    let failure = end.failure_details.as_ref().unwrap();
    assert_eq!(failure.error_type, "OrchestratorPanic");
    assert!(failure.error_message.contains(expected), "{failure:?}");
    assert!((1..=16384).contains(&failure.stack_trace.as_ref().unwrap().len()));
    assert!(failure.inner_failure.is_none() && failure.properties.is_empty());
}

#[test]
fn finalization_preserves_work_without_reentering_failure_callbacks() -> Result<()> {
    for stage in [
        "result",
        "rollover",
        "converter",
        "provider",
        "checkpoint",
        "suspended",
    ] {
        let mut h = start();
        if stage == "suspended" {
            h.push(event(-1, Event::ExecutionSuspended(Default::default())));
        }
        h.extend([raised("unconsumed", "1"), turn()]);
        let calls = Cell::new(0);
        let flow = Flow(|ctx: &mut Context<'_>| {
            ctx.finalize_go(
                |ctx| {
                    ctx.schedule_activity("first", &ActivityCall::default())?;
                    match stage {
                        "rollover" => ctx.continue_typed(&PanicOutput, true)?,
                        "provider" => {
                            ctx.continue_typed(&"unused", true)?;
                            bail!("handler failed")
                        }
                        "checkpoint" | "suspended" => {
                            ctx.wait_event("never")?;
                        }
                        _ => {}
                    }
                    Ok(PanicOutput)
                },
                |value| {
                    if stage == "converter" {
                        panic!("converter panic")
                    }
                    Ok(serde_json::to_value(value)?)
                },
                |_| {
                    calls.set(calls.get() + 1);
                    panic!("failure provider panic")
                },
            )
        });
        let response = Turn::new(
            request(vec![], h),
            Limits {
                max_history_events: 3,
                ..Default::default()
            },
        )
        .on_limit(&|_| checkpoint_value(PanicOutput))
        .replay(&flow)?
        .response;
        assert_eq!(calls.get(), usize::from(stage == "provider"));
        assert_eq!(response.actions.len(), 2);
        assert!(matches!(action(&response.actions[0]),Action::ScheduleTask(a) if a.name=="first"));
        panic_end(
            &response,
            match stage {
                "provider" => "failure provider panic",
                "converter" => "converter panic",
                _ => "result serialization panic",
            },
            1,
        );
    }
    Ok(())
}

fn entity_run(
    events: &[HistoryEvent],
    cut: usize,
    flow: impl Fn(&mut Context<'_>) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    let mut req = request(events[..cut].to_vec(), events[cut..].to_vec());
    req.entity_parameters = Some(OrchestratorEntityParameters {
        entity_message_reorder_window: Some(Default::default()),
    });
    replay_turn(&Flow(flow), req)
}
fn members() -> Result<[EntityId; 2]> {
    Ok([
        EntityId::new("counter", "a")?,
        EntityId::new("counter", "b")?,
    ])
}
fn entity_message(action_record: &OrchestratorAction) -> &EntityMessage {
    let Action::SendEntityMessage(msg) = action(action_record) else {
        panic!("{action_record:?}")
    };
    msg.entity_message_type.as_ref().unwrap()
}
fn acquisition(
    flow: impl Fn(&mut Context<'_>) -> Result<Value>,
) -> Result<(Vec<HistoryEvent>, String)> {
    let mut h = start();
    let first = entity_run(&h, 0, flow)?;
    assert_eq!(first.actions.len(), 1);
    assert_eq!(first.actions[0].id, 0);
    let EntityMessage::EntityLockRequested(lock) = entity_message(&first.actions[0]) else {
        panic!("{first:?}")
    };
    h.push(event(0, Event::EntityLockRequested(lock.clone())));
    Ok((h, lock.critical_section_id.clone()))
}
fn granted(section: &str) -> HistoryEvent {
    event(
        -1,
        Event::EntityLockGranted(EntityLockGrantedEvent {
            critical_section_id: section.into(),
        }),
    )
}
fn release_record(a: &OrchestratorAction, id: i32, section: &str, key: &str) -> HistoryEvent {
    assert_eq!(a.id, id);
    let EntityMessage::EntityUnlockSent(unlock) = entity_message(a) else {
        panic!("{a:?}")
    };
    assert_eq!(unlock.critical_section_id, section);
    assert_eq!(unlock.target_instance_id.as_deref(), Some(key));
    event(id, Event::EntityUnlockSent(unlock.clone()))
}

#[test]
fn rollover_panic_releases_the_granted_section_before_failure() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        ctx.finalize_go(
            |ctx| {
                let mut scopes = Scopes::new(ctx)?;
                scopes.lock_entities(
                    &scopes.root(),
                    &[EntityId::new("counter", "locked")?],
                    None,
                )?;
                drop(scopes);
                ctx.schedule_activity("first", &ActivityCall::default())?;
                ctx.continue_typed(&PanicOutput, true)?;
                Ok(Value::Null)
            },
            Ok,
            |_| panic!("unexpected provider"),
        )
    };
    let (mut h, section) = acquisition(flow)?;
    let mut missing_marker = start();
    missing_marker.push(granted(&section));
    assert!(entity_run(&missing_marker, 2, flow).is_err());
    h.extend([granted(&section), raised("unconsumed", "1")]);
    let response = entity_run(&h, 3, flow)?;
    assert_eq!(response.actions.len(), 3);
    assert!(matches!(action(&response.actions[0]),Action::ScheduleTask(a) if a.name=="first"));
    release_record(&response.actions[1], 2, &section, "@counter@locked");
    panic_end(&response, "result serialization panic", 3);
    Ok(())
}

fn answered(request_id: &str) -> HistoryEvent {
    event(
        -1,
        Event::EntityOperationCompleted(EntityOperationCompletedEvent {
            request_id: request_id.into(),
            output: Some("5".into()),
        }),
    )
}
// The same call with every other field changed.
fn other_call(call: &EntityOperationCalledEvent) -> EntityOperationCalledEvent {
    EntityOperationCalledEvent {
        operation: "other".into(),
        input: Some(r#"{ "a" : 2 }"#.into()),
        target_instance_id: Some("@counter@b".into()),
        scheduled_time: Some(stamp(60)),
        ..call.clone()
    }
}

// Go finds a recorded call or signal by action ID and request ID only.
#[test]
fn changed_entity_sends_match_by_request_id() -> Result<()> {
    let mut enabled = request(vec![], start());
    enabled.entity_parameters = Some(OrchestratorEntityParameters {
        entity_message_reorder_window: Some(Default::default()),
    });
    let locks = durabletask::entity_locks::EntityLocks::new(&enabled)?;
    let flow = |ctx: &mut Context<'_>| {
        let [a, _] = members()?;
        ctx.go_signal_entity_at(&locks, &a, "add", Some(&json!(1)), Some(stamp(30)))?;
        ctx.go_send_event("peer", "go", &7)?;
        ctx.call_entity(&a, "get", Some(&json!({"a": 1})))
    };
    let first = entity_run(&start(), 0, flow)?;
    let [signal, send, call] = first.actions.as_slice() else {
        panic!("{first:?}")
    };
    let EntityMessage::EntityOperationSignaled(signal) = entity_message(signal) else {
        panic!("{first:?}")
    };
    let EntityMessage::EntityOperationCalled(call) = entity_message(call) else {
        panic!("{first:?}")
    };
    assert!(matches!(action(send), Action::SendEvent(_)));
    let signaled = EntityOperationSignaledEvent {
        operation: "other".into(),
        input: None,
        target_instance_id: Some("@counter@b".into()),
        scheduled_time: None,
        ..signal.clone()
    };
    let sent = EventSentEvent {
        instance_id: "peer".into(),
        name: "go".into(),
        input: Some("7".into()),
    };
    let records = [
        Event::EntityOperationSignaled(signaled.clone()),
        Event::EventSent(sent.clone()),
        Event::EntityOperationCalled(other_call(call)),
    ];
    let replayed = |at: usize, changed: Event| {
        let mut h = start();
        let mut records = records.clone();
        records[at] = changed;
        h.extend(records.into_iter().zip(0..).map(|(e, id)| event(id, e)));
        h.extend([turn(), answered(&call.request_id)]);
        entity_run(&h, 5, flow)
    };
    assert_eq!(output(&replayed(0, records[0].clone())?), json!(5));
    let unknown = || "unknown".to_owned();
    for (at, wrong) in [
        (0, Event::TimerCreated(Default::default())),
        (
            0,
            Event::EntityOperationCalled(EntityOperationCalledEvent {
                request_id: signal.request_id.clone(),
                ..Default::default()
            }),
        ),
        (
            0,
            Event::EntityOperationSignaled(EntityOperationSignaledEvent {
                request_id: unknown(),
                ..signaled.clone()
            }),
        ),
        (1, Event::TaskScheduled(Default::default())),
        (
            1,
            Event::EventSent(EventSentEvent {
                input: None,
                ..sent.clone()
            }),
        ),
        (2, Event::TaskScheduled(Default::default())),
        (
            2,
            Event::EntityOperationSignaled(EntityOperationSignaledEvent {
                request_id: call.request_id.clone(),
                ..Default::default()
            }),
        ),
        (
            2,
            Event::EntityOperationCalled(EntityOperationCalledEvent {
                request_id: unknown(),
                ..call.clone()
            }),
        ),
    ] {
        let kind = format!("{at} {wrong:?}");
        assert!(replayed(at, wrong).is_err(), "{kind}");
    }
    Ok(())
}

// A changed call in a critical section must not change which entities are locked.
#[test]
fn a_changed_locked_call_releases_the_requested_section() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let (root, ids) = (s.root(), members()?);
        s.lock_entities(&root, &ids, None)?;
        s.call_entity(&root, &ids[0], "get", None)
    };
    let (mut h, section) = acquisition(flow)?;
    h.push(granted(&section));
    let waiting = entity_run(&h, 3, flow)?;
    assert_eq!(waiting.actions.len(), 1);
    let EntityMessage::EntityOperationCalled(call) = entity_message(&waiting.actions[0]) else {
        panic!("{waiting:?}")
    };
    h.push(event(1, Event::EntityOperationCalled(other_call(call))));
    h.push(answered(&call.request_id));
    let r = entity_run(&h, 5, flow)?;
    assert_eq!(r.actions.len(), 3);
    release_record(&r.actions[0], 2, &section, "@counter@a");
    release_record(&r.actions[1], 3, &section, "@counter@b");
    let Action::CompleteOrchestration(end) = action(&r.actions[2]) else {
        panic!("{r:?}")
    };
    assert_eq!(end.result.as_deref(), Some("5"));
    Ok(())
}

#[test]
fn failed_root_unloads_child_and_unlocks_each_entity_once() -> Result<()> {
    let cleanup = Rc::new(Cell::new(0));
    let flow = |ctx: &mut Context<'_>| {
        let marker = cleanup.clone();
        ctx.task_scope(|s| {
            s.spawn(move |child| {
                let token = child.lock_entities(&members()?)?;
                child.listen(
                    "never",
                    |_, _| bail!("unexpected delivery"),
                    move |child| {
                        if child
                            .unlock_entities(token)
                            .unwrap_err()
                            .is::<TaskBlocked>()
                        {
                            marker.set(marker.get() + 1);
                        }
                        Ok(())
                    },
                )?;
                Ok(())
            })?;
            s.wait_event("finish")?;
            bail!("root failure")
        })
    };
    let (mut h, section) = acquisition(flow)?;
    h.extend([granted(&section), raised("finish", "null")]);
    let r = entity_run(&h, 3, flow)?;
    assert_eq!(cleanup.get(), 1);
    assert_eq!(r.actions.len(), 3);
    release_record(&r.actions[0], 1, &section, "@counter@a");
    release_record(&r.actions[1], 2, &section, "@counter@b");
    let Action::CompleteOrchestration(end) = action(&r.actions[2]) else {
        panic!("{r:?}")
    };
    assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
    assert_eq!(
        end.failure_details.as_ref().unwrap().error_message,
        "root failure"
    );
    Ok(())
}

#[test]
fn abandoned_lock_drains_during_activity_and_replays_recorded_unlocks() -> Result<()> {
    let phase = Cell::new(None);
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let child = s.child(&root)?;
        let ids = members()?;
        match s.lock_entities(&child, &ids, Some("cancel")) {
            Err(e) if e.is::<Canceled>() => {}
            Err(e) => return Err(e),
            Ok(_) => bail!("cancellation lost"),
        }
        assert_eq!(s.pending_waits(), 0);
        assert!(s.lock_entities(&root, &ids, None).is_err());
        assert!(s.sub_orchestration(&root, "forbidden").is_err());
        assert!(s.call_entity(&root, &ids[0], "get", None).is_err());
        drop(s);
        assert_eq!(ctx.lock_phase(), Some(LockPhase::Draining));
        let retry = RetryOptions::sub_orchestration(&RetryPolicy {
            initial_retry_interval_ns: 1,
            ..Default::default()
        })?;
        let forbidden = ctx.call_with_retry("forbidden", None, &retry);
        assert!(
            forbidden
                .unwrap_err()
                .to_string()
                .contains("critical section")
        );
        let result = ctx.call_activity("first", &ActivityCall::default(), None);
        phase.set(ctx.lock_phase());
        result?;
        Ok(json!(ctx.lock_phase().is_none()))
    };
    let (mut h, section) = acquisition(flow)?;
    h.push(raised("cancel", "null"));
    let second = entity_run(&h, 3, flow)?;
    assert!(matches!(only(&second),Action::ScheduleTask(a) if a.name=="first"));
    assert_eq!(second.actions[0].id, 1);
    assert_eq!(phase.get(), Some(LockPhase::Draining));
    h.push(scheduled(1, "first"));
    let mut late = h.clone();
    late.extend([granted(&section), granted(&section)]);
    for cut in [h.len(), late.len()] {
        let r = entity_run(&late, cut, flow)?;
        assert_eq!(r.actions.len(), 2);
        assert_eq!(phase.get(), None);
        let mut released = h.clone();
        released.extend([
            granted(&section),
            release_record(&r.actions[0], 2, &section, "@counter@a"),
            release_record(&r.actions[1], 3, &section, "@counter@b"),
        ]);
        let old = released.len();
        released.push(granted(&section));
        assert!(entity_run(&released, old, flow)?.actions.is_empty());
        released[old] = done(1, "null");
        let last = entity_run(&released, old, flow)?;
        assert_eq!(output(&last), json!(true));
        assert_eq!(last.actions[0].id, 4);
    }
    Ok(())
}

#[test]
fn canceled_acquisition_consumes_ids_without_blocking_child_replay() -> Result<()> {
    let next = std::cell::RefCell::new(Vec::new());
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let child = s.child(&root)?;
        let cancel = child.clone();
        s.enqueue(&root, move |s| s.cancel(&cancel))?;
        assert!(
            s.lock_entities(&child, &members()?, None)
                .unwrap_err()
                .is::<Canceled>()
        );
        assert_eq!(s.pending_waits(), 0);
        drop(s);
        assert_eq!(ctx.lock_phase(), None);
        next.borrow_mut().push(ctx.new_guid()?);
        let mut s = Scopes::new(ctx)?;
        s.sub_orchestration(&s.root(), "child")?;
        drop(s);
        ctx.wait_event("finish")?;
        Ok(json!("done"))
    };
    let mut h = start();
    let r = entity_run(&h, 0, flow)?;
    let Action::CreateSubOrchestration(c) = only(&r) else {
        panic!("{r:?}")
    };
    assert_eq!(r.actions[0].id, 1);
    h.push(event(
        1,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: c.instance_id.clone(),
            name: c.name.clone(),
            input: c.input.clone(),
            version: c.version.clone(),
            ..Default::default()
        }),
    ));
    assert!(entity_run(&h, 3, flow)?.actions.is_empty());
    h.push(event(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 1,
            ..Default::default()
        }),
    ));
    assert!(entity_run(&h, 3, flow)?.actions.is_empty());
    h.push(raised("finish", "null"));
    let r = entity_run(&h, 4, flow)?;
    assert_eq!(output(&r), json!("done"));
    assert_eq!(r.actions[0].id, 2);
    let baseline = run(start(), 0, |ctx| {
        let _first = ctx.new_guid()?;
        Ok(json!(ctx.new_guid()?))
    })?;
    assert_eq!(
        json!(*next.borrow()),
        Value::Array(vec![output(&baseline); 4])
    );
    Ok(())
}

#[test]
fn forced_cleanup_cannot_acquire_or_reserve_a_sequence() -> Result<()> {
    let checked = Rc::new(Cell::new(false));
    let r = entity_run(&start(), 0, |ctx| {
        let checked = checked.clone();
        ctx.task_scope(|s| {
            s.set_status("live")?;
            s.defer(move |child| {
                let before = child.progress();
                let lock = child.lock_entities(&members()?).unwrap_err();
                let seq = child.reserve_sequence().unwrap_err();
                checked.set(
                    lock.is::<TaskBlocked>()
                        && seq.is::<TaskBlocked>()
                        && before == child.progress(),
                );
                Ok(())
            })?;
            s.wait_event("pending")
        })
    })?;
    assert!(checked.get());
    assert!(r.actions.is_empty());
    assert_eq!(r.custom_status.as_deref(), Some("live"));
    Ok(())
}

#[test]
fn approval_beats_timer_and_cancels_the_timer_scope() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let child = s.child(&root)?;
        let approval = s.listen(&root, "approval")?;
        let timer = s.timer(&child, Duration::from_secs(3600))?;
        if s.when_any(&[approval.clone(), timer.clone()])? == 1 {
            return Ok(json!("timeout"));
        }
        s.cancel(&child)?;
        s.run_ready()?;
        assert!(s.wait(&timer).unwrap_err().is::<Canceled>());
        s.wait(&approval)
    };
    let first = run(start(), 0, flow)?;
    assert!(matches!(only(&first),Action::CreateTimer(t) if t.fire_at==Some(stamp(3600))));
    let mut h = start();
    h.extend([
        timer_created(),
        turn(),
        raised("approval", r#""approved""#),
        fired(),
    ]);
    assert_eq!(output(&run(h, 3, flow)?), json!("approved"));
    Ok(())
}

#[test]
fn signals_join_before_wide_fanout_and_reverse_order_completion() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        let signals = Rc::new(std::cell::RefCell::new([0_i32; 15]));
        ctx.task_scope(|s| {
            let group = WaitGroup::default();
            for i in 0..15 {
                group.add()?;
                let done = group.clone();
                let values = signals.clone();
                s.listen(
                    &format!("signal-{i:02}"),
                    move |_, value| {
                        values.borrow_mut()[i] = serde_json::from_value(value)?;
                        Ok(())
                    },
                    move |_| done.done(),
                )?;
            }
            s.wait_group(&group)?;
            Ok(Value::Null)
        })?;
        let mut scopes = Scopes::new(ctx)?;
        let mut work = ActivityBatch::default();
        let root = scopes.root();
        for i in 0..32 {
            let mut call = ActivityCall::default();
            call.input = Some(i.to_string());
            work.spawn(&mut scopes, &root, "activity", call)?;
        }
        let results = work.join(&mut scopes)?;
        let values = *signals.borrow();
        Ok(json!({"Signals":values,"Sum":values.iter().sum::<i32>(),"FanOut":results.len()}))
    };
    let mut h = start();
    assert!(run(h.clone(), 0, flow)?.actions.is_empty());
    h.push(turn());
    for i in 0..15 {
        h.push(raised(&format!("signal-{i:02}"), &(i + 1).to_string()));
    }
    let scheduled_turn = run(h.clone(), 2, flow)?;
    assert_eq!(scheduled_turn.actions.len(), 32);
    for (id, a) in (0..32).zip(scheduled_turn.actions) {
        assert_eq!(a.id, id);
        let Action::ScheduleTask(task) = action(&a) else {
            panic!("{a:?}")
        };
        assert_eq!(task.name, "activity");
        assert_eq!(task.input, Some(id.to_string()));
        h.push(event(
            id,
            Event::TaskScheduled(TaskScheduledEvent {
                name: "activity".into(),
                input: Some(id.to_string()),
                ..Default::default()
            }),
        ));
    }
    let cut = h.len();
    h.push(turn());
    h.extend((1..32).rev().map(|id| done(id, "null")));
    assert!(run(h.clone(), cut, flow)?.actions.is_empty());
    h.push(done(0, "null"));
    assert_eq!(
        output(&run(h, cut, flow)?),
        json!({"Signals":(1..=15).collect::<Vec<_>>(),"Sum":120,"FanOut":32})
    );
    Ok(())
}

#[test]
fn blocked_channel_unloads_before_rollover_carries_trailing_work() -> Result<()> {
    let flow = |ctx: &mut Context<'_>| {
        ctx.task_scope(|s| {
            let channel = s.channel("work")?;
            s.listen_channel(&channel, |_, _| bail!("late delivery"), |_| Ok(()))?;
            s.timer(Duration::from_secs(3600))?;
            s.continue_as_new(ContinueAsNew {
                input: Some(json!(1)),
                keep_events: true,
                ..Default::default()
            })?;
            Ok(Value::Null)
        })
    };
    assert!(matches!(
        only(&run(start(), 0, flow)?),
        Action::CreateTimer(_)
    ));
    let mut h = start();
    let trailing = raised("work", "1");
    h.extend([timer_created(), turn(), fired(), trailing.clone()]);
    let r = run(h, 3, flow)?;
    assert_eq!(
        end(&r, OrchestrationStatus::ContinuedAsNew).carryover_events,
        [trailing]
    );
    Ok(())
}

#[test]
fn canceled_branch_unwinds_a_root_group_wait() -> Result<()> {
    let r = run(start(), 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let child = s.child(&root)?;
        let blocked = WaitGroup::default();
        blocked.add()?;
        let completed = WaitGroup::default();
        completed.add()?;
        completed.add()?;
        let done = completed.clone();
        s.enqueue(&child, move |s| {
            let result = s.wait_group(&blocked);
            done.done()?;
            assert!(result.as_ref().unwrap_err().is::<Canceled>());
            result
        })?;
        let done = completed.clone();
        s.enqueue(&root, move |s| {
            s.cancel(&child)?;
            done.done()
        })?;
        s.wait_group(&completed)?;
        Ok(json!(completed.is_done()))
    })?;
    assert_eq!(output(&r), json!(true));
    Ok(())
}

#[test]
fn local_send_and_receive_withdraw_before_parent_join() -> Result<()> {
    let r = run(start(), 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let child = s.child(&root)?;
        let local = Rc::new(std::cell::RefCell::new(Selections::default()));
        let tx = local.borrow_mut().channel(0);
        let rx = local.borrow_mut().channel(0);
        let group = WaitGroup::default();
        let count = Rc::new(Cell::new(0));
        for op in [Send(tx, 1), Receive(rx)] {
            group.add()?;
            let done = group.clone();
            let count = count.clone();
            let local = local.clone();
            s.enqueue(&child, move |s| {
                let err = s.rendezvous(&local, op).unwrap_err();
                assert!(err.is::<Canceled>());
                count.set(count.get() + 1);
                done.done()?;
                Err(err)
            })?;
        }
        let pending = local.clone();
        s.enqueue(&root, move |s| {
            assert_eq!(pending.borrow().pending(), 2);
            s.cancel(&child)
        })?;
        s.wait_group(&group)?;
        local.borrow().finish_local()?;
        Ok(json!(count.get()))
    })?;
    assert_eq!(output(&r), json!(2));
    Ok(())
}

#[test]
fn legacy_unversioned_children_accept_only_the_worker_default() -> Result<()> {
    use durabletask::{VersionMatch, worker_options::VersionPolicy};
    // Go accepts an explicit version that is equal to the default.
    for explicit in [None, Some("v2"), Some("v1")] {
        let mut registry = TaskRegistry::default();
        registry.add_orchestrator(
            "parent",
            "v1",
            &["activity"],
            Some(Box::new(move |ctx, _| {
                ctx.context
                    .schedule_activity("activity", &ActivityCall::default())?;
                let options = ChildOptions {
                    version: explicit.map(Into::into),
                    ..Default::default()
                };
                ctx.schedule_child("child", &options)?;
                Ok(Value::Null)
            })),
        )?;
        let mut executor = registry.executor();
        executor.policy = VersionPolicy::new(VersionMatch::Any, "", "v2");
        let mut h = start();
        let Some(Event::ExecutionStarted(e)) = &mut h[1].event_type else {
            unreachable!()
        };
        e.version = Some("v1".into());
        let fresh = executor.orchestrate(request(vec![], h.clone()))?;
        assert!(
            matches!(action(&fresh.actions[0]),Action::ScheduleTask(t) if t.version.as_deref()==Some("v1"))
        );
        assert!(
            matches!(action(&fresh.actions[1]),Action::CreateSubOrchestration(c) if c.version.as_deref()==explicit.or(Some("v2")))
        );
        h.extend([
            scheduled(0, "activity"),
            event(
                1,
                Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                    instance_id: "child-instance".into(),
                    name: "child".into(),
                    ..Default::default()
                }),
            ),
        ]);
        let replay = executor.orchestrate(request(h, vec![]));
        if explicit == Some("v1") {
            assert!(replay.is_err());
        } else {
            end(&replay?, OrchestrationStatus::Completed);
        }
    }
    Ok(())
}

#[test]
fn typed_activity_validation_stays_local_when_awaited() -> Result<()> {
    let r = run(start(), 0, |ctx| {
        let mut s = Scopes::new(ctx)?;
        let root = s.root();
        let task = s.start_typed_activity(&root, "activity", &BadInput)?;
        assert!(s.is_completed(&task)?);
        for _ in 0..2 {
            let error = s.wait(&task).unwrap_err();
            assert!(error.is::<InvalidArgument>());
            assert!(!error.is::<DurableError>());
            assert!(error.to_string().contains("bad option"));
        }
        Ok(Value::Null)
    })?;
    end(&r, OrchestrationStatus::Completed);
    assert_eq!(r.actions[0].id, 0);
    Ok(())
}

#[test]
fn registry_timer_interval_resets_to_three_days_and_rejects_negative() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(|ctx, _| {
            ctx.context.timer(Duration::from_secs(7 * 86400))?;
            Ok(Value::Null)
        })),
    )?;
    for (interval, seconds) in [(0, 3 * 86400), (3_600_000_000_000, 3600)] {
        let response = registry
            .executor()
            .with_maximum_timer_interval(1_000_000_000)
            .with_maximum_timer_interval(interval)
            .orchestrate(request(vec![], start()))?;
        assert!(
            matches!(only(&response),Action::CreateTimer(t) if t.fire_at==Some(stamp(seconds)))
        );
    }
    // Two hours in parts of one. An event wait uses the same parts. A scoped
    // timer has one part and must not end at the first part of a split delay.
    const HOUR: Duration = Duration::from_secs(3600);
    let mut waits = TaskRegistry::default();
    waits.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(|ctx, _| {
            let won = ctx.context.wait_any_event(&["go"], 2 * HOUR)?;
            Ok(json!(won.is_none()))
        })),
    )?;
    let mut scoped = TaskRegistry::default();
    scoped.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(|ctx, _| {
            let mut s = Scopes::new(ctx.context)?;
            let timer = s.timer(&s.root(), 2 * HOUR)?;
            s.wait(&timer)
        })),
    )?;
    let serve = |registry: &TaskRegistry, part: i64| {
        let mut clock = turn();
        clock.timestamp = Some(stamp(part));
        let fire_at = Some(stamp(part));
        let created = event(0, Event::TimerCreated(TimerCreatedEvent { fire_at }));
        let fired = TimerFiredEvent {
            timer_id: 0,
            fire_at,
        };
        let new = vec![created, clock, event(-1, Event::TimerFired(fired))];
        registry
            .executor()
            .with_maximum_timer_interval(3_600_000_000_000)
            .orchestrate(request(start(), new))
    };
    let next = serve(&waits, 3600)?;
    assert!(matches!(only(&next),Action::CreateTimer(t) if t.fire_at==Some(stamp(7200))));
    end(&serve(&waits, 7200)?, OrchestrationStatus::Completed);
    assert!(serve(&scoped, 3600).is_err());
    end(&serve(&scoped, 7200)?, OrchestrationStatus::Completed);
    assert!(
        std::panic::catch_unwind(|| {
            let registry = TaskRegistry::default();
            let _ = registry
                .executor()
                .with_maximum_timer_interval(-1_000_000_000);
        })
        .is_err()
    );
    Ok(())
}

use durabletask::{
    entity_dispatch::{EntityBatch, EntityDispatcher},
    python_codec::{DataConverter, Decoded},
    tracing::SpanContext,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

// An opaque payload makes accidental use of the JSON parser observable.
struct Binary;
impl DataConverter<Value> for Binary {
    fn serialize(&self, value: Option<&Value>) -> Result<Option<String>> {
        use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
        value
            .map(|v| Ok(STANDARD_NO_PAD.encode(serde_json::to_vec(v)?)))
            .transpose()
    }
    fn deserialize(&self, raw: Option<&str>) -> Result<Decoded<Value>> {
        use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
        match raw {
            Some(s) => self.coerce(serde_json::from_slice(&STANDARD_NO_PAD.decode(s)?)?),
            None => Ok(Decoded::Absent),
        }
    }
    fn coerce(&self, value: Value) -> Result<Decoded<Value>> {
        Ok(Decoded::Typed(value))
    }
}
fn opaque(n: i32) -> Result<Option<String>> {
    Binary.serialize(Some(&json!({"Value":n})))
}
fn opaque_start(n: i32) -> Result<Vec<HistoryEvent>> {
    let mut h = start();
    let Some(Event::ExecutionStarted(e)) = &mut h[1].event_type else {
        unreachable!()
    };
    e.input = opaque(n)?;
    Ok(h)
}

#[test]
fn executor_codec_controls_start_status_activity_event_output_and_rollover() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "",
        &["activity"],
        Some(Box::new(|ctx, input| {
            let n = serde_json::from_value::<i32>(input["Value"].clone())?;
            match n {
                1 => {
                    ctx.set_status_value(&json!({"Value":2}))?;
                    ctx.schedule_activity("activity", &json!({"Value":3}))?;
                    Ok(json!({"Value":4}))
                }
                0 => ctx.wait_event("signal"),
                _ => {
                    ctx.context.continue_typed(&json!({"Value":n+1}), true)?;
                    Ok(Value::Null)
                }
            }
        })),
    )?;
    let exec = registry.executor().with_data_converter(&Binary);
    let r = exec.orchestrate(request(vec![], opaque_start(1)?))?;
    assert_eq!(r.custom_status, opaque(2)?);
    assert_eq!(r.actions.len(), 2);
    let Action::ScheduleTask(a) = action(&r.actions[0]) else {
        panic!("{r:?}")
    };
    assert_eq!(a.input, opaque(3)?);
    let Action::CompleteOrchestration(e) = action(&r.actions[1]) else {
        panic!("{r:?}")
    };
    assert_eq!(
        e.orchestration_status,
        OrchestrationStatus::Completed as i32
    );
    assert_eq!(e.result, opaque(4)?);
    let mut past = opaque_start(1)?;
    past.push(event(
        0,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "activity".into(),
            input: opaque(3)?,
            ..Default::default()
        }),
    ));
    assert_eq!(
        end(
            &exec.orchestrate(request(past, vec![]))?,
            OrchestrationStatus::Completed
        )
        .result,
        opaque(4)?
    );
    let untouched = raised("other", "!unread");
    let next = exec.orchestrate(request(opaque_start(10)?, vec![untouched.clone()]))?;
    let continued = end(&next, OrchestrationStatus::ContinuedAsNew);
    assert_eq!(continued.result, opaque(11)?);
    assert_eq!(
        continued.carryover_events.as_slice(),
        std::slice::from_ref(&untouched)
    );
    let r = exec.orchestrate(request(
        opaque_start(0)?,
        vec![untouched, raised("signal", &opaque(20)?.unwrap())],
    ))?;
    assert_eq!(end(&r, OrchestrationStatus::Completed).result, opaque(20)?);
    let plain = registry
        .executor()
        .orchestrate(request(vec![], opaque_start(1)?))?;
    end(&plain, OrchestrationStatus::Failed);
    Ok(())
}

fn counter_request() -> EntityBatchRequest {
    EntityBatchRequest {
        instance_id: "@counter@one".into(),
        operations: vec![OperationRequest {
            operation: "add".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn same_codec_crosses_activity_and_entity_state_boundaries() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_activity(
        "activity",
        "",
        Some(Box::new(|_, x| {
            Ok(json!({"Value":x["Value"].as_i64().unwrap()+1}))
        })),
    )?;
    registry.add_entity(
        "counter",
        Some(Box::new(|ctx| {
            let state = ctx.state::<Value>()?.unwrap();
            let input = ctx.input::<Value>()?;
            let n = state["Value"].as_i64().unwrap() + input["Value"].as_i64().unwrap();
            let updated = json!({"Value":n});
            ctx.set_state(&updated)?;
            // Plain JSON would break the typed start. Encoding the raw input again breaks the other.
            let start = StartNewOrchestrationAction {
                name: "consume".into(),
                input: Some("pre-encoded".into()),
                ..Default::default()
            };
            ctx.start_with_input(start.clone(), Some(&updated))?;
            ctx.start_orchestration(start)?;
            Ok(Some(updated))
        })),
    )?;
    let exec = registry.executor().with_data_converter(&Binary);
    let mut activity = activity_request(1);
    activity.name = "activity".into();
    activity.input = opaque(4)?;
    let completed = exec.activity(activity)?;
    assert_eq!(completed.result, opaque(5)?);
    let mut req = counter_request();
    req.entity_state = completed.result;
    req.operations[0].input = opaque(7)?;
    let r = exec.entity(req, "lease".into())?;
    assert_eq!(r.completion_token, "lease");
    assert_eq!(r.entity_state, opaque(12)?);
    let starts = r
        .actions
        .iter()
        .map(|action| {
            let Some(operation_action::OperationActionType::StartNewOrchestration(start)) =
                &action.operation_action_type
            else {
                panic!("missing workflow start")
            };
            start.input.clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(starts, [opaque(12)?, Some("pre-encoded".into())]);
    let Some(operation_result::ResultType::Success(result)) = &r.results[0].result_type else {
        panic!("{r:?}")
    };
    assert_eq!(result.result, opaque(12)?);
    Ok(())
}

#[test]
fn conversion_unwind_closes_the_entity_factory_once() -> Result<()> {
    struct Panics;
    impl DataConverter<Value> for Panics {
        fn serialize(&self, _: Option<&Value>) -> Result<Option<String>> {
            panic!("converter panic")
        }
        fn deserialize(&self, _: Option<&str>) -> Result<Decoded<Value>> {
            Ok(Decoded::Absent)
        }
        fn coerce(&self, v: Value) -> Result<Decoded<Value>> {
            Ok(Decoded::Typed(v))
        }
    }
    let mut registry = TaskRegistry::default();
    let closed = Arc::new(AtomicUsize::new(0));
    let count = closed.clone();
    registry.entities.register_factory("counter", move |_| {
        let count = count.clone();
        Ok(EntityBatch::new(|_| Ok(Some(1))).with_close(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }))
    })?;
    let batch = registry
        .executor()
        .with_data_converter(&Panics)
        .entity(counter_request(), String::new())?;
    let Some(operation_result::ResultType::Failure(failure)) = &batch.results[0].result_type else {
        panic!("converter panic must fail the operation")
    };
    let details = failure.failure_details.as_ref().unwrap();
    assert!(details.is_non_retriable);
    assert!(!details.error_message.contains("converter panic"));
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn dynamic_binding_collision_releases_batch_resources() -> Result<()> {
    let mut registry = TaskRegistry::default();
    let closed = Arc::new(AtomicUsize::new(0));
    let count = closed.clone();
    registry.entities.register_factory("counter", move |_| {
        let count = count.clone();
        bind_entity_batch::<i32>(
            &[("OPERATION", increment), ("Operation", increment)],
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
    })?;
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    let err = registry
        .executor()
        .entity(counter_request(), String::new())
        .unwrap_err();
    assert!(format!("{err:#}").contains("case-insensitive operation collision"));
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn remote_parent_scope_retains_host_lifetime_and_stays_out_of_replay() -> Result<()> {
    use durabletask::activity_context::ActivityLifetime;
    let mut registry = TaskRegistry::default();
    let (cancel, receiver) = tokio::sync::watch::channel(false);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let lifetime = ActivityLifetime {
        deadline: Some(deadline),
        cancellation: receiver.clone(),
    };
    registry.add_activity(
        "linked",
        "",
        Some(Box::new(move |ctx, _| {
            let remote = ctx.remote_parent().unwrap();
            assert_eq!(SpanContext::current().as_ref(), Some(remote));
            assert_eq!(remote.trace_id(), 0x0123456789abcdef0123456789abcdef);
            assert_eq!(remote.span_id(), 0x0123456789abcdef);
            assert_eq!(remote.trace_state(), Some("vendor=value"));
            assert!(remote.is_sampled());
            let host = ctx.lifetime().unwrap();
            assert_eq!(host.deadline, Some(deadline));
            assert!(host.cancellation.same_channel(&receiver));
            let nested = ActivityLifetime::current().unwrap();
            assert_eq!(nested.deadline, Some(deadline));
            assert!(nested.cancellation.same_channel(&receiver));
            assert_eq!(ctx.fields["host-only"], "retained");
            ctx.log("linked");
            Ok(json!("linked"))
        })),
    )?;
    registry.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(|ctx, _| {
            assert!(ctx.context.context_fields().is_empty());
            assert!(ActivityLifetime::current().is_none());
            assert!(SpanContext::current().is_none());
            let info = ctx.identity();
            Ok(json!([info.instance_id, info.name]))
        })),
    )?;
    let logs = Cell::new(0);
    let logger = |_: &str| logs.set(logs.get() + 1);
    let mut exec = registry.executor().with_activity_lifetime(&lifetime);
    exec.host
        .fields
        .insert("host-only".into(), "retained".into());
    exec.host.logger = Some(&logger);
    let mut req = activity_request(0);
    req.name = "linked".into();
    req.parent_trace_context = Some(TraceContext {
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
        trace_state: Some("vendor=value".into()),
        ..Default::default()
    });
    use durabletask::tracing::{Span, SpanOptions, Tracer};
    let exported = Arc::new(AtomicUsize::new(0));
    let writes = exported.clone();
    let tracer = Tracer::new(move |_: &Span| {
        writes.fetch_add(1, Ordering::SeqCst);
    });
    let outcome = tracer.in_span(SpanOptions::new("host"), |_| {
        let outer = SpanContext::current().unwrap();
        let response = exec.activity(req);
        assert_eq!(SpanContext::current(), Some(outer));
        assert!(ActivityLifetime::current().is_none());
        response
    })?;
    assert_eq!(outcome.result.as_deref(), Some(r#""linked""#));
    assert_eq!(exported.load(Ordering::SeqCst), 1);
    assert!(SpanContext::current().is_none());
    cancel.send(true)?;
    assert_eq!(
        output(&exec.orchestrate(request(vec![], start()))?),
        json!(["instance", "parent"])
    );
    assert_eq!(logs.get(), 1);
    Ok(())
}

#[test]
fn suspended_replays_drop_pending_and_deferred_child_captures() -> Result<()> {
    let mut registry = TaskRegistry::default();
    let references = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observations = references.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let blocked = attempts.clone();
    registry.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(move |ctx, _| {
            let blocked = blocked.clone();
            let live = Arc::new(());
            observations.lock().unwrap().push(Arc::downgrade(&live));
            ctx.context.task_scope(|s| {
                let pending = live.clone();
                s.listen(
                    "later",
                    move |_, _| {
                        drop(pending);
                        bail!("unexpected delivery")
                    },
                    |_| Ok(()),
                )?;
                s.defer(move |s| {
                    let err = s
                        .spawn(move |_| {
                            drop(live);
                            Ok(())
                        })
                        .unwrap_err();
                    if err.is::<TaskBlocked>() {
                        blocked.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(())
                })?;
                s.wait_event("never")
            })
        })),
    )?;
    let exec = registry.executor();
    for _ in 0..10_000 {
        assert!(
            exec.orchestrate(request(vec![], start()))?
                .actions
                .is_empty()
        );
        assert!(
            references
                .lock()
                .unwrap()
                .pop()
                .unwrap()
                .upgrade()
                .is_none()
        );
    }
    assert_eq!(attempts.load(Ordering::Relaxed), 10_000);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn event_sample_host_budget_outlives_the_durable_name_wait() -> Result<()> {
    let sample = ExternalEventTimeouts::default();
    assert_eq!(sample.host_timeout, Duration::from_secs(300));
    assert!(sample.host(std::future::pending::<()>()).await.is_err());
    let flow = |ctx: &mut Context<'_>| Ok(json!(sample.wait_for_name(ctx)?));
    let first = run(start(), 0, flow)?;
    assert!(matches!(only(&first),Action::CreateTimer(t) if t.fire_at==Some(stamp(30))));
    let mut h = start();
    h.extend([
        event(
            0,
            Event::TimerCreated(TimerCreatedEvent {
                fire_at: Some(stamp(30)),
            }),
        ),
        turn(),
        raised("Name", r#""Taylor""#),
    ]);
    assert_eq!(output(&run(h, 3, flow)?), json!("Taylor"));
    Ok(())
}

#[test]
fn go_metadata_round_trip_preserves_nested_failure_and_wire_payloads() -> Result<()> {
    let state = OrchestrationState {
        instance_id: "abc123".into(),
        name: "MyOrchestration".into(),
        orchestration_status: OrchestrationStatus::Terminated.into(),
        created_timestamp: Some(Timestamp {
            seconds: START,
            nanos: 123456789,
        }),
        last_updated_timestamp: Some(Timestamp {
            seconds: START + 60,
            nanos: 123456789,
        }),
        input: Some(r#""World""#.into()),
        output: Some(r#""Hello, World!""#.into()),
        failure_details: Some(TaskFailureDetails {
            error_type: "MyError".into(),
            error_message: "Kah-BOOOOM!!!".into(),
            stack_trace: Some("stack trace".into()),
            is_non_retriable: true,
            properties: [("attempt".into(), prost_types::Value::from(2.0))]
                .into_iter()
                .collect(),
            inner_failure: Some(Box::new(TaskFailureDetails {
                error_type: "InnerError".into(),
                error_message: "Fuse lit".into(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let bytes = state.to_go_metadata_json()?;
    let mut raw: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(raw["status"], "TERMINATED");
    assert_eq!(raw["failureDetails"]["innerFailure"]["type"], "InnerError");
    assert!(raw.get("serializedCustomStatus").is_none());
    assert_eq!(OrchestrationState::from_go_metadata_json(&bytes)?, state);
    raw.as_object_mut().unwrap().remove("createdAt");
    assert!(OrchestrationState::from_go_metadata_json(&serde_json::to_vec(&raw)?).is_err());
    Ok(())
}

fn increment(
    state: &mut i32,
    _: &mut durabletask::entity_dispatch::EntityContext<'_>,
) -> Result<Option<Value>> {
    *state += 1;
    Ok(Some(json!(*state)))
}
fn add_object(
    local: &mut i32,
    state: &mut i32,
    _: &durabletask::entity_dispatch::EntityContext<'_>,
) -> Result<Option<Value>> {
    *local += 1;
    *state += *local;
    Ok(Some(json!(*state)))
}
#[test]
fn static_method_collisions_fail_before_factory_creation() -> Result<()> {
    let methods: [(&str, EntityMethod<i32>); 2] =
        [("Operation", increment), ("OPERATION", increment)];
    let err = std::panic::catch_unwind(|| EntityDispatcher::from_methods(&methods))
        .err()
        .unwrap();
    assert_eq!(
        err.downcast_ref::<String>().unwrap(),
        "NewEntityFor found case-insensitive operation collision between OPERATION and Operation"
    );
    let started = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let opens = started.clone();
    let closes = closed.clone();
    let err = std::panic::catch_unwind(move || {
        let mut registry = TaskRegistry::default();
        registry.add_object_factory::<i32, i32, _>(
            "counter",
            &[("Operation", add_object), ("OPERATION", add_object)],
            move |_| {
                opens.fetch_add(1, Ordering::SeqCst);
                let closes = closes.clone();
                Ok((0, move || {
                    closes.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }))
            },
        )
    })
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<String>().unwrap(),
        "entity object found case-insensitive operation collision between OPERATION and Operation"
    );
    assert_eq!(started.load(Ordering::SeqCst), 0);
    assert_eq!(closed.load(Ordering::SeqCst), 0);

    let mut registry = TaskRegistry::default();
    let count = closed.clone();
    registry.add_object_factory::<i32, i32, _>("counter", &[("Add", add_object)], move |_| {
        let count = count.clone();
        Ok((0, move || {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }))
    })?;
    let mut req = counter_request();
    req.operations.push(OperationRequest {
        operation: "ADD".into(),
        ..Default::default()
    });
    let r = registry.executor().entity(req, String::new())?;
    assert_eq!(r.entity_state.as_deref(), Some("3"));
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn activity_await_decodes_recorded_output_and_aborts_panicking_rollover() -> Result<()> {
    struct BrokenOutput;
    impl DataConverter<Value> for BrokenOutput {
        fn serialize(&self, value: Option<&Value>) -> Result<Option<String>> {
            if value == Some(&json!({"Value":6})) {
                panic!("terminal conversion")
            }
            Binary.serialize(value)
        }
        fn deserialize(&self, raw: Option<&str>) -> Result<Decoded<Value>> {
            Binary.deserialize(raw)
        }
        fn coerce(&self, v: Value) -> Result<Decoded<Value>> {
            Binary.coerce(v)
        }
    }
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "",
        &["activity"],
        Some(Box::new(|ctx, input| {
            let output = ctx.call_activity("activity", &input, None)?;
            assert_eq!(output, json!({"Value":5}));
            ctx.schedule_activity("activity", &output)?;
            ctx.context.continue_typed(&json!({"Value":6}), true)?;
            Ok(Value::Null)
        })),
    )?;
    let mut past = opaque_start(4)?;
    past.push(event(
        0,
        Event::TaskScheduled(TaskScheduledEvent {
            name: "activity".into(),
            input: opaque(4)?,
            ..Default::default()
        }),
    ));
    let response = registry
        .executor()
        .with_data_converter(&BrokenOutput)
        .orchestrate(request(
            past,
            vec![done(0, &opaque(5)?.unwrap()), raised("unread", "opaque")],
        ))?;
    assert_eq!(response.actions.len(), 2);
    assert!(matches!(action(&response.actions[0]),Action::ScheduleTask(a) if a.input==opaque(5)?));
    panic_end(&response, "terminal conversion", 2);
    Ok(())
}

#[test]
fn completion_observer_expires_with_each_suspended_scheduler() -> Result<()> {
    let observed = std::cell::RefCell::new(None);
    let unloaded = Rc::new(Cell::new(0));
    for _ in 0..10_000 {
        let response = run(start(), 0, |ctx| {
            let count = unloaded.clone();
            ctx.task_scope(|scope| {
                let task = scope.new_task()?;
                let observer = scope.observe_completion(&task)?;
                assert!(!observer.is_completed()?);
                scope.resolve(&task, "42".into())?;
                assert!(observer.is_completed()?);
                assert_eq!(scope.await_task(&task)?, "42");
                observed.replace(Some(observer.clone()));
                scope.defer(move |cleanup| {
                    let error = observer.is_completed().unwrap_err();
                    if error
                        .to_string()
                        .contains("outside an orchestration coroutine")
                        && cleanup.spawn(|_| Ok(())).unwrap_err().is::<TaskBlocked>()
                    {
                        count.set(count.get() + 1);
                    }
                    Ok(())
                })?;
                scope.wait_event("never")
            })
        })?;
        assert!(response.actions.is_empty());
        let error = observed.take().unwrap().is_completed().unwrap_err();
        assert!(error.to_string().contains("outside orchestrator execution"));
    }
    assert_eq!(unloaded.get(), 10_000);
    Ok(())
}

#[test]
fn typed_entity_panic_reports_handler_and_rolls_back_before_next_operation() -> Result<()> {
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct PanickyEntity(i32);
    impl PanickyEntity {
        fn explode(
            &mut self,
            ctx: &mut durabletask::entity_dispatch::EntityContext<'_>,
        ) -> Result<Option<Value>> {
            self.0 += 10;
            ctx.set_state(self)?;
            panic!("reflected boom")
        }
    }
    let mut dispatcher = EntityDispatcher::<PanickyEntity>::default();
    dispatcher.task_method("Explode", PanickyEntity::explode)?;
    dispatcher.operation("read", |state, _| Ok(Some(state.0)))?;
    let mut registry = TaskRegistry::default();
    registry.entities.register_typed("panicky", dispatcher)?;
    let request = EntityBatchRequest {
        instance_id: "@panicky@key".into(),
        entity_state: Some("7".into()),
        operations: ["Explode", "read"]
            .map(|op| OperationRequest {
                operation: op.into(),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    };
    let result = registry.executor().entity(request, String::new())?;
    assert!(result.failure_details.is_none());
    let Some(operation_result::ResultType::Failure(failed)) = &result.results[0].result_type else {
        panic!("{result:?}")
    };
    let failure = failed.failure_details.as_ref().unwrap();
    assert_eq!(failure.error_type, "EntityOperationPanic");
    assert!(failure.error_message.contains("reflected boom"));
    let stack = failure.stack_trace.as_deref().unwrap();
    assert!(stack.contains("PanickyEntity::explode"), "{stack}");
    assert!(stack.lines().count() > 1);
    let Some(operation_result::ResultType::Success(read)) = &result.results[1].result_type else {
        panic!("{result:?}")
    };
    assert_eq!(read.result.as_deref(), Some("7"));
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    Ok(())
}

#[test]
fn inline_rewind_preserves_unknown_fields_and_successful_history_before_routing() -> Result<()> {
    use durabletask::{
        VersionMatch, task_registry::FailureStrategy, worker_options::VersionPolicy,
    };
    #[derive(Message)]
    struct Input {
        #[prost(string, tag = "1")]
        instance: String,
        #[prost(bytes = "vec", repeated, tag = "3")]
        past: Vec<Vec<u8>>,
        #[prost(message, repeated, tag = "4")]
        new: Vec<HistoryEvent>,
    }
    #[derive(Message)]
    struct Output {
        #[prost(message, repeated, tag = "2")]
        actions: Vec<RawAction>,
    }
    #[derive(Message)]
    struct RawAction {
        #[prost(message, optional, tag = "9")]
        rewind: Option<RawHistory>,
    }
    #[derive(Message)]
    struct RawHistory {
        #[prost(bytes = "vec", repeated, tag = "1")]
        events: Vec<Vec<u8>>,
    }
    let marker = event(
        -1,
        Event::ExecutionRewound(ExecutionRewoundEvent::default()),
    );
    let mut past = start();
    let Some(Event::ExecutionStarted(s)) = &mut past[1].event_type else {
        unreachable!()
    };
    s.tags.insert("tag".into(), "value".into());
    s.orchestration_instance.as_mut().unwrap().execution_id = Some("old".into());
    past.extend([
        scheduled(0, "good"),
        done(0, r#""kept""#),
        event(
            1,
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                instance_id: "successful-child".into(),
                name: "child".into(),
                ..Default::default()
            }),
        ),
        event(
            -1,
            Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                task_scheduled_id: 1,
                result: Some(r#""child-kept""#.into()),
            }),
        ),
        event(
            2,
            Event::TimerCreated(TimerCreatedEvent {
                fire_at: Some(stamp(0)),
            }),
        ),
        event(
            -1,
            Event::TimerFired(TimerFiredEvent {
                timer_id: 2,
                fire_at: Some(stamp(0)),
            }),
        ),
        event(
            -1,
            Event::GenericEvent(GenericEvent {
                data: Some("audit".into()),
            }),
        ),
        marker.clone(),
        scheduled(3, "bad"),
        event(
            -1,
            Event::TaskFailed(TaskFailedEvent {
                task_scheduled_id: 3,
                failure_details: Some(TaskFailureDetails {
                    error_message: "failed".into(),
                    ..Default::default()
                }),
            }),
        ),
        event(
            -1,
            Event::OrchestratorCompleted(OrchestratorCompletedEvent {}),
        ),
        event(
            -1,
            Event::ExecutionCompleted(ExecutionCompletedEvent {
                orchestration_status: OrchestrationStatus::Failed.into(),
                ..Default::default()
            }),
        ),
    ]);
    let mut input = Input {
        instance: "instance".into(),
        past: past.iter().map(Message::encode_to_vec).collect(),
        new: vec![turn(), marker],
    };
    let unknown = [0xa0, 0x06, 0x01];
    input.past[1].extend(unknown);
    input.past[3].extend(unknown);
    let original = input.encode_to_vec();
    let registry = TaskRegistry::default();
    let mut executor = registry.executor();
    executor.policy = VersionPolicy::new(VersionMatch::Strict, "2.0", "2.0");
    executor.mismatch = FailureStrategy::Reject;
    executor.missing_orchestrator = FailureStrategy::Reject;
    let limits = Limits {
        max_history_events: 1,
        max_events_per_turn: 1,
    };
    let mut previous = "old".to_owned();
    for _ in 0..2 {
        let bytes = executor.orchestrate_bytes(&original, limits)?;
        let response = OrchestratorResponse::decode(bytes.as_slice())?;
        assert_eq!(response.instance_id, "instance");
        assert!(response.custom_status.is_none() && response.num_events_processed.is_none());
        let Action::RewindOrchestration(rewind) = only(&response) else {
            panic!("{response:?}")
        };
        assert_eq!(response.actions[0].id, -1);
        let Some(Event::ExecutionStarted(s)) = &rewind.new_history[1].event_type else {
            unreachable!()
        };
        let id = s
            .orchestration_instance
            .as_ref()
            .unwrap()
            .execution_id
            .as_ref()
            .unwrap();
        assert_eq!(id.len(), 32);
        assert_eq!(uuid::Uuid::parse_str(id)?.get_version_num(), 4);
        assert_ne!(id, &previous);
        previous.clone_from(id);
        let mut expected = past[..10].to_vec();
        let Some(Event::ExecutionStarted(s)) = &mut expected[1].event_type else {
            unreachable!()
        };
        s.orchestration_instance.as_mut().unwrap().execution_id = Some(id.clone());
        expected.push(past[12].clone());
        expected.extend(input.new.clone());
        assert_eq!(rewind.new_history, expected);
        let raw = Output::decode(bytes.as_slice())?;
        let retained = &raw.actions[0].rewind.as_ref().unwrap().events;
        assert!(retained[1].ends_with(&unknown));
        assert_eq!(retained[3], input.past[3]);
        assert_eq!(original, input.encode_to_vec());
    }
    let decoded = OrchestratorRequest::decode(original.as_slice())?;
    assert!(matches!(
        only(&executor.orchestrate(decoded)?),
        Action::RewindOrchestration(_)
    ));
    input.new.insert(1, raised("unexpected", "null"));
    assert!(
        executor
            .orchestrate_bytes(&input.encode_to_vec(), limits)
            .unwrap_err()
            .to_string()
            .contains("exactly two")
    );
    let ordinary = request(vec![], start()).encode_to_vec();
    assert!(
        executor
            .orchestrate_bytes(&ordinary, limits)
            .unwrap_err()
            .to_string()
            .contains("history limit")
    );
    let mut registered = TaskRegistry::default();
    registered.add_orchestrator("parent", "", &[], Some(Box::new(|_, value| Ok(value))))?;
    let bytes = registered
        .executor()
        .orchestrate_bytes(&ordinary, Limits::default())?;
    assert_eq!(
        output(&OrchestratorResponse::decode(bytes.as_slice())?),
        json!(3)
    );
    Ok(())
}

#[test]
fn entity_executor_preserves_each_panicking_method_frame() -> Result<()> {
    use durabletask::{entity_dispatch::EntityContext, task_runtime::record_entity_panic};

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct PanickyEntity(i32);
    impl PanickyEntity {
        #[inline(never)]
        fn explode(&mut self, ctx: &mut EntityContext<'_>) -> Result<Option<Value>> {
            self.0 += 1;
            ctx.set_state(self)?;
            panic!("reflected boom")
        }
        #[inline(never)]
        fn rupture(&mut self, _: &mut EntityContext<'_>) -> Result<Option<Value>> {
            panic!("second failure")
        }
    }

    // Run the host hook in its own process so no other test sees it.
    const CHILD: &str = "DTS_PANIC_HOST";
    const NAME: &str = "entity_executor_preserves_each_panicking_method_frame";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .env_clear()
            .env(CHILD, "1")
            .args(["--exact", NAME, "--test-threads=1", "--show-output"])
            .output()?;
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && log.contains("entity hook verified"),
            "{log} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }
    let host = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        record_entity_panic();
        host(info);
    }));
    // Erase the function item type. A type-name label cannot meet the frame assertion.
    let methods: [(&str, EntityMethod<PanickyEntity>); 2] = [
        ("Explode", PanickyEntity::explode),
        ("Break", PanickyEntity::rupture),
    ];
    let mut dispatcher = EntityDispatcher::<PanickyEntity>::default();
    for (name, method) in methods {
        dispatcher.task_method(name, method)?;
    }
    dispatcher.operation("Read", |state, _| Ok(Some(state.0)))?;
    let mut registry = TaskRegistry::default();
    registry.entities.register_typed("panicky", dispatcher)?;
    let result = registry.executor().entity(
        EntityBatchRequest {
            instance_id: "@panicky@key".into(),
            operations: ["Explode", "Break", "Read"]
                .map(|operation| OperationRequest {
                    operation: operation.into(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        },
        "lease".into(),
    )?;
    assert_eq!(result.completion_token, "lease");
    assert!(result.failure_details.is_none());
    assert_eq!(result.results.len(), 3);
    for (index, message, method, other) in [
        (
            0,
            "reflected boom",
            "PanickyEntity::explode",
            "PanickyEntity::rupture",
        ),
        (
            1,
            "second failure",
            "PanickyEntity::rupture",
            "PanickyEntity::explode",
        ),
    ] {
        let Some(operation_result::ResultType::Failure(failed)) =
            &result.results[index].result_type
        else {
            panic!("{result:?}")
        };
        let details = failed.failure_details.as_ref().unwrap();
        assert_eq!(details.error_type, "EntityOperationPanic");
        assert!(details.error_message.contains(message));
        let trace = details.stack_trace.as_deref().expect("missing panic stack");
        // Rust demangles inherent methods as either Type::method or <path::Type>::method.
        let trace = trace.replace(">::", "::");
        assert!(
            trace
                .lines()
                .any(|line| line
                    .trim_start()
                    .split_once(':')
                    .is_some_and(
                        |(index, symbol)| index.parse::<usize>().is_ok() && symbol.contains(method)
                    )),
            "{trace}"
        );
        assert!(!trace.contains(other), "{trace}");
    }
    let Some(operation_result::ResultType::Success(read)) = &result.results[2].result_type else {
        panic!("{result:?}")
    };
    assert_eq!(read.result.as_deref(), Some("0"));
    assert_eq!(result.entity_state.as_deref(), Some("0"));
    println!("entity hook verified");
    Ok(())
}
