//! Python executor decisions at the boundary between committed and live history.
use anyhow::Result;
use durabletask::{
    Context, EntityId, PythonExecutor, ReplayLogLevel as Level, ReplaySafeLogger, Workflow,
    python_codec::{DEFAULT_DATA_CONVERTER, DataConverter, Decoded},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    time::Duration,
};

struct Flow<F>(F);

impl<F: Fn(&mut Context<'_>, Value) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "approval";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["dummy_activity", "say_hello"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("replay must not execute activities")
    }
}

fn stamp(offset: i64) -> Timestamp {
    Timestamp {
        seconds: 1_577_880_000 + offset,
        nanos: 0,
    }
}

fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(stamp(0)),
        event_type: Some(event),
    }
}

fn turn() -> HistoryEvent {
    record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
}

fn start(name: &str) -> HistoryEvent {
    record(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: name.into(),
            input: Some("42".into()),
            ..Default::default()
        }),
    )
}

fn initial() -> Vec<HistoryEvent> {
    vec![turn(), start("approval")]
}

fn request(past_events: Vec<HistoryEvent>, new_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "source".into(),
        past_events,
        new_events,
        ..Default::default()
    }
}

fn run(
    past: Vec<HistoryEvent>,
    new: Vec<HistoryEvent>,
    flow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    PythonExecutor::default().execute(&Flow(flow), request(past, new))
}

fn end(
    response: &OrchestratorResponse,
    count: usize,
    status: OrchestrationStatus,
) -> &CompleteOrchestrationAction {
    assert_eq!(response.actions.len(), count);
    let Some(Action::CompleteOrchestration(end)) =
        &response.actions[count - 1].orchestrator_action_type
    else {
        panic!("missing completion")
    };
    assert_eq!(end.orchestration_status, status as i32);
    end
}

fn failure(response: &OrchestratorResponse) -> &TaskFailureDetails {
    end(response, 1, OrchestrationStatus::Failed)
        .failure_details
        .as_ref()
        .unwrap()
}

#[test]
fn send_precedes_completion_and_uses_python_json() -> Result<()> {
    let response = run(vec![], initial(), |ctx, _| {
        let () = ctx.send_event(
            "target-instance",
            "Approval",
            Some(&json!({"approved":true,"approver":"Ada"})),
        )?;
        Ok(json!("sent"))
    })?;
    assert_eq!(
        end(&response, 2, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#""sent""#)
    );
    assert_eq!(response.actions[0].id, 1);
    let Some(Action::SendEvent(send)) = &response.actions[0].orchestrator_action_type else {
        panic!("missing send")
    };
    assert_eq!(
        send.instance.as_ref().unwrap().instance_id,
        "target-instance"
    );
    assert_eq!(send.name, "Approval");
    assert_eq!(
        send.data.as_deref(),
        Some(r#"{"approved": true, "approver": "Ada"}"#)
    );
    Ok(())
}

struct Upper;
impl DataConverter<Value> for Upper {
    fn serialize(&self, value: Option<&Value>) -> Result<Option<String>> {
        value
            .map(|v| Ok(serde_json::to_string(&v.as_str().unwrap().to_uppercase())?))
            .transpose()
    }
    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<Value>> {
        DEFAULT_DATA_CONVERTER.deserialize(data)
    }
    fn coerce(&self, value: Value) -> Result<Decoded<Value>> {
        DEFAULT_DATA_CONVERTER.coerce(value)
    }
}

#[test]
fn send_uses_executor_converter() -> Result<()> {
    let response = PythonExecutor::new(&Upper).execute(
        &Flow(|ctx: &mut Context<'_>, _| {
            ctx.send_event("target-instance", "Message", Some(&json!("hello")))?;
            Ok(Value::Null)
        }),
        request(vec![], initial()),
    )?;
    let Some(Action::SendEvent(send)) = &response.actions[0].orchestrator_action_type else {
        panic!("missing send")
    };
    assert_eq!(send.data.as_deref(), Some(r#""HELLO""#));
    Ok(())
}

#[test]
fn invalid_destinations_fail_without_sending() -> Result<()> {
    for (target, name, reason) in [
        ("", "Approval", "instance_id"),
        ("   ", "Approval", "instance_id"),
        ("@counter@1", "Approval", "reserved for entities"),
        ("target-instance", "", "event_name"),
        ("target-instance", "   ", "event_name"),
    ] {
        let response = run(vec![], initial(), |ctx, _| {
            ctx.send_event(target, name, None)?;
            Ok(Value::Null)
        })?;
        assert!(failure(&response).error_message.contains(reason));
    }
    Ok(())
}

fn sent(name: &str, input: Option<&str>) -> Vec<HistoryEvent> {
    let mut past = initial();
    past.push(record(
        1,
        Event::EventSent(EventSentEvent {
            instance_id: "target-instance".into(),
            name: name.into(),
            input: input.map(str::to_owned),
        }),
    ));
    past
}

#[test]
fn committed_send_is_acknowledged_case_insensitively() -> Result<()> {
    for (recorded, current) in [
        ("approval", "Approval"),
        ("Straße", "STRASSE"),
        ("ΟΣ", "ος"),
        ("İ", "i\u{307}"),
    ] {
        let response = run(sent(recorded, Some("true")), vec![turn()], |ctx, _| {
            ctx.send_event("target-instance", current, Some(&json!(true)))?;
            ctx.wait_event("Done")
        })?;
        assert!(response.actions.is_empty());
    }
    let different = run(sent("ı", None), vec![turn()], |ctx, _| {
        ctx.send_event("target-instance", "I", None)?;
        ctx.wait_event("Done")
    })?;
    nondeterminism(&different, &["send_event", "target-instance"]);
    Ok(())
}

fn nondeterminism(response: &OrchestratorResponse, expected: &[&str]) {
    let details = failure(response);
    assert_eq!(details.error_type, "durabletask.task.NonDeterminismError");
    for part in expected {
        assert!(
            details.error_message.contains(*part),
            "{part} missing in {}",
            details.error_message
        );
    }
}

#[test]
fn changed_or_missing_send_fails_replay() -> Result<()> {
    for (case, details) in [
        ("name", &["OriginalName", "ChangedName"][..]),
        ("target", &["target-instance", "changed-target"]),
        ("type", &["create_timer"]),
        ("missing", &[]),
        ("entity", &["signal_entity"]),
    ] {
        let response = run(sent("OriginalName", None), vec![turn()], |ctx, _| {
            match case {
                "name" => ctx.send_event("target-instance", "ChangedName", None)?,
                "target" => ctx.send_event("changed-target", "OriginalName", None)?,
                "type" => ctx.timer(Duration::from_secs(1))?,
                "entity" => {
                    ctx.signal_entity(&EntityId::python("Counter", "counter")?, "increment", None)?
                }
                _ => {}
            }
            ctx.wait_event("Done")
        })?;
        nondeterminism(&response, &["send_event"]);
        nondeterminism(&response, details);
    }
    Ok(())
}

// Python finds a recorded signal by action ID and kind. The legacy record form
// also names the target.
#[test]
fn a_changed_signal_is_acknowledged_by_kind() -> Result<()> {
    let replayed = |recorded: Event| {
        let mut past = initial();
        past.push(record(1, recorded));
        let done = EventRaisedEvent {
            name: "Done".into(),
            input: Some("7".into()),
        };
        let new = vec![turn(), record(-1, Event::EventRaised(done))];
        run(past, new, |ctx, _| {
            let target = EntityId::python("Counter", "counter")?;
            ctx.signal_entity(&target, "increment", Some(&json!({"a": 1})))?;
            ctx.wait_event("Done")
        })
    };
    let signal = EntityOperationSignaledEvent {
        request_id: "another".into(),
        operation: "decrement".into(),
        scheduled_time: Some(stamp(60)),
        input: Some(r#"{ "a" : 2 }"#.into()),
        target_instance_id: Some("@counter@another".into()),
        ..Default::default()
    };
    let response = replayed(Event::EntityOperationSignaled(signal))?;
    let last = end(&response, 1, OrchestrationStatus::Completed);
    assert_eq!(last.result.as_deref(), Some("7"));
    for wrong in [
        Event::EntityOperationCalled(Default::default()),
        Event::TaskScheduled(Default::default()),
        Event::EventSent(EventSentEvent {
            instance_id: "@counter@another".into(),
            ..Default::default()
        }),
    ] {
        nondeterminism(&replayed(wrong)?, &[]);
    }
    Ok(())
}

fn raised() -> HistoryEvent {
    record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: "my_event".into(),
            input: Some("42".into()),
        }),
    )
}

#[test]
fn suspended_delivery_waits_for_resume() -> Result<()> {
    let mut past = initial();
    let events = vec![
        record(-1, Event::ExecutionSuspended(Default::default())),
        raised(),
    ];
    let first = run(past.clone(), events.clone(), |ctx, _| {
        ctx.wait_event("my_event")
    })?;
    assert!(first.actions.is_empty());
    past.extend(events);
    let resumed = run(
        past,
        vec![record(-1, Event::ExecutionResumed(Default::default()))],
        |ctx, _| ctx.wait_event("my_event"),
    )?;
    assert_eq!(
        end(&resumed, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some("42")
    );
    Ok(())
}

#[test]
fn termination_preempts_later_delivery() -> Result<()> {
    let stop = record(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(r#""terminated!""#.into()),
            ..Default::default()
        }),
    );
    let response = run(initial(), vec![stop, raised()], |ctx, _| {
        ctx.wait_event("my_event")
    })?;
    assert_eq!(
        end(&response, 1, OrchestrationStatus::Terminated)
            .result
            .as_deref(),
        Some(r#""terminated!""#)
    );
    Ok(())
}

#[test]
fn live_input_includes_instance_clock_and_replay_flag() -> Result<()> {
    let response = run(vec![], initial(), |ctx, input| {
        let now = ctx.current_utc_datetime()?;
        let utc = chrono::DateTime::from_timestamp(now.seconds, now.nanos as u32)
            .unwrap()
            .naive_utc();
        Ok(json!([
            input,
            ctx.instance_id,
            utc.to_string(),
            ctx.is_replaying()
        ]))
    })?;
    assert_eq!(
        end(&response, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#"[42, "source", "2020-01-01 12:00:00", false]"#)
    );
    Ok(())
}

fn scheduled(name: &str) -> HistoryEvent {
    record(
        1,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}

fn completed(result: &str) -> HistoryEvent {
    record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 1,
            result: Some(result.into()),
        }),
    )
}

fn activity(ctx: &mut Context<'_>, name: &str, input: Option<&str>) -> Result<Value> {
    let action = Action::ScheduleTask(ScheduleTaskAction {
        name: name.into(),
        input: input.map(str::to_owned),
        ..Default::default()
    });
    Ok(ctx.python_call::<Value>(action, None, None, None)?.unwrap())
}

#[test]
fn diagnostic_name_uses_only_committed_start() -> Result<()> {
    let mut executor = PythonExecutor::default();
    let mut past = initial();
    past.push(scheduled("dummy_activity"));
    let response = executor.execute(
        &Flow(|ctx: &mut Context<'_>, _| activity(ctx, "dummy_activity", None)),
        request(past, vec![completed(r#""done!""#)]),
    )?;
    end(&response, 1, OrchestrationStatus::Completed);
    assert_eq!(executor.orchestration_name(), "approval");
    let response = executor.execute(
        &Flow(|_: &mut Context<'_>, _| Ok(json!("done"))),
        request(vec![], vec![start("approval")]),
    )?;
    end(&response, 1, OrchestrationStatus::Completed);
    assert_eq!(executor.orchestration_name(), "<unknown>");
    Ok(())
}

#[test]
fn unknown_registration_returns_failed_action() -> Result<()> {
    let response = run(vec![], vec![start("Bogus")], |_, _| {
        panic!("unknown workflow ran")
    })?;
    assert_eq!(
        failure(&response).error_type,
        "durabletask.worker.OrchestratorNotRegisteredError"
    );
    assert!(!failure(&response).error_message.is_empty());
    Ok(())
}

fn timer_history() -> (Vec<HistoryEvent>, Vec<HistoryEvent>) {
    let mut past = initial();
    let fire_at = Some(stamp(1));
    past.push(record(
        1,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    (
        past,
        vec![record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                timer_id: 1,
                fire_at,
            }),
        )],
    )
}

#[test]
fn timers_use_default_chunks_and_allow_an_unlimited_interval() -> Result<()> {
    let first = run(vec![], initial(), |ctx, _| {
        ctx.timer(Duration::from_secs(10 * 86400))?;
        Ok(json!("done"))
    })?;
    assert_eq!(first.actions.len(), 1);
    assert_eq!(first.actions[0].id, 1);
    let Some(Action::CreateTimer(timer)) = &first.actions[0].orchestrator_action_type else {
        panic!("missing timer")
    };
    assert_eq!(timer.fire_at, Some(stamp(3 * 86400)));
    let (past, new) = timer_history();
    let done = run(past, new, |ctx, _| {
        ctx.timer_with_limit(1_000_000_000, i64::MAX)?;
        Ok(json!("done"))
    })?;
    assert_eq!(
        end(&done, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#""done""#)
    );
    Ok(())
}

#[test]
fn changed_schedule_reports_recorded_and_current_methods() -> Result<()> {
    let (past, new) = timer_history();
    let response = run(past, new, |ctx, _| activity(ctx, "dummy_activity", None))?;
    nondeterminism(&response, &["1", "create_timer", "call_activity"]);
    let mut past = initial();
    past.push(scheduled("original_activity"));
    let response = run(past, vec![completed("null")], |ctx, _| {
        activity(ctx, "dummy_activity", None)
    })?;
    nondeterminism(
        &response,
        &["1", "call_activity", "original_activity", "dummy_activity"],
    );
    for child in [false, true] {
        let (schedule, completion, method) = if child {
            (
                record(
                    1,
                    Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                        name: "some_sub_orchestration".into(),
                        instance_id: "sub-orch-123".into(),
                        ..Default::default()
                    }),
                ),
                record(
                    -1,
                    Event::SubOrchestrationInstanceCompleted(
                        SubOrchestrationInstanceCompletedEvent {
                            task_scheduled_id: 1,
                            result: Some("42".into()),
                        },
                    ),
                ),
                "call_sub_orchestrator",
            )
        } else {
            (
                scheduled("dummy_activity"),
                completed("null"),
                "call_activity",
            )
        };
        let mut past = initial();
        past.push(schedule);
        for timer in [false, true] {
            let response = run(past.clone(), vec![completion.clone()], |ctx, _| {
                if timer {
                    ctx.timer(Duration::ZERO)?;
                    Ok(Value::Null)
                } else {
                    // An unresolved wait has no scheduled action ID.
                    ctx.wait_event("never")
                }
            })?;
            nondeterminism(&response, &["1", method]);
            if timer {
                nondeterminism(&response, &["create_timer"]);
            }
        }
    }
    Ok(())
}

#[test]
fn logger_follows_replay_through_activity_completion() -> Result<()> {
    let messages = RefCell::new(Vec::new());
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let log = ctx.replay_safe_logger(
            |_| true,
            |_, message| messages.borrow_mut().push(message.to_owned()),
        );
        log.info("Starting orchestration");
        let value = activity(ctx, "say_hello", Some(r#""World""#))?;
        log.info(&format!("Activity completed: {}", value.as_str().unwrap()));
        Ok(value)
    };
    let first = run(vec![], initial(), flow)?;
    assert!(matches!(
        first.actions[0].orchestrator_action_type,
        Some(Action::ScheduleTask(_))
    ));
    assert_eq!(messages.take(), ["Starting orchestration"]);
    let mut past = initial();
    past.push(scheduled("say_hello"));
    let second = run(past, vec![completed(r#""Hello, World!""#)], flow)?;
    end(&second, 1, OrchestrationStatus::Completed);
    assert_eq!(messages.take(), ["Activity completed: Hello, World!"]);
    Ok(())
}

#[test]
fn live_logger_forwards_all_levels_in_order() -> Result<()> {
    let levels = RefCell::new(Vec::new());
    let response = run(vec![], initial(), |ctx, _| {
        let log = ctx.replay_safe_logger(|_| true, |level, _| levels.borrow_mut().push(level));
        log.debug("debug msg");
        log.info("info msg");
        log.warning("warning msg");
        log.error("error msg");
        log.critical("critical msg");
        Ok(json!("done"))
    })?;
    end(&response, 1, OrchestrationStatus::Completed);
    assert_eq!(
        levels.take(),
        [
            Level::Debug,
            Level::Info,
            Level::Warning,
            Level::Error,
            Level::Critical
        ]
    );
    Ok(())
}

#[test]
fn logger_checks_replay_and_current_threshold_on_every_call() {
    let replay = Cell::new(true);
    let threshold = Cell::new(Level::Debug);
    let messages = RefCell::new(Vec::new());
    let log = ReplaySafeLogger::new(
        || replay.get(),
        |level| level >= threshold.get(),
        |_, message| messages.borrow_mut().push(message.to_owned()),
    );
    log.info("should be suppressed");
    log.log(Level::Warning, "suppressed warning");
    assert!(messages.borrow().is_empty());
    for level in [Level::Debug, Level::Info, Level::Critical] {
        assert!(!log.is_enabled_for(level));
    }
    replay.set(false);
    log.info("should appear");
    assert_eq!(messages.take(), ["should appear"]);
    log.log(Level::Warning, "visible warning");
    assert_eq!(messages.take(), ["visible warning"]);
    assert!(log.is_enabled_for(Level::Debug));
    assert!(log.is_enabled_for(Level::Info));
    threshold.set(Level::Warning);
    assert!(!log.is_enabled_for(Level::Debug));
    assert!(log.is_enabled_for(Level::Warning));
}

#[test]
fn activity_receives_the_original_workflow_input() -> Result<()> {
    let response = run(vec![], initial(), |ctx, input| {
        let encoded = durabletask::python_codec::to_json(&input)?;
        activity(ctx, "dummy_activity", Some(&encoded))
    })?;
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 1);
    let Some(Action::ScheduleTask(task)) = &response.actions[0].orchestrator_action_type else {
        panic!("missing schedule")
    };
    assert_eq!(task.name, "dummy_activity");
    assert_eq!(task.input.as_deref(), Some("42"));
    Ok(())
}

#[derive(Default)]
struct Recording {
    reads: std::sync::Mutex<Vec<(Option<String>, &'static str)>>,
    writes: std::sync::Mutex<Vec<Value>>,
}

impl<T: serde::Serialize + serde::de::DeserializeOwned> DataConverter<T> for Recording {
    fn serialize(&self, value: Option<&T>) -> Result<Option<String>> {
        self.writes
            .lock()
            .unwrap()
            .push(serde_json::to_value(value)?);
        value
            .map(|v| durabletask::python_codec::to_json(&json!({"wrapped":v})))
            .transpose()
    }

    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<T>> {
        self.reads
            .lock()
            .unwrap()
            .push((data.map(str::to_owned), std::any::type_name::<T>()));
        DEFAULT_DATA_CONVERTER.deserialize(data)
    }

    fn coerce(&self, value: Value) -> Result<Decoded<T>> {
        DEFAULT_DATA_CONVERTER.coerce(value)
    }
}

#[test]
fn rollover_converts_only_the_selected_typed_event() -> Result<()> {
    let expected = [
        ("a", Some(r#"{ "value" : [1, 2] }"#)),
        ("b", None),
        ("a", Some("null")),
        ("b", Some(r#""hello\u0020world""#)),
        ("a", Some(r#"{ "value" : [1, 2] }"#)),
        ("strasse", Some("false")),
        ("b", Some("0")),
        ("a", Some(r#""""#)),
    ];
    let external = |name: &str, raw: Option<&str>| {
        record(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: name.into(),
                input: raw.map(str::to_owned),
            }),
        )
    };
    for raw in [None, Some("null"), Some("23")] {
        let (mut past, new) = timer_history();
        past[1] = record(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "approval".into(),
                ..Default::default()
            }),
        );
        past.push(external("Maße", raw));
        past.extend(expected.iter().map(|&(name, input)| {
            external(if name == "strasse" { "Straße" } else { name }, input)
        }));
        let codec = Recording::default();
        let flow = Flow(|ctx: &mut Context<'_>, _: Value| {
            ctx.timer(Duration::from_secs(1))?;
            let consumed: Option<i32> = ctx.wait_event_with("MASSE", &codec)?;
            ctx.continue_as_new(durabletask::rollover::ContinueAsNew {
                input: consumed.map(Value::from),
                keep_events: true,
                new_version: None,
            })?;
            Ok(Value::Null)
        });
        let result = PythonExecutor::new(&codec).execute(&flow, request(past, new))?;
        let next = end(&result, 1, OrchestrationStatus::ContinuedAsNew);
        let carried: Vec<_> = next
            .carryover_events
            .iter()
            .map(|record| {
                let Some(Event::EventRaised(event)) = &record.event_type else {
                    panic!("unexpected carryover")
                };
                (event.name.as_str(), event.input.as_deref())
            })
            .collect();
        assert_eq!(carried, expected);
        assert_eq!(
            *codec.reads.lock().unwrap(),
            [(raw.map(str::to_owned), std::any::type_name::<i32>())]
        );
        assert_eq!(
            *codec.writes.lock().unwrap(),
            [if raw == Some("23") {
                json!(23)
            } else {
                Value::Null
            }]
        );
        assert_eq!(
            next.result.as_deref(),
            (raw == Some("23")).then_some(r#"{"wrapped": 23}"#)
        );
    }
    Ok(())
}
