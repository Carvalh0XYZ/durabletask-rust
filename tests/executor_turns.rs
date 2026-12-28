//! Executor turns reconstructed from the pinned Python worker histories.
use anyhow::{Result, bail};
use durabletask::{
    Context, EntityId, PythonExecutor, PythonRetryPolicy, Workflow,
    composition::Task,
    dispatch_recovery::{self, Exception, Settlement, Signal},
    executor_turns::{Activities, DispatchQueue, EntityTurn, RunningGroup, replay_entities},
    rollover::ContinueAsNew,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, work_item::Request, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{cell::Cell, time::Duration};

const DAY: i64 = 86400;
fn clock(offset: i64) -> Timestamp {
    Timestamp {
        seconds: 1_577_836_800 + offset,
        nanos: 0,
    }
}
fn event(id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(clock(0)),
        event_type: Some(kind),
    }
}
fn tick(offset: i64) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(clock(offset)),
        ..event(-1, Event::OrchestratorStarted(Default::default()))
    }
}
fn start(input: Option<&str>) -> HistoryEvent {
    event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            name: "orchestrator".into(),
            input: input.map(str::to_owned),
            ..Default::default()
        }),
    )
}
fn initial() -> Vec<HistoryEvent> {
    vec![tick(0), start(None)]
}
fn request(past_events: Vec<HistoryEvent>, new_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        past_events,
        new_events,
        ..Default::default()
    }
}
fn raised(name: &str, raw: Option<&str>) -> HistoryEvent {
    event(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: raw.map(str::to_owned),
        }),
    )
}
fn created(id: i32, at: i64) -> HistoryEvent {
    event(
        id,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(clock(at)),
        }),
    )
}
fn fired(id: i32, at: i64) -> HistoryEvent {
    event(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: id,
            fire_at: Some(clock(at)),
        }),
    )
}
fn completed(id: i32, output: &str) -> HistoryEvent {
    event(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(output.into()),
        }),
    )
}
fn scheduled(id: i32, name: &str, input: Option<String>) -> HistoryEvent {
    event(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            input,
            ..Default::default()
        }),
    )
}
fn failure(id: i32) -> HistoryEvent {
    event(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(TaskFailureDetails {
                error_type: "ValueError".into(),
                error_message: "Kah-BOOOOM!!!".into(),
                ..Default::default()
            }),
        }),
    )
}
struct Flow<F>(F);
impl<F: Fn(&mut Context<'_>, Value) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "orchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[
        "hello",
        "print_int",
        "dummy_activity",
        "after_timeout",
        "annotated_activity",
    ];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("replay executed an activity")
    }
}
fn run(
    past: Vec<HistoryEvent>,
    new: Vec<HistoryEvent>,
    f: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    PythonExecutor::default().execute(&Flow(f), request(past, new))
}
fn action(result: &OrchestratorResponse, index: usize) -> &Action {
    result.actions[index]
        .orchestrator_action_type
        .as_ref()
        .unwrap()
}
fn end(
    result: &OrchestratorResponse,
    count: usize,
    status: OrchestrationStatus,
) -> &CompleteOrchestrationAction {
    assert_eq!(result.actions.len(), count, "{:?}", result.actions);
    let Action::CompleteOrchestration(end) = action(result, count - 1) else {
        panic!("expected completion")
    };
    assert_eq!(
        end.orchestration_status, status as i32,
        "{:?}",
        end.failure_details
    );
    end
}
fn rollover(ctx: &mut Context<'_>) -> Result<()> {
    ctx.continue_as_new(ContinueAsNew {
        input: Some(json!("next")),
        keep_events: true,
        new_version: None,
    })
}
fn stop(input: Option<&str>) -> HistoryEvent {
    event(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: input.map(str::to_owned),
            ..Default::default()
        }),
    )
}
struct Invalid;
impl serde::Serialize for Invalid {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("invalid result"))
    }
}

#[test]
fn trailing_chunk_cannot_replace_a_terminal_decision() -> Result<()> {
    use OrchestrationStatus::*;
    for replayed in [false, true] {
        for (decision, status) in [
            ("completed", Completed),
            ("failed", Failed),
            ("invalid_result", Failed),
            ("terminated", Terminated),
            ("continued_as_new", ContinuedAsNew),
        ] {
            let mut past = initial();
            past.push(created(1, 3 * DAY));
            let mut new = vec![];
            let terminal = if decision == "terminated" {
                stop(Some(r#""terminated""#))
            } else {
                raised("done", Some("true"))
            };
            if replayed {
                past.push(terminal)
            } else {
                new.push(terminal)
            }
            new.extend([fired(1, 3 * DAY), raised("carryover", Some(r#""saved""#))]);
            let result = run(past, new, |ctx, _| {
                let done = ctx.register_event("done")?;
                ctx.race_event(&done, Duration::from_secs(10 * DAY as u64))?;
                match decision {
                    "failed" => bail!("orchestrator failed"),
                    "invalid_result" => return ctx.complete_with(|_| Ok(Invalid)),
                    "continued_as_new" => rollover(ctx)?,
                    _ => {}
                }
                Ok(json!("done"))
            })?;
            let last = end(&result, 1, status);
            match status {
                Failed => assert!(last.failure_details.is_some()),
                Terminated => assert_eq!(last.result.as_deref(), Some(r#""terminated""#)),
                ContinuedAsNew => {
                    assert_eq!(last.result.as_deref(), Some(r#""next""#));
                    assert_eq!(last.carryover_events.len(), 1);
                    assert_eq!(
                        last.carryover_events[0].event_type,
                        raised("carryover", Some(r#""saved""#)).event_type
                    );
                }
                _ => assert_eq!(last.result.as_deref(), Some(r#""done""#)),
            }
        }
    }
    Ok(())
}

#[test]
fn a_final_timer_cannot_restart_the_terminal_workflow() -> Result<()> {
    for terminate in [false, true] {
        let mut past = initial();
        past.push(created(1, 3600));
        let terminal = if terminate {
            stop(None)
        } else {
            raised("done", Some("true"))
        };
        let result = run(past, vec![terminal, fired(1, 3600)], |ctx, _| {
            let race = ctx.race_timer("done", Duration::from_secs(3600))?;
            if !terminate {
                ctx.continue_as_new(ContinueAsNew {
                    input: Some(json!("next")),
                    ..Default::default()
                })?;
                race.wait(ctx)?;
            }
            ctx.send_event("target", "unexpected", None)?;
            Ok(Value::Null)
        })?;
        end(
            &result,
            1,
            if terminate {
                OrchestrationStatus::Terminated
            } else {
                OrchestrationStatus::ContinuedAsNew
            },
        );
    }
    Ok(())
}

#[test]
fn a_new_chunk_stays_ahead_of_send_unless_cancelled() -> Result<()> {
    let prior = std::cell::RefCell::<Option<durabletask::executor_turns::TimerRace>>::default();
    for cancel in [false, true] {
        let mut past = initial();
        past.push(created(1, 3 * DAY));
        let result = run(
            past,
            vec![fired(1, 3 * DAY), raised("done", Some("true"))],
            |ctx, _| {
                let mut race = ctx.race_timer("done", Duration::from_secs(10 * DAY as u64))?;
                assert_eq!(race.event(), Some(&json!(true)));
                if cancel {
                    assert!(!prior.take().unwrap().cancel(ctx));
                    assert!(race.cancel(ctx));
                    assert!(!race.cancel(ctx));
                } else {
                    prior.replace(Some(race));
                }
                ctx.send_event("target", "done", Some(&json!(true)))?;
                Ok(json!("done"))
            },
        )?;
        let send = usize::from(!cancel);
        if !cancel {
            let Action::CreateTimer(timer) = action(&result, 0) else {
                panic!("missing next chunk")
            };
            assert_eq!(result.actions[0].id, 2);
            assert_eq!(timer.fire_at, Some(clock(6 * DAY)));
        }
        assert!(matches!(action(&result, send), Action::SendEvent(_)));
        assert_eq!(
            end(&result, send + 2, OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(r#""done""#)
        );
    }
    Ok(())
}

#[test]
fn fan_out_schedules_each_input_once() -> Result<()> {
    let result = run(vec![], vec![tick(0), start(Some("10"))], |ctx, count| {
        let mut calls = Activities::new();
        let tasks = (0..count.as_u64().unwrap())
            .map(|i| calls.schedule("hello", json!(i.to_string()), None))
            .collect::<Vec<_>>();
        let join = calls.when_all(&tasks)?;
        calls.wait(ctx, &join)
    })?;
    assert_eq!(result.actions.len(), 10);
    for i in 0..10 {
        let Action::ScheduleTask(task) = action(&result, i) else {
            panic!("expected activity")
        };
        assert_eq!(task.name, "hello");
        assert_eq!(task.input.as_ref().unwrap(), &format!(r#""{i}""#));
    }
    Ok(())
}

fn task_failure(result: &OrchestratorResponse, count: usize) {
    let failure = end(result, count, OrchestrationStatus::Failed)
        .failure_details
        .as_ref()
        .unwrap();
    assert_eq!(failure.error_type, "durabletask.task.TaskFailedError");
    assert!(failure.error_message.contains("Kah-BOOOOM!!!"));
}

#[test]
fn fan_in_waits_for_every_result_even_after_failure() -> Result<()> {
    let mut past = initial();
    past.extend((0..10).map(|i| scheduled(i + 1, "print_int", Some(i.to_string()))));
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let mut calls = Activities::new();
        let tasks = (0..10)
            .map(|i| calls.schedule("print_int", json!(i), None))
            .collect::<Vec<_>>();
        let join = calls.when_all(&tasks)?;
        calls.wait(ctx, &join)
    };
    for failed in [false, true] {
        let mut new = (0..10)
            .map(|i| completed(i + 1, &i.to_string()))
            .collect::<Vec<_>>();
        if failed {
            new[5] = failure(6);
        }
        let partial = run(
            past.clone(),
            new[..if failed { 6 } else { 5 }].to_vec(),
            flow,
        )?;
        assert!(partial.actions.is_empty());
        let result = run(past.clone(), new, flow)?;
        if failed {
            task_failure(&result, 1)
        } else {
            assert_eq!(
                end(&result, 1, OrchestrationStatus::Completed)
                    .result
                    .as_deref(),
                Some("[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]")
            );
        }
    }
    Ok(())
}

#[test]
fn either_activity_can_win_the_race() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let mut calls = Activities::new();
        let tasks = ["Tokyo", "Seattle"].map(|city| calls.schedule("hello", json!(city), None));
        let race = calls.when_any(&tasks)?;
        calls.wait(ctx, &race)
    };
    let first = run(vec![], vec![start(None)], flow)?;
    assert_eq!(first.actions.len(), 2);
    for i in 0..2 {
        assert!(matches!(action(&first, i), Action::ScheduleTask(_)));
    }
    let mut past = initial();
    past.extend([
        scheduled(1, "hello", Some(r#""Tokyo""#.into())),
        scheduled(2, "hello", Some(r#""Seattle""#.into())),
    ]);
    for (id, output) in [(1, r#""Hello Tokyo!""#), (2, r#""Hello Seattle!""#)] {
        let result = run(past.clone(), vec![completed(id, output)], flow)?;
        assert_eq!(
            end(&result, 1, OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(output)
        );
    }
    Ok(())
}

fn retry_timer(result: &OrchestratorResponse, count: usize, id: i32, at: i64) {
    assert_eq!(result.actions.len(), count);
    assert_eq!(result.actions[count - 1].id, id);
    let Action::CreateTimer(timer) = action(result, count - 1) else {
        panic!("expected retry timer")
    };
    assert_eq!(timer.fire_at, Some(clock(at)));
}
fn retry_send(result: &OrchestratorResponse, count: usize) {
    assert_eq!(result.actions.len(), count);
    assert_eq!(result.actions[1].id, 1);
    assert!(matches!(action(result, 1), Action::ScheduleTask(_)));
}

#[test]
fn retries_keep_action_order_through_races_and_shared_joins() -> Result<()> {
    for mode in ["race", "join", "shared"] {
        let race = mode == "race";
        let (first, second) = if race { (1, 3) } else { (2, 7) };
        let flow = |ctx: &mut Context<'_>, _: Value| {
            let mut calls = Activities::new();
            let policy = PythonRetryPolicy {
                first_interval: Duration::from_secs(first as u64),
                max_attempts: if race { 6 } else { 3 },
                backoff_coefficient: if race { 2.0 } else { 4.0 },
                max_interval: Some(Duration::from_secs(if race { 10 } else { 5 })),
                timeout: Some(Duration::from_secs(50)),
            };
            let tokyo = calls.schedule("dummy_activity", json!("Tokyo"), Some(policy));
            let seattle = calls.schedule("dummy_activity", json!("Seattle"), None);
            let root = match mode {
                "race" => calls.when_any(&[tokyo, seattle])?,
                "shared" => {
                    let left = calls.when_all(&[tokyo.clone(), seattle.clone(), tokyo.clone()])?;
                    let right = calls.when_all(&[tokyo, seattle])?;
                    calls.when_all(&[left, right])?
                }
                _ => calls.when_all(&[tokyo, seattle])?,
            };
            calls.wait(ctx, &root)
        };
        let mut past = initial();
        past.extend([
            scheduled(1, "dummy_activity", None),
            scheduled(2, "dummy_activity", None),
        ]);
        let mut next = vec![tick(0), failure(1)];
        retry_timer(&run(past.clone(), next.clone(), flow)?, 1, 3, first);
        past.append(&mut next);
        next = vec![tick(first), fired(3, first)];
        retry_send(&run(past.clone(), next.clone(), flow)?, 2);
        past.append(&mut next);
        next = vec![tick(first), failure(1)];
        retry_timer(&run(past.clone(), next.clone(), flow)?, 3, 4, second);
        let output = r#""Hello Seattle!""#;
        if race {
            let result = run(past, vec![completed(2, output)], flow)?;
            assert_eq!(
                end(&result, 3, OrchestrationStatus::Completed)
                    .result
                    .as_deref(),
                Some(output)
            );
        } else {
            past.append(&mut next);
            next = vec![completed(2, output), fired(4, second)];
            retry_send(&run(past.clone(), next.clone(), flow)?, 3);
            past.append(&mut next);
            task_failure(&run(past, vec![tick(first), failure(1)], flow)?, 4);
        }
    }
    Ok(())
}

struct EntityFlow<F>(F);
impl<F: Fn(&mut Context<'_>, &mut EntityTurn) -> Result<Value>>
    durabletask::executor_turns::EntityWorkflow for EntityFlow<F>
{
    const NAME: &'static str = "orchestrator";
    const ACTIVITIES: &'static [&'static str] = &["hello", "after_timeout"];
    fn run(&self, ctx: &mut Context<'_>, entities: &mut EntityTurn, _: Value) -> Result<Value> {
        (self.0)(ctx, entities)
    }
}
fn entities(
    past: Vec<HistoryEvent>,
    new: Vec<HistoryEvent>,
    flow: impl Fn(&mut Context<'_>, &mut EntityTurn) -> Result<Value>,
    close: impl FnOnce() -> Result<()>,
) -> Result<OrchestratorResponse> {
    replay_entities(&EntityFlow(flow), request(past, new), close, &mut |_, _| {})
}
fn sent(id: i32, target: &EntityId, correlation: Option<&str>) -> HistoryEvent {
    event(
        id,
        Event::EventSent(EventSentEvent {
            instance_id: target.to_string(),
            input: correlation.map(|key| json!({"id":key}).to_string()),
            ..Default::default()
        }),
    )
}
fn message(response: &OrchestratorResponse, index: usize) -> &Message {
    let Action::SendEntityMessage(send) = action(response, index) else {
        panic!("expected entity message")
    };
    send.entity_message_type.as_ref().unwrap()
}
fn call_id(response: &OrchestratorResponse) -> &str {
    let Message::EntityOperationCalled(call) = message(response, 0) else {
        panic!("expected call")
    };
    &call.request_id
}
fn lock_id(response: &OrchestratorResponse) -> &str {
    let Message::EntityLockRequested(lock) = message(response, 0) else {
        panic!("expected lock")
    };
    &lock.critical_section_id
}
fn grant(target: &EntityId, id: &str) -> Vec<HistoryEvent> {
    vec![sent(1, target, Some(id)), raised(id, None)]
}
fn unlock(response: &OrchestratorResponse, index: usize, target: &EntityId, id: &str) {
    let Message::EntityUnlockSent(release) = message(response, index) else {
        panic!("expected unlock")
    };
    assert_eq!(release.parent_instance_id.as_deref(), Some("instance"));
    assert_eq!(
        release.target_instance_id.as_ref().unwrap(),
        &target.to_string()
    );
    assert_eq!(release.critical_section_id, id);
    assert!(response.actions[index].id < response.actions.last().unwrap().id);
}

#[test]
fn legacy_calls_decode_nested_results_with_or_without_a_type() -> Result<()> {
    let counter = EntityId::python("Counter", "myCounter")?;
    for (typed, expected) in [
        (true, json!(42)),
        (false, json!("done")),
        (false, json!(42)),
        (false, json!(3.5)),
        (false, json!(true)),
        (false, json!({"a":1})),
        (false, json!([1, 2, 3])),
    ] {
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let call = turn.call(ctx, &counter, "get", None)?;
            if typed {
                Ok(json!(call.wait::<i32>(ctx)?))
            } else {
                call.wait::<Value>(ctx)
            }
        };
        let first = entities(vec![], initial(), flow, || Ok(()))?;
        assert_eq!(first.actions.len(), 1);
        let id = call_id(&first);
        let response = json!({"result":expected.to_string()}).to_string();
        if typed {
            let early = entities(
                initial(),
                vec![raised(id, Some(&response)), sent(1, &counter, Some(id))],
                flow,
                || Ok(()),
            )?;
            let failed = end(&early, 1, OrchestrationStatus::Failed);
            assert_eq!(
                failed.failure_details.as_ref().unwrap().error_type,
                "durabletask.task.NonDeterminismError"
            );
        }
        let second = entities(
            initial(),
            vec![sent(1, &counter, Some(id)), raised(id, Some(&response))],
            flow,
            || Ok(()),
        )?;
        let result = end(&second, 1, OrchestrationStatus::Completed);
        assert_eq!(
            serde_json::from_str::<Value>(result.result.as_deref().unwrap())?,
            expected
        );
    }
    Ok(())
}

#[test]
fn legacy_failures_expose_the_operation_and_message_not_the_exception_marker() -> Result<()> {
    let counter = EntityId::python("Counter", "myCounter")?;
    for response in [
        json!({"result":null,"failureDetails":{"ErrorType":"ValueError","ErrorMessage":"Something went wrong!","StackTrace":null,"InnerFailure":null,"IsNonRetriable":false}}),
        json!({"result":r#""Something went wrong!""#,"exceptionType":"System.InvalidOperationException, mscorlib"}),
    ] {
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let call = turn.call(ctx, &counter, "set", Some(&json!(1)))?;
            match call.wait::<Value>(ctx) {
                Err(error) => match Context::python_task_failure(&error) {
                    Some(details) => Ok(json!(details.error_message)),
                    None => Err(error),
                },
                Ok(_) => Ok(json!("no error")),
            }
        };
        let first = entities(vec![], initial(), flow, || Ok(()))?;
        assert_eq!(first.actions.len(), 1);
        let id = call_id(&first);
        let second = entities(
            initial(),
            vec![
                sent(1, &counter, Some(id)),
                raised(id, Some(&response.to_string())),
            ],
            flow,
            || Ok(()),
        )?;
        let completed = end(&second, 1, OrchestrationStatus::Completed);
        let output = serde_json::from_str::<String>(completed.result.as_deref().unwrap())?;
        assert_eq!(
            output,
            "Operation 'set' on entity '@counter@myCounter' failed with error: Something went wrong!"
        );
        assert!(!output.contains("InvalidOperationException"));
    }
    Ok(())
}

#[test]
fn rollover_routes_entity_responses_on_either_side_of_timer() -> Result<()> {
    let counter = EntityId::python("Counter", "key")?;
    for lock in [false, true] {
        let observed = std::cell::RefCell::new(None);
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let wait = if lock {
                turn.acquire(ctx, std::slice::from_ref(&counter))?
            } else {
                turn.call(ctx, &counter, "get", None)?.delivery().clone()
            };
            observed.replace(Some(wait));
            ctx.timer(Duration::from_secs(1))?;
            ctx.continue_as_new(ContinueAsNew {
                keep_events: true,
                ..Default::default()
            })?;
            Ok(Value::Null)
        };
        let first = entities(vec![], initial(), flow, || Ok(()))?;
        let id = if lock {
            lock_id(&first)
        } else {
            call_id(&first)
        };
        let mut past = initial();
        past.extend([sent(1, &counter, Some(id)), created(2, 1)]);
        let mut new = vec![
            fired(2, 1),
            raised(id, (!lock).then_some(r#"{"result":"42"}"#)),
        ];
        if lock {
            new.reverse();
        }
        new.push(raised("event", Some("1")));
        let response = entities(past, new, flow, || Ok(()))?;
        let completed = end(
            &response,
            1 + usize::from(lock),
            OrchestrationStatus::ContinuedAsNew,
        );
        assert!(observed.take().unwrap().is_complete());
        if lock {
            unlock(&response, 0, &counter, id);
        }
        assert_eq!(completed.carryover_events.len(), 1);
        assert_eq!(
            completed.carryover_events[0].event_type,
            raised("event", Some("1")).event_type
        );
    }
    Ok(())
}

fn exit(message: &str) -> Exception {
    Exception::unexpected("tests.TeardownExit", message, "generator exit")
}
fn conversion_exit(ctx: &mut Context<'_>, message: &str) -> Result<Value> {
    ctx.complete_with::<Value>(|_| Err(exit(message).into()))
}
#[test]
fn output_failure_releases_the_granted_lock() -> Result<()> {
    let counter = EntityId::python("Counter", "key")?;
    let message = "output serialization exited with a lock";
    let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
        let lock = turn.acquire(ctx, std::slice::from_ref(&counter))?;
        ctx.await_event(&lock)?;
        conversion_exit(ctx, message)
    };
    let first = entities(vec![], initial(), flow, || Ok(()))?;
    let id = lock_id(&first);
    let result = entities(initial(), grant(&counter, id), flow, || Ok(()))?;
    unlock(&result, 0, &counter, id);
    assert_eq!(
        end(&result, 2, OrchestrationStatus::Failed)
            .failure_details
            .as_ref()
            .unwrap()
            .error_message,
        message
    );
    Ok(())
}

#[test]
fn teardown_releases_held_busy_and_already_queued_locks() -> Result<()> {
    let counter = EntityId::python("Counter", "key")?;
    for mode in ["entity-call", "locked-event", "released-event"] {
        let acquired = Cell::new(false);
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let lock = turn.acquire(ctx, std::slice::from_ref(&counter))?;
            ctx.await_event(&lock)?;
            acquired.set(true);
            ctx.set_status(json!("discarded"));
            match mode {
                "entity-call" => {
                    turn.call(ctx, &counter, "get", None)?.wait::<Value>(ctx)?;
                }
                "locked-event" => {
                    ctx.wait_event("ready")?;
                }
                _ => {}
            }
            turn.release(ctx)?;
            ctx.wait_event("ready")
        };
        let close = || {
            if acquired.get() {
                Err(exit("cleanup failed with acquired lock").into())
            } else {
                Ok(())
            }
        };
        let first = entities(vec![], initial(), flow, close)?;
        let id = lock_id(&first);
        let result = entities(initial(), grant(&counter, id), flow, close)?;
        unlock(&result, 0, &counter, id);
        end(&result, 2, OrchestrationStatus::Failed);
        assert!(result.custom_status.is_none());
    }
    Ok(())
}

#[test]
fn teardown_keeps_historical_release_order_for_busy_and_recovered_members() -> Result<()> {
    let a = EntityId::python("Counter", "a")?;
    let b = EntityId::python("Counter", "b")?;
    for finished in [false, true] {
        let fail = Cell::new(false);
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let lock = turn.acquire(ctx, &[a.clone(), b.clone()])?;
            ctx.await_event(&lock)?;
            fail.set(!finished);
            turn.call(ctx, &a, "get", None)?.wait::<Value>(ctx)?;
            fail.set(true);
            ctx.wait_event("ready")
        };
        let close = || {
            if fail.get() {
                Err(exit("cleanup with entity locks").into())
            } else {
                Ok(())
            }
        };
        let first = entities(vec![], initial(), flow, close)?;
        let id = lock_id(&first);
        let grants = grant(&a, id);
        let calling = entities(initial(), grants.clone(), flow, close)?;
        let result = if finished {
            let call = call_id(&calling);
            let mut past = initial();
            past.extend(grants);
            past.push(sent(2, &a, Some(call)));
            entities(
                past,
                vec![raised(call, Some(r#"{"result":"42"}"#))],
                flow,
                close,
            )?
        } else {
            calling
        };
        unlock(&result, 0, &b, id);
        unlock(&result, 1, &a, id);
        end(&result, 3, OrchestrationStatus::Failed);
    }
    Ok(())
}

#[test]
fn timeout_recovery_releases_only_the_missing_member() -> Result<()> {
    let a = EntityId::python("Counter", "a")?;
    let b = EntityId::python("Counter", "b")?;
    let message = "terminal failure after pending call timeout";
    for teardown in [false, true] {
        let timed_out = Cell::new(false);
        let flow = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
            let lock = turn.acquire(ctx, &[a.clone(), b.clone()])?;
            ctx.await_event(&lock)?;
            let call = turn.call(ctx, &a, "get", None)?;
            call.wait_or_event(ctx, "timeout")?;
            turn.release(ctx)?;
            timed_out.set(true);
            ctx.python_call::<Value>(
                Action::ScheduleTask(ScheduleTaskAction {
                    name: "after_timeout".into(),
                    ..Default::default()
                }),
                None,
                None,
                None,
            )?;
            if teardown {
                ctx.wait_event("never")?;
            }
            conversion_exit(ctx, message)
        };
        let close = || {
            if teardown && timed_out.get() {
                Err(exit(message).into())
            } else {
                Ok(())
            }
        };
        let first = entities(vec![], initial(), flow, close)?;
        let id = lock_id(&first);
        let grants = grant(&a, id);
        let calling = entities(initial(), grants.clone(), flow, close)?;
        let mut past = initial();
        past.extend(grants);
        past.extend([
            sent(2, &a, Some(call_id(&calling))),
            raised("timeout", None),
            sent(3, &b, None),
            scheduled(4, "after_timeout", None),
        ]);
        let result = entities(past, vec![completed(4, r#""done""#)], flow, close)?;
        unlock(&result, 0, &a, id);
        assert_eq!(
            end(&result, 2, OrchestrationStatus::Failed)
                .failure_details
                .as_ref()
                .unwrap()
                .error_message,
            message
        );
    }
    Ok(())
}

#[derive(Default)]
struct Outcomes {
    completed: Vec<OrchestratorResponse>,
    abandoned: Vec<AbandonOrchestrationTaskRequest>,
    resets: usize,
}
#[derive(Default, Clone)]
struct Stream(std::sync::Arc<std::sync::Mutex<Outcomes>>);
impl Settlement for Stream {
    async fn complete(&mut self, response: OrchestratorResponse) -> Result<()> {
        self.0.lock().unwrap().completed.push(response);
        Ok(())
    }
    async fn abandon(&mut self, request: AbandonOrchestrationTaskRequest) -> Result<()> {
        self.0.lock().unwrap().abandoned.push(request);
        Ok(())
    }
}
fn item(token: &str) -> WorkItem {
    WorkItem {
        completion_token: token.into(),
        request: Some(Request::OrchestratorRequest(request(vec![], initial()))),
    }
}

#[tokio::test]
async fn cancellation_releases_intake_without_abandoning_running_work() -> Result<()> {
    let queue = std::sync::Arc::new(DispatchQueue::new(1)?);
    let ack = queue.enqueue(item("original-token")).await?;
    let stream = Stream::default();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (finish, gate) = std::sync::mpsc::channel();
    let (settled, done) = tokio::sync::oneshot::channel();
    let worker = std::sync::Arc::clone(&queue);
    let sink = stream.clone();
    let started = Cell::new(Some(started));
    let running = tokio::spawn(async move {
        let reset = sink.clone();
        let workflow = Flow(move |_: &mut Context<'_>, _: Value| {
            started.take().unwrap().send(()).unwrap();
            gate.recv()?;
            Ok(json!("finished"))
        });
        worker
            .process_next(
                sink,
                workflow,
                move || {
                    reset.0.lock().unwrap().resets += 1;
                    Ok(())
                },
                move |result| {
                    settled.send(result.is_ok()).unwrap();
                },
            )
            .await
    });
    ready.await?;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    ack.await?;
    assert_eq!(queue.available_permits(), 1);
    {
        let state = stream.0.lock().unwrap();
        assert!(state.completed.is_empty() && state.abandoned.is_empty());
        assert_eq!(state.resets, 0);
    }
    finish.send(())?;
    assert!(done.await?);
    let state = stream.0.lock().unwrap();
    assert_eq!(state.completed.len(), 1);
    assert_eq!(state.completed[0].completion_token, "original-token");
    assert!(state.abandoned.is_empty());
    assert_eq!(state.resets, 0);
    Ok(())
}

#[tokio::test]
async fn dispatch_control_signal_does_not_strand_the_next_delivery() -> Result<()> {
    let queue = DispatchQueue::new(1)?;
    let stream = Stream::default();
    let ack = queue.enqueue(item("original-token")).await?;
    let error = Exception::signal(Signal::Cancel, "dispatch cancelled");
    let primary = error.clone();
    let failed =
        Flow(move |_: &mut Context<'_>, _: Value| -> Result<Value> { Err(primary.clone().into()) });
    let result = queue
        .process_next(
            stream.clone(),
            failed,
            || panic!("unexpected reset"),
            |_| {},
        )
        .await;
    assert!(
        result
            .unwrap_err()
            .downcast_ref::<Exception>()
            .unwrap()
            .same(&error)
    );
    ack.await?;
    assert_eq!(queue.available_permits(), 1);
    let ack = queue.enqueue(item("next-token")).await?;
    let healthy = Flow(|_: &mut Context<'_>, _: Value| Ok(json!("healthy")));
    queue
        .process_next(
            stream.clone(),
            healthy,
            || panic!("unexpected reset"),
            |_| {},
        )
        .await?;
    ack.await?;
    assert_eq!(queue.available_permits(), 1);
    let state = stream.0.lock().unwrap();
    assert_eq!(state.abandoned.len(), 1);
    assert_eq!(state.abandoned[0].completion_token, "original-token");
    assert_eq!(state.completed.len(), 1);
    assert_eq!(state.completed[0].completion_token, "next-token");
    assert_eq!(
        end(&state.completed[0], 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#""healthy""#)
    );
    Ok(())
}

// Run the close callback with a real unrelated exception active in the caller.
#[test]
fn caller_unwind_does_not_mask_generator_teardown() {
    struct OnUnwind<'a> {
        exception: Exception,
        result: &'a mut Option<Result<OrchestratorResponse>>,
    }
    impl Drop for OnUnwind<'_> {
        fn drop(&mut self) {
            let flow = Flow(|ctx: &mut Context<'_>, _: Value| ctx.wait_event("ready"));
            *self.result = Some(dispatch_recovery::replay(
                &flow,
                request(vec![], initial()),
                || Err(self.exception.clone().into()),
                &mut |_, _| {},
            ));
        }
    }
    for (index, exception) in [
        exit("unexpected"),
        Exception::signal(Signal::Exit, "stop"),
        Exception::signal(Signal::Cancel, "cancel"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut result = None;
        let outer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _scope = OnUnwind {
                exception: exception.clone(),
                result: &mut result,
            };
            std::panic::resume_unwind(Box::new("unrelated caller exception"))
        }));
        assert_eq!(
            outer.unwrap_err().downcast_ref::<&str>(),
            Some(&"unrelated caller exception")
        );
        let result = result.unwrap();
        match index {
            0 => {
                end(&result.unwrap(), 1, OrchestrationStatus::Failed);
            }
            1 => assert!(
                result
                    .unwrap_err()
                    .downcast_ref::<Exception>()
                    .unwrap()
                    .same(&exception)
            ),
            _ => assert!(result.unwrap().actions.is_empty()),
        }
    }
}

#[test]
fn activity_signature_and_override_select_distinct_result_types() -> Result<()> {
    use durabletask::{activity_context::ActivityContext, executor_turns::TypedActivity};
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Result {
        message: String,
    }
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Annotated {
        value: String,
    }
    #[derive(serde::Deserialize)]
    struct Override {
        value: String,
    }
    fn annotated(_: &ActivityContext<'_>, _: Value) -> anyhow::Result<Result> {
        Ok(Result {
            message: "hi".into(),
        })
    }
    fn other(_: &ActivityContext<'_>, _: Value) -> anyhow::Result<Annotated> {
        Ok(Annotated { value: "x".into() })
    }
    let activity = TypedActivity::new("annotated_activity", annotated);
    let shadowed = TypedActivity::new("annotated_activity", other);
    let mut past = initial();
    past.push(scheduled(1, "annotated_activity", None));
    let response = run(
        past.clone(),
        vec![completed(1, r#"{"message":"hi"}"#)],
        |ctx, _| {
            let result = activity.call(ctx, None)?;
            assert!(std::any::type_name_of_val(&result).ends_with("::Result"));
            assert_eq!(result.message, "hi");
            Ok(json!(result.message))
        },
    )?;
    assert_eq!(
        end(&response, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#""hi""#)
    );
    let response = run(past, vec![completed(1, r#"{"value":"x"}"#)], |ctx, _| {
        let result = shadowed.call_as::<Override>(ctx, None)?;
        assert!(std::any::type_name_of_val(&result).ends_with("::Override"));
        Ok(json!(result.value))
    })?;
    assert_eq!(
        end(&response, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#""x""#)
    );
    Ok(())
}

#[test]
fn orchestration_callback_signature_reconstructs_start_arguments() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct StartArgs {
        name: String,
        count: i32,
    }
    let typed =
        durabletask::executor_turns::typed_orchestrator(|_: &mut Context<'_>, args: StartArgs| {
            assert!(std::any::type_name_of_val(&args).ends_with("::StartArgs"));
            assert_eq!(args.name, "abc");
            assert_eq!(args.count, 5);
            Ok(json!(args.count))
        });
    let response = run(
        vec![],
        vec![tick(0), start(Some(r#"{"name":"abc","count":5}"#))],
        typed,
    )?;
    assert_eq!(
        end(&response, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some("5")
    );
    Ok(())
}

#[test]
fn cancelling_losing_subscription_preserves_late_event() -> Result<()> {
    let result = run(
        initial(),
        vec![raised("Reject", Some("1")), raised("Approve", Some("2"))],
        |ctx, _| {
            let (winner, waits) = ctx.race_external_events(&["Approve", "Reject"])?;
            assert_eq!(winner, 1);
            assert!(waits[0].cancel());
            assert!(!waits[1].cancel());
            Ok(json!([waits[1].result()?, ctx.wait_event("Approve")?]))
        },
    )?;
    assert_eq!(
        end(&result, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some("[1, 2]")
    );
    Ok(())
}

#[test]
fn child_groups_bind_outcomes_to_kind_and_position() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, _: Value| {
        let mut group = Activities::new();
        let first = group.schedule_child("child", "one", json!(1), None)?;
        let second = group.schedule_child("child", "two", json!(2), None)?;
        let root = group.when_all(&[first, second])?;
        group.wait(ctx, &root)
    };
    let mut past = initial();
    let scheduled = run(vec![], past.clone(), flow)?;
    assert_eq!(scheduled.actions.len(), 2);
    for (id, instance) in [(1, "one"), (2, "two")] {
        past.push(event(
            id,
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                name: "child".into(),
                instance_id: instance.into(),
                input: Some(id.to_string()),
                ..Default::default()
            }),
        ));
    }
    let done = |id, value: &str| {
        event(
            -1,
            Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                task_scheduled_id: id,
                result: Some(value.into()),
            }),
        )
    };
    let result = run(past.clone(), vec![done(2, "22"), done(1, "11")], flow)?;
    assert_eq!(
        end(&result, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some("[11, 22]")
    );
    // Python accepts this kind. Rust rejects the turn without failing the workflow.
    assert!(run(past, vec![completed(1, "11"), done(2, "22")], flow).is_err());
    Ok(())
}

#[test]
fn grouped_retry_expiry_retains_failure_and_other_result() -> Result<()> {
    let mut past = initial();
    past.extend([
        scheduled(1, "hello", None),
        scheduled(2, "hello", None),
        tick(0),
        failure(1),
        created(3, 5),
        completed(2, "42"),
    ]);
    let result = run(past, vec![tick(5), fired(3, 5)], |ctx, _| {
        let mut group = Activities::new();
        let first = group.schedule(
            "hello",
            Value::Null,
            Some(PythonRetryPolicy {
                first_interval: Duration::from_secs(5),
                max_attempts: 3,
                timeout: Some(Duration::from_secs(5)),
                ..Default::default()
            }),
        );
        let second = group.schedule("hello", Value::Null, None);
        let mut active = group.start(ctx)?;
        let value = active.wait(ctx, &second)?;
        let both = active.when_all(&[first, second])?;
        let error = active.wait(ctx, &both).unwrap_err();
        let Some(cause) = Context::python_task_failure(&error) else {
            return Err(error);
        };
        Ok(json!([value, cause.error_message]))
    })?;
    assert_eq!(
        end(&result, 1, OrchestrationStatus::Completed)
            .result
            .as_deref(),
        Some(r#"[42, "Kah-BOOOOM!!!"]"#)
    );
    Ok(())
}

// Late losers can end a decided workflow, answer the wrong call, vanish before a
// later wait, or steal an action ID through a retry. The accepted transcripts
// match the pinned Python executor over the same histories, replayed per turn.
fn transcript(response: &OrchestratorResponse) -> String {
    let render = |action: &OrchestratorAction| {
        let id = action.id;
        match action.orchestrator_action_type.as_ref().unwrap() {
            Action::ScheduleTask(_) => format!("{id} task"),
            Action::CreateSubOrchestration(_) => format!("{id} child"),
            Action::CreateTimer(timer) => {
                let due = timer.fire_at.unwrap().seconds - clock(0).seconds;
                format!("{id} timer@{due}")
            }
            Action::CompleteOrchestration(end) => match &end.failure_details {
                Some(details) => format!("{id} failed {}", details.error_message),
                None => {
                    let value = end.result.as_deref().unwrap_or("null").replace(' ', "");
                    match end.carryover_events.len() {
                        0 => format!("{id} {value}"),
                        count => format!("{id} {value} carry={count}"),
                    }
                }
            },
            other => panic!("unexpected action {other:?}"),
        }
    };
    let actions: Vec<_> = response.actions.iter().map(render).collect();
    actions.join("; ")
}
fn replays(
    flow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
    turns: Vec<(Vec<HistoryEvent>, &str)>,
) -> Result<()> {
    let mut past = Vec::new();
    for (index, (new, expected)) in turns.into_iter().enumerate() {
        let response = run(past.clone(), new.clone(), &flow)?;
        assert_eq!(transcript(&response), expected, "turn {index}");
        past.extend(new);
    }
    Ok(())
}
// One work item: acknowledgements of the previous turn, its clock, then results.
fn turn(
    schedules: impl IntoIterator<Item = HistoryEvent>,
    offset: i64,
    results: Vec<HistoryEvent>,
) -> Vec<HistoryEvent> {
    schedules
        .into_iter()
        .chain([tick(offset)])
        .chain(results)
        .collect()
}
fn hellos<const N: usize>(ids: [i32; N]) -> [HistoryEvent; N] {
    ids.map(|id| scheduled(id, "hello", None))
}
fn backoff() -> Option<PythonRetryPolicy> {
    Some(PythonRetryPolicy {
        first_interval: Duration::from_secs(5),
        max_attempts: 3,
        ..Default::default()
    })
}
fn race_pair(
    ctx: &mut Context<'_>,
    retry: Option<PythonRetryPolicy>,
) -> Result<(Value, RunningGroup, Task)> {
    let mut calls = Activities::new();
    let first = calls.schedule("hello", Value::Null, None);
    let second = calls.schedule("hello", Value::Null, retry);
    let race = calls.when_any(&[first, second.clone()])?;
    let mut group = calls.start(ctx)?;
    let won = group.wait(ctx, &race)?;
    Ok((won, group, second))
}
fn hello(ctx: &mut Context<'_>) -> Result<Value> {
    let action = Action::ScheduleTask(ScheduleTaskAction {
        name: "hello".into(),
        ..Default::default()
    });
    Ok(ctx.python_call(action, None, None, None)?.unwrap())
}

#[test]
fn losers_cannot_change_a_finished_workflow() -> Result<()> {
    for (retry, events, expected) in [
        (None, vec![completed(1, "1"), completed(2, "2")], "3 1"),
        (None, vec![completed(2, "2"), completed(1, "1")], "3 2"),
        (None, vec![completed(1, "1"), failure(2)], "3 1"),
        (None, vec![completed(1, "1"), completed(2, "{")], "3 1"),
        // Python also returns a retry timer here, behind the terminal decision.
        (backoff(), vec![completed(1, "1"), failure(2)], "3 1"),
    ] {
        replays(
            |ctx, _| Ok(race_pair(ctx, retry.clone())?.0),
            vec![
                (initial(), "1 task; 2 task"),
                (turn(hellos([1, 2]), 1, events), expected),
            ],
        )?;
    }
    replays(
        |ctx, _| {
            let _ = race_pair(ctx, backoff())?;
            rollover(ctx)?;
            Ok(Value::Null)
        },
        vec![
            (initial(), "1 task; 2 task"),
            (
                turn(
                    hellos([1, 2]),
                    1,
                    vec![completed(1, "1"), raised("x", Some("7")), failure(2)],
                ),
                r#"3 "next" carry=1"#,
            ),
        ],
    )
}

#[test]
fn losers_settle_during_later_work_and_stay_readable() -> Result<()> {
    let following = |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
        let (won, ..) = race_pair(ctx, None)?;
        Ok(json!([won, hello(ctx)?]))
    };
    let later = |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
        let (won, mut group, loser) = race_pair(ctx, None)?;
        let third = hello(ctx)?;
        let lost = match group.wait(ctx, &loser) {
            Ok(value) => value,
            Err(error) => match Context::python_task_failure(&error) {
                Some(cause) => json!(cause.error_message),
                None => return Err(error),
            },
        };
        Ok(json!([won, third, lost]))
    };
    let first = || (initial(), "1 task; 2 task");
    let won = || (turn(hellos([1, 2]), 1, vec![completed(1, "1")]), "3 task");
    let third = |result| turn(hellos([3]), 2, vec![result]);
    let last = |result| turn([], 3, vec![result]);
    replays(
        following,
        vec![
            first(),
            (
                turn(
                    hellos([1, 2]),
                    1,
                    vec![completed(1, "1"), completed(2, "2")],
                ),
                "3 task",
            ),
            (third(completed(3, "3")), "4 [1,3]"),
        ],
    )?;
    replays(
        following,
        vec![
            first(),
            won(),
            (third(completed(2, "2")), ""),
            (last(completed(3, "3")), "4 [1,3]"),
        ],
    )?;
    for (loser, expected) in [
        (completed(2, "2"), "4 [1,3,2]"),
        (failure(2), r#"4 [1,3,"Kah-BOOOOM!!!"]"#),
    ] {
        replays(
            later,
            vec![
                first(),
                won(),
                (third(loser), ""),
                (last(completed(3, "3")), expected),
            ],
        )?;
    }
    replays(
        later,
        vec![
            first(),
            won(),
            (third(completed(3, "3")), ""),
            (last(completed(2, "2")), "4 [1,3,2]"),
        ],
    )?;
    // An unreadable result still fails an open workflow, as in Python.
    let past = [initial(), won().0].concat();
    let broken = run(past, third(completed(2, "{")), following)?;
    let details = end(&broken, 1, OrchestrationStatus::Failed)
        .failure_details
        .as_ref()
        .unwrap();
    assert!(!details.error_type.ends_with("NonDeterminismError"));
    Ok(())
}

#[test]
fn losing_children_settle_during_an_activity() -> Result<()> {
    let child = |id, instance: &str| {
        event(
            id,
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                name: "child".into(),
                instance_id: instance.into(),
                ..Default::default()
            }),
        )
    };
    let done = |id: i32| {
        event(
            -1,
            Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                task_scheduled_id: id,
                result: Some(id.to_string()),
            }),
        )
    };
    let failed = event(
        -1,
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: 2,
            failure_details: Some(TaskFailureDetails::default()),
        }),
    );
    for late in [done(2), failed] {
        replays(
            |ctx, _| {
                let mut calls = Activities::new();
                let one = calls.schedule_child("child", "one", Value::Null, None)?;
                let two = calls.schedule_child("child", "two", Value::Null, None)?;
                let race = calls.when_any(&[one, two])?;
                let won = calls.wait(ctx, &race)?;
                Ok(json!([won, hello(ctx)?]))
            },
            vec![
                (initial(), "1 child; 2 child"),
                (
                    turn([child(1, "one"), child(2, "two")], 1, vec![done(1)]),
                    "3 task",
                ),
                (turn(hellos([3]), 2, vec![late]), ""),
                (turn([], 3, vec![completed(3, "3")]), "4 [1,3]"),
            ],
        )?;
    }
    Ok(())
}

#[test]
fn losing_joins_and_groups_keep_their_task_identity() -> Result<()> {
    replays(
        |ctx, _| {
            let mut calls = Activities::new();
            let [a, b, c] = [(); 3].map(|()| calls.schedule("hello", Value::Null, None));
            let both = calls.when_all(&[a.clone(), b])?;
            let race = calls.when_any(&[both.clone(), c])?;
            let mut group = calls.start(ctx)?;
            let won = group.wait(ctx, &race)?;
            let fourth = hello(ctx)?;
            let pairs = group.when_all(&[both, a])?;
            Ok(json!([won, fourth, group.wait(ctx, &pairs)?]))
        },
        vec![
            (initial(), "1 task; 2 task; 3 task"),
            (
                turn(
                    hellos([1, 2, 3]),
                    1,
                    vec![completed(3, "3"), completed(2, "2")],
                ),
                "4 task",
            ),
            (turn(hellos([4]), 2, vec![completed(1, "1")]), ""),
            (turn([], 3, vec![completed(4, "4")]), "5 [3,4,[[1,2],1]]"),
        ],
    )?;
    replays(
        |ctx, _| {
            let (won, mut first, loser) = race_pair(ctx, None)?;
            let mut calls = Activities::new();
            let pair = [(); 2].map(|()| calls.schedule("hello", Value::Null, None));
            let join = calls.when_all(&pair)?;
            let second = calls.wait(ctx, &join)?;
            Ok(json!([won, second, first.wait(ctx, &loser)?]))
        },
        vec![
            (initial(), "1 task; 2 task"),
            (
                turn(hellos([1, 2]), 1, vec![completed(1, "1")]),
                "3 task; 4 task",
            ),
            (
                turn(
                    hellos([3, 4]),
                    2,
                    vec![completed(4, "4"), completed(2, "2")],
                ),
                "",
            ),
            (turn([], 3, vec![completed(3, "3")]), "5 [1,[3,4],2]"),
        ],
    )
}

#[test]
fn a_losing_retry_keeps_the_action_ids_of_later_work() -> Result<()> {
    let flow = |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
        let (won, mut group, loser) = race_pair(ctx, backoff())?;
        let third = hello(ctx)?;
        Ok(json!([won, third, group.wait(ctx, &loser)?]))
    };
    replays(
        flow,
        vec![
            (initial(), "1 task; 2 task"),
            (
                turn(hellos([1, 2]), 1, vec![completed(1, "1"), failure(2)]),
                "3 task; 4 timer@6",
            ),
            (
                turn(
                    [scheduled(3, "hello", None), created(4, 6)],
                    6,
                    vec![fired(4, 6)],
                ),
                "2 task",
            ),
            (turn(hellos([2]), 7, vec![completed(2, "2")]), ""),
            (turn([], 8, vec![completed(3, "3")]), "5 [1,3,2]"),
        ],
    )?;
    replays(
        flow,
        vec![
            (initial(), "1 task; 2 task"),
            (turn(hellos([1, 2]), 1, vec![completed(1, "1")]), "3 task"),
            (turn(hellos([3]), 2, vec![failure(2)]), "4 timer@7"),
            (
                turn([created(4, 7)], 7, vec![fired(4, 7), completed(3, "3")]),
                "2 task",
            ),
            (turn(hellos([2]), 8, vec![failure(2)]), "5 timer@13"),
        ],
    )?;
    replays(
        |ctx, _| {
            let (won, ..) = race_pair(ctx, backoff())?;
            let mut timer = ctx.race_timer("go", Duration::from_secs(60))?;
            assert!(timer.cancel(ctx));
            Ok(json!([won, timer.event()]))
        },
        vec![
            (initial(), "1 task; 2 task"),
            (
                turn(hellos([1, 2]), 1, vec![completed(1, "1"), failure(2)]),
                "3 timer@61; 4 timer@6",
            ),
            (
                turn(
                    [created(3, 61), created(4, 6)],
                    2,
                    vec![raised("go", Some("9"))],
                ),
                "5 [1,9]",
            ),
        ],
    )
}

#[test]
fn a_race_does_not_excuse_changed_history() -> Result<()> {
    let child_done = event(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 2,
            result: Some("2".into()),
        }),
    );
    let won = |late: Vec<HistoryEvent>| [vec![completed(1, "1")], late].concat();
    let renamed = [
        scheduled(1, "hello", None),
        scheduled(2, "dummy_activity", None),
    ];
    // Python ignores or accepts the results that do not fit. They do not prove a
    // change, so they must not end the workflow as failed.
    for (case, fails, history) in [
        (
            "never scheduled",
            false,
            turn(hellos([1, 2]), 1, won(vec![completed(9, "9")])),
        ),
        (
            "wrong kind",
            false,
            turn(hellos([1, 2]), 1, won(vec![child_done])),
        ),
        (
            "extra schedule",
            true,
            turn(
                hellos([1, 2]),
                1,
                won(vec![scheduled(3, "print_int", None)]),
            ),
        ),
        (
            "unconfirmed",
            false,
            turn(hellos([1]), 1, won(vec![completed(2, "2")])),
        ),
        ("renamed", true, turn(renamed, 1, won(vec![]))),
    ] {
        for next in [false, true] {
            let result = run(initial(), history.clone(), |ctx, _| {
                let (won, ..) = race_pair(ctx, None)?;
                if next {
                    hello(ctx)?;
                }
                Ok(won)
            });
            if !fails {
                assert!(result.is_err(), "{case}");
                continue;
            }
            let result = result?;
            let last = end(&result, 1, OrchestrationStatus::Failed);
            let kind = &last.failure_details.as_ref().unwrap().error_type;
            assert!(kind.ends_with("NonDeterminismError"), "{case}: {kind}");
        }
    }
    Ok(())
}

// A result can also arrive while the workflow is suspended. It must neither
// act during the suspension nor get lost, reordered or delayed at the resume.
#[test]
fn losers_that_arrive_during_suspension_settle_at_the_resume() -> Result<()> {
    let pause = || event(-1, Event::ExecutionSuspended(Default::default()));
    let resume = || event(-1, Event::ExecutionResumed(Default::default()));
    let following = |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
        let (won, ..) = race_pair(ctx, None)?;
        Ok(json!([won, hello(ctx)?]))
    };
    let later = |retry: Option<PythonRetryPolicy>| {
        move |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
            let (won, mut group, loser) = race_pair(ctx, retry.clone())?;
            let third = hello(ctx)?;
            let lost = match group.wait(ctx, &loser) {
                Ok(value) => value,
                Err(error) => match Context::python_task_failure(&error) {
                    Some(cause) => json!(cause.error_message),
                    None => return Err(error),
                },
            };
            Ok(json!([won, third, lost]))
        }
    };
    let first = || (initial(), "1 task; 2 task");
    let won = || (turn(hellos([1, 2]), 1, vec![completed(1, "1")]), "3 task");
    let paused = |results: Vec<HistoryEvent>| {
        let results = [vec![pause()], results].concat();
        (turn(hellos([3]), 2, results), "")
    };
    for (loser, expected) in [
        (completed(2, "2"), "4 [1,3,2]"),
        (failure(2), r#"4 [1,3,"Kah-BOOOOM!!!"]"#),
    ] {
        replays(
            later(None),
            vec![
                first(),
                won(),
                paused(vec![loser]),
                (turn([], 3, vec![resume(), completed(3, "3")]), expected),
            ],
        )?;
    }
    replays(
        later(None),
        vec![
            first(),
            won(),
            paused(vec![completed(3, "3"), completed(2, "2")]),
            (turn([], 3, vec![resume()]), "4 [1,3,2]"),
        ],
    )?;
    let whole = vec![pause(), completed(2, "2"), resume(), completed(3, "3")];
    replays(
        later(None),
        vec![first(), won(), (turn(hellos([3]), 2, whole), "4 [1,3,2]")],
    )?;
    // The retry delay starts at the clock of the failure, not of the resume.
    replays(
        later(backoff()),
        vec![
            first(),
            won(),
            paused(vec![failure(2)]),
            (turn([], 4, vec![resume()]), "4 timer@7"),
            (
                turn([created(4, 7)], 7, vec![fired(4, 7), completed(3, "3")]),
                "2 task",
            ),
            (turn(hellos([2]), 8, vec![completed(2, "2")]), "5 [1,3,2]"),
        ],
    )?;
    let race = vec![pause(), completed(2, "2"), completed(1, "1")];
    replays(
        following,
        vec![
            first(),
            (turn(hellos([1, 2]), 1, race), ""),
            (turn([], 2, vec![resume()]), "3 task"),
            (turn(hellos([3]), 3, vec![completed(3, "3")]), "4 [2,3]"),
        ],
    )?;
    let decided = vec![completed(1, "1"), pause(), completed(2, "2")];
    replays(
        |ctx, _| Ok(race_pair(ctx, None)?.0),
        vec![first(), (turn(hellos([1, 2]), 1, decided), "3 1")],
    )
}

// A damaged record leaves the cause open. A renamed activity does not: Python
// compares names exactly, unlike Go.
#[test]
fn damaged_records_do_not_fail_the_workflow() -> Result<()> {
    let one = |ctx: &mut Context<'_>, _: Value| hello(ctx);
    let pair = |ctx: &mut Context<'_>, _: Value| {
        let (won, mut group, loser) = race_pair(ctx, None)?;
        Ok(json!([won, group.wait(ctx, &loser)?]))
    };
    let blank = |id| {
        let mut event = failure(id);
        if let Some(Event::TaskFailed(failed)) = &mut event.event_type {
            failed.failure_details = None;
        }
        event
    };
    let child = |ctx: &mut Context<'_>, _: Value| start_child(ctx);
    let mut accepted = vec![];
    let mut lost = kid_failed(1);
    if let Some(Event::SubOrchestrationInstanceFailed(failed)) = &mut lost.event_type {
        failed.failure_details = None;
    }
    if run(
        initial(),
        vec![kid(1, "child", "one"), tick(1), lost],
        child,
    )
    .is_ok()
    {
        accepted.push("child without details");
    }
    for (case, new) in [
        ("unreadable", HistoryEvent::default()),
        ("no details", blank(1)),
    ] {
        let new = vec![scheduled(1, "hello", None), tick(1), new];
        if run(initial(), new, one).is_ok() {
            accepted.push(case);
        }
    }
    let new = turn(hellos([1, 2]), 1, vec![blank(1)]);
    if run(initial(), new, pair).is_ok() {
        accepted.push("group without details");
    }
    assert_eq!(accepted, [""; 0]);
    let renamed = vec![scheduled(1, "HELLO", None), tick(1), completed(1, "1")];
    let response = run(initial(), renamed, one)?;
    end(&response, 1, OrchestrationStatus::Failed);
    Ok(())
}

type Body = fn(&mut Context<'_>, Value) -> Result<Value>;
fn kid(id: i32, name: &str, instance: &str) -> HistoryEvent {
    event(
        id,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            name: name.into(),
            instance_id: instance.into(),
            input: Some("[ 1 ]".into()),
            ..Default::default()
        }),
    )
}
fn kid_done(id: i32, output: &str) -> HistoryEvent {
    event(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: id,
            result: Some(output.into()),
        }),
    )
}
fn kid_failed(id: i32) -> HistoryEvent {
    event(
        -1,
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(TaskFailureDetails::default()),
        }),
    )
}
fn start_child(ctx: &mut Context<'_>) -> Result<Value> {
    let action = Action::CreateSubOrchestration(CreateSubOrchestrationAction {
        name: "child".into(),
        instance_id: "one".into(),
        input: Some("[1]".into()),
        ..Default::default()
    });
    Ok(ctx.python_call(action, None, None, None)?.unwrap())
}
// Render every turn. A refused turn ends the transcript.
fn lines(flow: Body, turns: Vec<Vec<HistoryEvent>>) -> String {
    let (mut past, mut out) = (Vec::new(), Vec::new());
    for new in [vec![initial()], turns].concat() {
        match run(past.clone(), new.clone(), flow) {
            Ok(response) => out.push(transcript(&response)),
            Err(error) => {
                out.push(format!("refused: {error}"));
                break;
            }
        }
        past.extend(new);
    }
    out.join(" | ")
}

// Python matches a schedule by ID, kind and exact name. It ignores another
// version, input, child ID or deadline.
#[test]
fn only_the_kind_and_name_of_a_python_schedule_must_match() {
    let flow: Body = |ctx, _| {
        let first = hello(ctx)?;
        let child = start_child(ctx)?;
        ctx.timer(Duration::from_secs(60))?;
        Ok(json!([first, child]))
    };
    let grouped: Body = |ctx, _| {
        let mut calls = Activities::new();
        let first = calls.schedule("hello", json!(1), backoff());
        let child = calls.schedule_child("child", "one", json!([1]), None)?;
        let both = calls.when_all(&[first, child])?;
        calls.wait(ctx, &both)
    };
    let task = || {
        let mut record = scheduled(1, "hello", Some("2".into()));
        if let Some(Event::TaskScheduled(event)) = &mut record.event_type {
            event.version = Some("9".into());
        }
        record
    };
    let first = || turn([task()], 1, vec![completed(1, "1")]);
    let second = || turn([kid(2, "child", "elsewhere")], 2, vec![kid_done(2, "2")]);
    let actual = [
        lines(
            flow,
            vec![
                first(),
                second(),
                turn([created(3, 30)], 30, vec![fired(3, 30)]),
            ],
        ),
        // The retry timer fired at another time than the replay computes.
        lines(
            grouped,
            vec![
                turn(
                    [task(), kid(2, "child", "elsewhere")],
                    1,
                    vec![kid_done(2, "2"), failure(1)],
                ),
                turn([created(3, 9)], 9, vec![fired(3, 9)]),
                turn([task()], 10, vec![completed(1, "1")]),
            ],
        ),
    ];
    assert_eq!(
        actual,
        [
            "1 task | 2 child | 3 timer@62 | 4 [1,2]",
            "1 task; 2 child | 3 timer@6 | 1 task | 4 [1,2]",
        ]
    );
    for (case, turns) in [
        ("activity name", vec![vec![scheduled(1, "HELLO", None)]]),
        ("activity kind", vec![vec![created(1, 60)]]),
        ("child name", vec![first(), vec![kid(2, "other", "one")]]),
        (
            "child kind",
            vec![first(), vec![scheduled(2, "child", None)]],
        ),
        ("timer kind", vec![first(), second(), hellos([3]).to_vec()]),
    ] {
        let actual = lines(flow, turns);
        assert!(
            actual.contains("failed non-deterministic"),
            "{case}: {actual}"
        );
    }
}

// Python recomputes the logical deadline and never reads the recorded one of a
// schedule. The parts of a long delay continue from the recorded firing, and a
// last part that fires early gets a successor. The transcripts come from the
// pinned Python executor.
#[test]
fn long_python_delays_continue_from_the_recorded_firing() {
    const LONG: Duration = Duration::from_secs(5 * DAY as u64);
    fn weekly() -> PythonRetryPolicy {
        PythonRetryPolicy {
            first_interval: LONG,
            max_attempts: 3,
            ..Default::default()
        }
    }
    let long: Body = |ctx, _| {
        ctx.timer(LONG)?;
        Ok(json!(1))
    };
    let kept: Body = |ctx, _| {
        let timer = ctx.race_timer("go", LONG)?;
        let next = hello(ctx)?;
        timer.wait(ctx)?;
        Ok(next)
    };
    let grouped: Body = |ctx, _| {
        let mut calls = Activities::new();
        let task = calls.schedule("hello", Value::Null, Some(weekly()));
        calls.wait(ctx, &task)
    };
    let single: Body = |ctx, _| {
        let action = Action::ScheduleTask(ScheduleTaskAction {
            name: "hello".into(),
            ..Default::default()
        });
        let limit = Some(Duration::from_secs(3 * DAY as u64));
        Ok(ctx
            .python_call(action, Some(&weekly()), limit, None)?
            .unwrap())
    };
    let part = |id, at| turn([created(id, at)], at, vec![fired(id, at)]);
    let mut undated = fired(1, 0);
    if let Some(Event::TimerFired(timer)) = &mut undated.event_type {
        timer.fire_at = None;
    }
    let retried = || {
        vec![
            turn(hellos([1]), 1, vec![failure(1)]),
            part(2, 2 * DAY),
            part(3, 5 * DAY),
            part(4, 5 * DAY + 1),
            turn(hellos([1]), 5 * DAY + 2, vec![completed(1, "1")]),
        ]
    };
    let retries = "1 task | 2 timer@259201 | 3 timer@432000 | 4 timer@432001 | 1 task | 5 1";
    let mut wrong = vec![];
    for (case, flow, turns, expected) in [
        (
            "last part fires early",
            long,
            vec![part(1, 2 * DAY), part(2, 4 * DAY), part(3, 5 * DAY)],
            "1 timer@259200 | 2 timer@432000 | 3 timer@432000 | 4 1",
        ),
        (
            "one part",
            long,
            vec![part(1, 5 * DAY)],
            "1 timer@259200 | 2 1",
        ),
        (
            "no firing time",
            long,
            vec![turn([created(1, 3 * DAY)], 3 * DAY, vec![undated])],
            "1 timer@259200 | 2 timer@-1577577600",
        ),
        (
            "kept timer",
            kept,
            vec![
                turn([created(1, 2 * DAY)], 1, vec![raised("go", Some("9"))]),
                turn(hellos([2]), 2 * DAY, vec![fired(1, 2 * DAY)]),
                turn(
                    [created(3, 4 * DAY)],
                    4 * DAY,
                    vec![fired(3, 4 * DAY), completed(2, "2")],
                ),
                part(4, 5 * DAY),
            ],
            "1 timer@259200 | 2 task | 3 timer@432000 | 4 timer@432000 | 5 2",
        ),
        ("grouped retry", grouped, retried(), retries),
        ("single retry", single, retried(), retries),
    ] {
        let actual = lines(flow, turns);
        if actual != expected {
            wrong.push(format!("{case}: {actual}"));
        }
    }
    // Python stores whole microseconds, so its last part looks early in Rust.
    let precise = |mut events: Vec<HistoryEvent>, nanos| {
        for event in &mut events {
            match &mut event.event_type {
                Some(Event::OrchestratorStarted(_)) => {
                    event.timestamp.as_mut().unwrap().nanos = 123_456_789
                }
                Some(Event::TimerCreated(timer)) => timer.fire_at.as_mut().unwrap().nanos = nanos,
                Some(Event::TimerFired(timer)) => timer.fire_at.as_mut().unwrap().nanos = nanos,
                _ => {}
            }
        }
        events
    };
    for nanos in [123_456_000, 123_456_789] {
        let past = [initial(), part(1, 3 * DAY)].concat();
        let new = part(2, 5 * DAY);
        let actual = run(precise(past, nanos), precise(new, nanos), long).map(|r| transcript(&r));
        if !matches!(&actual, Ok(line) if line == "3 1") {
            wrong.push(format!("nanos {nanos}: {actual:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

// Python matches a late retry by task ID only. It accepts a result, or a firing,
// whose schedule is missing and still sends the queued action. Its own retry
// tests use such histories, so Rust gives the same actions.
#[test]
fn a_late_retry_accepts_the_histories_that_python_accepts() -> Result<()> {
    let later = |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
        let (won, mut group, loser) = race_pair(ctx, backoff())?;
        let third = hello(ctx)?;
        Ok(json!([won, third, group.wait(ctx, &loser)?]))
    };
    let first = [
        initial(),
        turn(hellos([1, 2]), 1, vec![completed(1, "1"), failure(2)]),
    ]
    .concat();
    let timed = |results| {
        turn(
            [hellos([3]).to_vec(), vec![created(4, 6)]].concat(),
            6,
            results,
        )
    };
    let again = vec![fired(4, 6), scheduled(2, "hello", None), completed(2, "2")];
    for (new, expected) in [
        (timed(again.clone()), ""),
        (timed(vec![fired(4, 6), completed(2, "2")]), "2 task"),
        (turn(hellos([3]), 6, again), "4 timer@6"),
        (timed(vec![fired(4, 6), failure(2)]), "2 task; 5 timer@11"),
    ] {
        assert_eq!(transcript(&run(first.clone(), new, later)?), expected);
    }
    // While the retry waits for its timer, no attempt is open for a result.
    assert!(run(first, timed(vec![completed(2, "2")]), later).is_err());
    // Accept a repetition after the decision, as Python does.
    let late = vec![completed(1, "1"), completed(2, "2"), completed(2, "2")];
    replays(
        |ctx, _| Ok(race_pair(ctx, None)?.0),
        vec![
            (initial(), "1 task; 2 task"),
            (turn(hellos([1, 2]), 1, late), "3 1"),
        ],
    )
}

// Act as the service: record each action, then deliver the next batch. Bit i of
// `split` starts a new batch behind event i of the stage. All actions in order.
fn serve(
    flow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
    stages: &[(i64, Vec<HistoryEvent>)],
    split: usize,
) -> Result<String> {
    let mut past = Vec::new();
    let mut lines = Vec::new();
    let mut batches = vec![initial()];
    let mut bit = 0;
    for (clock, events) in stages {
        batches.push(vec![tick(*clock)]);
        for (index, event) in events.iter().enumerate() {
            batches.last_mut().unwrap().push(event.clone());
            if index + 1 < events.len() {
                if split >> bit & 1 == 1 {
                    batches.push(vec![tick(*clock)]);
                }
                bit += 1;
            }
        }
    }
    let mut records = Vec::new();
    for batch in batches {
        let new = [records, batch].concat();
        let response = run(past.clone(), new.clone(), &flow)?;
        past.extend(new);
        if !response.actions.is_empty() {
            lines.push(transcript(&response));
        }
        records = Vec::new();
        for action in &response.actions {
            records.extend(match action.orchestrator_action_type.as_ref().unwrap() {
                Action::ScheduleTask(task) => Some(scheduled(action.id, &task.name, None)),
                Action::CreateTimer(timer) => {
                    let due = timer.fire_at.unwrap().seconds - clock(0).seconds;
                    Some(created(action.id, due))
                }
                _ => None,
            });
        }
    }
    Ok(lines.join("; "))
}

// A retryable failure and the winning event can arrive together or apart. The
// timer must keep its ID and place, and its records must reach no other call.
#[test]
fn a_kept_timer_keeps_its_place_in_every_split_of_the_history() -> Result<()> {
    let flow = |wait: bool, cancel: bool| {
        move |ctx: &mut Context<'_>, _: Value| -> Result<Value> {
            let (won, mut group, loser) = race_pair(ctx, backoff())?;
            let mut timer = ctx.race_timer("go", Duration::from_secs(60))?;
            let event = timer.event().cloned();
            if cancel {
                assert!(timer.cancel(ctx));
            }
            let fifth = hello(ctx)?;
            if wait {
                timer.wait(ctx)?;
            }
            Ok(json!([won, event, fifth, group.wait(ctx, &loser)?]))
        }
    };
    let race = |events: Vec<HistoryEvent>| (1, events);
    let go = || raised("go", Some("9"));
    let last = || (62, vec![completed(2, "2")]);
    let results = [
        vec![fired(4, 6), fired(3, 61), completed(5, "5")],
        vec![completed(5, "5"), fired(4, 6), fired(3, 61)],
        vec![fired(3, 61), completed(5, "5"), fired(4, 6)],
    ];
    let expected = "1 task; 2 task; 3 timer@61; 4 timer@6; 5 task; 2 task; 6 [1,9,5,2]";
    for wait in [false, true] {
        for results in &results {
            let stages = [
                race(vec![completed(1, "1"), failure(2), go()]),
                (61, results.clone()),
                last(),
            ];
            for split in 0..16 {
                let actual = serve(flow(wait, false), &stages, split)?;
                assert_eq!(actual, expected, "wait {wait}, split {split:04b}");
            }
        }
    }
    // The event can also precede the failure, or both can precede the race.
    let stages = [
        race(vec![completed(1, "1"), go(), failure(2)]),
        (61, vec![fired(5, 6), fired(3, 61), completed(4, "4")]),
        last(),
    ];
    for split in 0..16 {
        assert_eq!(
            serve(flow(true, false), &stages, split)?,
            "1 task; 2 task; 3 timer@61; 4 task; 5 timer@6; 2 task; 6 [1,9,4,2]",
            "split {split:04b}"
        );
    }
    // A cancelled timer is only sent if a turn ended while the race was open.
    let stages = [
        race(vec![completed(1, "1"), failure(2), go()]),
        (61, vec![completed(5, "5"), fired(4, 6)]),
        last(),
    ];
    for split in 0..8 {
        let timer = if split & 3 == 0 { "" } else { "3 timer@61; " };
        assert_eq!(
            serve(flow(false, true), &stages, split)?,
            format!("1 task; 2 task; {timer}4 timer@6; 5 task; 2 task; 6 [1,9,5,2]"),
            "split {split:03b}"
        );
    }
    // A long delay sends its next chunk while the workflow awaits an activity.
    let stages = [
        (0, vec![go()]),
        (3 * DAY, vec![fired(1, 3 * DAY)]),
        (5 * DAY, vec![fired(3, 5 * DAY), completed(2, "2")]),
    ];
    for split in 0..2 {
        let actual = serve(
            |ctx, _| {
                let timer = ctx.race_timer("go", Duration::from_secs(5 * DAY as u64))?;
                let next = hello(ctx)?;
                timer.wait(ctx)?;
                Ok(next)
            },
            &stages,
            split,
        )?;
        assert_eq!(actual, "1 timer@259200; 2 task; 3 timer@432000; 4 2");
    }
    Ok(())
}

// Python tasks need the clock for a retry delay only.
#[test]
fn a_bad_clock_stops_only_a_retry_delay() -> Result<()> {
    let bad = || {
        let mut marker = tick(0);
        marker.timestamp.as_mut().unwrap().nanos = -1;
        vec![marker, start(None)]
    };
    let mut wrong = vec![];
    for (case, timeout, outcome, expected) in [
        ("result", Some(60), completed(1, "1"), Some(true)),
        ("delay", None, failure(1), Some(false)),
        ("limited delay", Some(60), failure(1), None),
    ] {
        let policy = PythonRetryPolicy {
            timeout: timeout.map(Duration::from_secs),
            ..backoff().unwrap()
        };
        for group in [false, true] {
            let new = turn(hellos([1]), 1, vec![outcome.clone()]);
            let response = run(bad(), new, |ctx, _| {
                if group {
                    let mut calls = Activities::new();
                    let task = calls.schedule("hello", Value::Null, Some(policy.clone()));
                    return calls.start(ctx)?.wait(ctx, &task);
                }
                let action = Action::ScheduleTask(ScheduleTaskAction {
                    name: "hello".into(),
                    ..Default::default()
                });
                Ok(ctx.python_call(action, Some(&policy), None, None)?.unwrap())
            });
            let seen = response.as_ref().ok().map(|response| {
                matches!(action(response, 0), Action::CompleteOrchestration(end)
                    if end.result.as_deref() == Some("1"))
            });
            let timer = response
                .as_ref()
                .is_ok_and(|response| matches!(action(response, 0), Action::CreateTimer(_)));
            if seen != expected || timer != (expected == Some(false)) {
                wrong.push(format!("{case} group {group}: {response:?}"));
            }
        }
    }
    assert_eq!(wrong, [""; 0]);
    Ok(())
}

// Insert one late record at each place from `after`, and split each history at
// every point. Return the distinct final decisions and refusals.
fn decisions(
    base: &[HistoryEvent],
    late: &HistoryEvent,
    places: std::ops::RangeInclusive<usize>,
    run: impl Fn(Vec<HistoryEvent>, Vec<HistoryEvent>) -> Result<OrchestratorResponse>,
) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    for place in places {
        let mut history = base.to_vec();
        history.insert(place, late.clone());
        for cut in 0..history.len() {
            let (past, new) = history.split_at(cut);
            seen.insert(match run(past.to_vec(), new.to_vec()) {
                Ok(response) => transcript(&response),
                Err(error) => format!("refused at {place}: {error}"),
            });
            if cut > 1
                && let Err(error) = run(past.to_vec(), vec![new[0].clone()])
            {
                seen.insert(format!("refused at {place}: {error}"));
            }
        }
    }
    seen.into_iter().collect()
}

// The pinned Python executor gives the same decisions for each history.
#[test]
fn results_that_nobody_awaits_do_not_refuse_the_turn() -> Result<()> {
    let counter = EntityId::python("Counter", "myCounter")?;
    let rest = |ctx: &mut Context<'_>| {
        ctx.timer(Duration::from_secs(60))?;
        hello(ctx)
    };
    let history = |started: HistoryEvent| {
        let mut events = initial();
        events.extend(turn([started, created(2, 60)], 60, vec![fired(2, 60)]));
        events.extend(turn(hellos([3]), 61, vec![completed(3, "3")]));
        events
    };
    let activity = |ctx: &mut Context<'_>, _: Value| {
        let mut calls = Activities::new();
        let _ = calls.schedule("hello", Value::Null, None);
        let _ = calls.start(ctx)?;
        rest(ctx)
    };
    let child = |ctx: &mut Context<'_>, _: Value| {
        let mut calls = Activities::new();
        let _ = calls.schedule_child("child", "one", json!([1]), None)?;
        let _ = calls.start(ctx)?;
        rest(ctx)
    };
    let entity = |ctx: &mut Context<'_>, turn: &mut EntityTurn| {
        let _ = turn.call(ctx, &counter, "get", None)?;
        rest(ctx)
    };
    for late in [completed(1, "1"), failure(1)] {
        let base = history(scheduled(1, "hello", None));
        let actual = decisions(&base, &late, 3..=base.len(), |past, new| {
            run(past, new, activity)
        });
        assert_eq!(actual, ["4 3"], "activity");
    }
    for late in [kid_done(1, "1"), kid_failed(1)] {
        let base = history(kid(1, "child", "one"));
        let actual = decisions(&base, &late, 3..=base.len(), |past, new| {
            run(past, new, child)
        });
        assert_eq!(actual, ["4 3"], "child");
    }
    let first = entities(vec![], initial(), entity, || Ok(()))?;
    let id = call_id(&first);
    for reply in [
        r#"{"result":"5"}"#,
        r#"{"result":null,"failureDetails":{"ErrorType":"ValueError","ErrorMessage":"x"}}"#,
    ] {
        let base = history(sent(1, &counter, Some(id)));
        let late = raised(id, Some(reply));
        let actual = decisions(&base, &late, 3..=base.len(), |past, new| {
            entities(past, new, entity, || Ok(()))
        });
        assert_eq!(actual, ["4 3"], "entity call");
    }

    // The retry timer of a loser fires after the race, up to the last event.
    let race = |ctx: &mut Context<'_>, _: Value| {
        let (won, ..) = race_pair(ctx, backoff())?;
        Ok(json!([won, hello(ctx)?]))
    };
    let mut base = initial();
    base.extend(turn(hellos([1, 2]), 0, vec![failure(2)]));
    base.extend(turn([created(3, 5)], 1, vec![completed(1, "1")]));
    base.extend(turn(hellos([4]), 5, vec![completed(4, "4")]));
    let timer = |places| {
        decisions(&base, &fired(3, 5), places, |past, new| {
            run(past, new, race)
        })
    };
    let end = base.len();
    // Python also sends the next attempt when the timer fires before the end.
    assert_eq!(timer(7..=end - 1), ["2 task; 5 [1,4]"]);
    assert_eq!(timer(end..=end), ["5 [1,4]"]);
    Ok(())
}
