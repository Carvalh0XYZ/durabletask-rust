//! Python executor history across activity, child, retry and completion turns.
use anyhow::Result;
use durabletask::{
    Context, PythonRetryPolicy as RetryPolicy, Workflow,
    rollover::{ContinueAsNew, RolloverProtocol},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

const DAY: i64 = 86400;

fn time(s: i64) -> Timestamp {
    Timestamp {
        seconds: 1_577_836_800 + s,
        nanos: 0,
    }
}
fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        event_type: Some(event),
        timestamp: Some(time(0)),
    }
}
fn turn(s: i64) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(time(s)),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}
fn history(child: bool) -> OrchestratorRequest {
    let schedule = if child {
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: "child-instance".into(),
            name: "child".into(),
            ..Default::default()
        })
    } else {
        Event::TaskScheduled(TaskScheduledEvent {
            name: "activity".into(),
            ..Default::default()
        })
    };
    OrchestratorRequest {
        instance_id: "parent".into(),
        past_events: vec![
            turn(0),
            record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: "parent".into(),
                    ..Default::default()
                }),
            ),
            record(1, schedule),
        ],
        ..Default::default()
    }
}
fn failed(child: bool, details: TaskFailureDetails) -> HistoryEvent {
    let failure_details = Some(details);
    record(
        -1,
        if child {
            Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                task_scheduled_id: 1,
                failure_details,
            })
        } else {
            Event::TaskFailed(TaskFailedEvent {
                task_scheduled_id: 1,
                failure_details,
            })
        },
    )
}
fn fired(id: i32, s: i64) -> HistoryEvent {
    record(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: id,
            fire_at: Some(time(s)),
        }),
    )
}
fn policy(seconds: u64, max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        first_interval: Duration::from_secs(seconds),
        max_attempts,
        ..Default::default()
    }
}
fn tags() -> HashMap<String, String> {
    HashMap::from([
        ("durabletask.displayName".into(), "reserve_inventory".into()),
        ("custom".into(), "value".into()),
    ])
}

#[derive(Default)]
struct Parent {
    child: bool,
    retry: Option<RetryPolicy>,
    catch: bool,
    typed: bool,
    race: bool,
    roll: bool,
    limit: Option<Duration>,
    tagged: bool,
}
impl Workflow for Parent {
    const NAME: &'static str = "parent";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["activity"];
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("replay cannot invoke handlers")
    }
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let action = if self.child {
            Action::CreateSubOrchestration(CreateSubOrchestrationAction {
                instance_id: "child-instance".into(),
                name: "child".into(),
                ..Default::default()
            })
        } else {
            Action::ScheduleTask(ScheduleTaskAction {
                name: "activity".into(),
                tags: if self.tagged { tags() } else { HashMap::new() },
                ..Default::default()
            })
        };
        if self.typed {
            #[derive(serde::Deserialize)]
            struct Message {
                message: String,
            }
            let result = ctx
                .python_call::<Message>(action, None, None, None)?
                .unwrap();
            assert_eq!(result.message, "hi");
            return Ok(json!(result.message));
        }
        match ctx.python_call::<Value>(
            action,
            self.retry.as_ref(),
            self.limit,
            self.race.then_some("done"),
        ) {
            Ok(Some(value)) => Ok(value),
            Ok(None) => {
                assert!(self.race);
                if self.roll {
                    ctx.continue_as_new(ContinueAsNew {
                        input: Some(json!("next")),
                        ..Default::default()
                    })?;
                }
                Ok(json!("done"))
            }
            Err(error) => {
                if self.catch
                    && let Some(details) = Context::python_task_failure(&error)
                {
                    assert_eq!(details.error_type, "builtins.ValueError");
                    assert_eq!(details.error_message, "Permanent failure");
                    return Ok(json!("compensated"));
                }
                Err(error)
            }
        }
    }
}
fn replay(parent: &Parent, req: &OrchestratorRequest) -> Vec<OrchestratorAction> {
    RolloverProtocol::Python
        .replay_turn(parent, req.clone())
        .unwrap()
        .actions
}
fn action(a: &OrchestratorAction) -> &Action {
    a.orchestrator_action_type.as_ref().unwrap()
}
fn only(actions: &[OrchestratorAction]) -> &OrchestratorAction {
    assert_eq!(actions.len(), 1);
    &actions[0]
}
fn end(a: &OrchestratorAction, status: OrchestrationStatus) -> &CompleteOrchestrationAction {
    let Action::CompleteOrchestration(c) = action(a) else {
        panic!("missing completion {a:?}")
    };
    assert_eq!(c.orchestration_status, i32::from(status));
    c
}
fn timer(a: &OrchestratorAction, id: i32, s: i64) {
    assert_eq!(a.id, id);
    assert_eq!(
        action(a),
        &Action::CreateTimer(CreateTimerAction {
            fire_at: Some(time(s))
        })
    );
}
fn retry(a: &OrchestratorAction, child: bool) {
    assert_eq!(a.id, 1);
    match action(a) {
        Action::CreateSubOrchestration(c) if child => {
            assert_eq!(c.name, "child");
            assert_eq!(c.instance_id, "child-instance")
        }
        Action::ScheduleTask(t) if !child => assert_eq!(t.name, "activity"),
        _ => panic!("wrong retry {a:?}"),
    }
}
fn commit(req: &mut OrchestratorRequest) {
    req.past_events.append(&mut req.new_events);
}
#[test]
fn completed_calls_decode_the_requested_result() {
    for (child, typed, raw, expected) in [
        (false, false, r#""done!""#, r#""done!""#),
        (true, false, "42", "42"),
        (true, false, "", "null"),
        (false, false, "", "null"),
        (false, true, r#"{"message":"hi"}"#, r#""hi""#),
    ] {
        let mut req = history(child);
        let result = Some(raw.to_owned());
        req.new_events.push(record(
            -1,
            if child {
                Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                    task_scheduled_id: 1,
                    result,
                })
            } else {
                Event::TaskCompleted(TaskCompletedEvent {
                    task_scheduled_id: 1,
                    result,
                })
            },
        ));
        let actions = replay(
            &Parent {
                child,
                typed,
                ..Default::default()
            },
            &req,
        );
        assert_eq!(
            end(only(&actions), OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some(expected)
        );
    }
}
#[test]
fn unhandled_activity_preserves_the_original_properties() {
    let mut req = history(false);
    let mut cause = TaskFailureDetails {
        error_type: "builtins.ValueError".into(),
        error_message: "boom".into(),
        ..Default::default()
    };
    cause.properties.insert(
        "code".into(),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue("VALUE".into())),
        },
    );
    req.new_events.push(failed(false, cause.clone()));
    let actions = replay(&Parent::default(), &req);
    let failure = end(only(&actions), OrchestrationStatus::Failed)
        .failure_details
        .as_ref()
        .unwrap();
    assert_eq!(failure.error_type, "durabletask.task.TaskFailedError");
    assert_eq!(failure.inner_failure.as_deref(), Some(&cause));
}
#[test]
fn only_permanent_failures_reach_the_caller_before_retry() {
    for child in [false, true] {
        for flag in [None, Some(false), Some(true)] {
            for past in [false, true] {
                for catch in [false, true] {
                    let parent = Parent {
                        child,
                        catch,
                        retry: Some(policy(1, 3)),
                        ..Default::default()
                    };
                    let mut req = history(child);
                    let mut details = TaskFailureDetails {
                        error_type: "builtins.ValueError".into(),
                        error_message: "Permanent failure".into(),
                        stack_trace: Some("original".into()),
                        ..Default::default()
                    };
                    if let Some(value) = flag {
                        details.is_non_retriable = value;
                    }
                    req.new_events.push(turn(0));
                    let event = failed(child, details.clone());
                    if past {
                        req.past_events.push(event)
                    } else {
                        req.new_events.push(event)
                    }
                    let actions = replay(&parent, &req);
                    let first = only(&actions);
                    if flag == Some(true) {
                        if catch {
                            assert_eq!(
                                end(first, OrchestrationStatus::Completed).result.as_deref(),
                                Some(r#""compensated""#)
                            );
                        } else {
                            assert_eq!(
                                end(first, OrchestrationStatus::Failed)
                                    .failure_details
                                    .as_ref()
                                    .unwrap()
                                    .inner_failure
                                    .as_deref(),
                                Some(&details)
                            );
                        }
                    } else {
                        timer(first, 2, 1);
                        commit(&mut req);
                        req.new_events = vec![turn(1), fired(2, 1)];
                        let actions = replay(&parent, &req);
                        let calls: Vec<_> = actions
                            .into_iter()
                            .filter(|a| {
                                matches!(
                                    action(a),
                                    Action::ScheduleTask(_) | Action::CreateSubOrchestration(_)
                                )
                            })
                            .collect();
                        retry(only(&calls), child);
                    }
                }
            }
        }
    }
}
fn exhaust(settings: RetryPolicy, delays: &[i64], tagged: bool) {
    let parent = Parent {
        retry: Some(settings),
        tagged,
        ..Default::default()
    };
    let mut req = history(false);
    let mut now = 0;
    for (i, delay) in delays.iter().enumerate() {
        req.new_events = vec![
            turn(now),
            failed(
                false,
                TaskFailureDetails {
                    error_message: "Kah-BOOOOM!!!".into(),
                    ..Default::default()
                },
            ),
        ];
        let actions = replay(&parent, &req);
        assert_eq!(actions.len(), if i == 0 { 1 } else { i + 2 });
        let id = i32::try_from(i).unwrap() + 2;
        now += delay;
        timer(actions.last().unwrap(), id, now);
        commit(&mut req);
        req.new_events = vec![turn(now), fired(id, now)];
        let actions = replay(&parent, &req);
        assert_eq!(actions.len(), i + 2);
        retry(&actions[1], false);
        assert_eq!(
            actions
                .iter()
                .filter(|a| matches!(action(a), Action::ScheduleTask(_)))
                .count(),
            1
        );
        if tagged {
            let Action::ScheduleTask(task) = action(&actions[1]) else {
                unreachable!()
            };
            assert_eq!(task.tags, tags());
        }
        commit(&mut req);
    }
    req.new_events = vec![
        turn(now),
        failed(
            false,
            TaskFailureDetails {
                error_message: "Kah-BOOOOM!!!".into(),
                ..Default::default()
            },
        ),
    ];
    let actions = replay(&parent, &req);
    assert_eq!(actions.len(), delays.len() + 2);
    let last = actions.last().unwrap();
    assert_eq!(last.id, i32::try_from(delays.len()).unwrap() + 2);
    assert!(
        end(last, OrchestrationStatus::Failed)
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("Activity task #1 failed: Kah-BOOOOM!!!")
    );
}
#[test]
fn retries_keep_order_tags_and_bounds_until_exhaustion() {
    exhaust(policy(0, 2), &[0], false);
    exhaust(
        RetryPolicy {
            max_interval: Some(Duration::ZERO),
            ..policy(1, 2)
        },
        &[0],
        true,
    );
    let parent = Parent {
        retry: Some(RetryPolicy {
            timeout: Some(Duration::ZERO),
            ..policy(1, 2)
        }),
        ..Default::default()
    };
    let mut expired = history(false);
    expired
        .new_events
        .push(failed(false, TaskFailureDetails::default()));
    let response = replay(&parent, &expired);
    end(only(&response), OrchestrationStatus::Failed);
    exhaust(
        RetryPolicy {
            backoff_coefficient: 2.,
            max_interval: Some(Duration::from_secs(10)),
            timeout: Some(Duration::from_secs(50)),
            ..policy(1, 6)
        },
        &[1, 2, 4, 8, 10],
        false,
    );
    exhaust(
        RetryPolicy {
            backoff_coefficient: 2.,
            ..policy(1, 3)
        },
        &[1, 2],
        false,
    );
    exhaust(policy(5, 3), &[5, 5], false);
    exhaust(policy(1, 3), &[1, 1], true);
}
#[test]
fn ten_day_retry_resends_only_after_the_last_chunk() {
    let parent = Parent {
        retry: Some(policy(864000, 2)),
        limit: Some(Duration::from_secs(259200)),
        ..Default::default()
    };
    let mut req = history(false);
    req.new_events = vec![turn(0), failed(false, TaskFailureDetails::default())];
    for (id, days) in [(2, 3), (3, 6), (4, 9), (5, 10)] {
        let actions = replay(&parent, &req);
        timer(actions.last().unwrap(), id, days * DAY);
        assert!(
            actions
                .iter()
                .all(|a| matches!(action(a), Action::CreateTimer(_)))
        );
        commit(&mut req);
        req.new_events = vec![turn(days * DAY), fired(id, days * DAY)];
    }
    let actions = replay(&parent, &req);
    retry(actions.last().unwrap(), false);
}
#[test]
fn only_active_calls_resume_after_a_committed_retry_timer() {
    use OrchestrationStatus::{Completed, ContinuedAsNew, Terminated};
    for child in [false, true] {
        for (delay, limit, first) in [
            (3600, None, 3600),
            (3600, Some(259200), 3600),
            (10 * DAY, None, 10 * DAY),
            (10 * DAY, Some(259200), 3 * DAY),
        ] {
            for terminal in [
                None,
                Some(Completed),
                Some(ContinuedAsNew),
                Some(Terminated),
            ] {
                let parent = Parent {
                    child,
                    retry: Some(policy(delay.try_into().unwrap(), 2)),
                    race: true,
                    roll: terminal == Some(ContinuedAsNew),
                    limit: limit.map(Duration::from_secs),
                    ..Default::default()
                };
                let mut req = history(child);
                req.past_events.extend([
                    failed(
                        child,
                        TaskFailureDetails {
                            error_message: "retry me".into(),
                            ..Default::default()
                        },
                    ),
                    record(
                        2,
                        Event::TimerCreated(TimerCreatedEvent {
                            fire_at: Some(time(first)),
                        }),
                    ),
                ]);
                if let Some(status) = terminal {
                    req.new_events.push(record(
                        -1,
                        if status == Terminated {
                            Event::ExecutionTerminated(ExecutionTerminatedEvent::default())
                        } else {
                            Event::EventRaised(EventRaisedEvent {
                                name: "done".into(),
                                input: Some("true".into()),
                            })
                        },
                    ));
                }
                req.new_events.push(fired(2, first));
                let actions = replay(&parent, &req);
                let decision = only(&actions);
                if let Some(status) = terminal {
                    end(decision, status);
                } else if first < delay {
                    timer(decision, 3, 6 * DAY);
                } else {
                    retry(decision, child);
                }
            }
        }
    }
}

#[test]
fn retry_timer_obeys_the_exclusive_deadline_at_delivery() {
    for child in [false, true] {
        for (due, delivery, expired) in [(4, 4, false), (4, 5, true), (5, 5, true), (6, 6, true)] {
            let parent = Parent {
                child,
                retry: Some(RetryPolicy {
                    timeout: Some(Duration::from_secs(5)),
                    ..policy(due, 3)
                }),
                ..Default::default()
            };
            let mut req = history(child);
            req.new_events = vec![
                turn(0),
                failed(
                    child,
                    TaskFailureDetails {
                        error_message: "first failure".into(),
                        ..Default::default()
                    },
                ),
            ];
            timer(only(&replay(&parent, &req)), 2, due as i64);
            commit(&mut req);
            req.past_events.push(record(
                2,
                Event::TimerCreated(TimerCreatedEvent {
                    fire_at: Some(time(due as i64)),
                }),
            ));
            req.new_events = vec![turn(delivery), fired(2, due as i64)];
            let actions = replay(&parent, &req);
            if expired {
                let failure = end(only(&actions), OrchestrationStatus::Failed)
                    .failure_details
                    .as_ref()
                    .unwrap();
                assert_eq!(
                    failure.inner_failure.as_ref().unwrap().error_message,
                    "first failure"
                );
            } else {
                retry(only(&actions), child);
            }
        }
    }
}

#[test]
fn committed_retry_after_deadline_replays_without_resending() {
    for child in [false, true] {
        let parent = Parent {
            child,
            retry: Some(RetryPolicy {
                timeout: Some(Duration::from_secs(5)),
                ..policy(6, 3)
            }),
            ..Default::default()
        };
        let mut req = history(child);
        let schedule = req.past_events.last().unwrap().clone();
        req.past_events.extend([
            turn(0),
            failed(child, TaskFailureDetails::default()),
            record(
                2,
                Event::TimerCreated(TimerCreatedEvent {
                    fire_at: Some(time(6)),
                }),
            ),
            turn(6),
            fired(2, 6),
            schedule,
        ]);
        let result = Some("42".into());
        req.new_events = vec![
            turn(7),
            record(
                -1,
                if child {
                    Event::SubOrchestrationInstanceCompleted(
                        SubOrchestrationInstanceCompletedEvent {
                            task_scheduled_id: 1,
                            result,
                        },
                    )
                } else {
                    Event::TaskCompleted(TaskCompletedEvent {
                        task_scheduled_id: 1,
                        result,
                    })
                },
            ),
        ];
        let actions = replay(&parent, &req);
        assert_eq!(
            end(only(&actions), OrchestrationStatus::Completed)
                .result
                .as_deref(),
            Some("42")
        );
    }
}
