// Microsoft durabletask-go/task/retry_policy_test.go and retry_observability_test.go.
use anyhow::Result;
use durabletask::{
    Context, DeterministicMismatch, Workflow, replay_turn,
    retry_policy::{RetryMetric, RetryOptions, RetryPolicy},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::Value;
use std::{cell::RefCell, time::Duration};

const EPOCH: i64 = 1_700_000_000;
const SECOND: i64 = 1_000_000_000;

struct Scenario {
    options: RetryOptions,
    metrics: RefCell<Vec<RetryMetric>>,
}
impl Scenario {
    fn new(policy: RetryPolicy, child: bool) -> Self {
        let options = if child {
            RetryOptions::sub_orchestration(&policy)
        } else {
            RetryOptions::activity(&policy)
        }
        .unwrap();
        Self {
            options,
            metrics: RefCell::default(),
        }
    }
    fn bounded() -> Self {
        Self::new(
            RetryPolicy {
                max_attempts: 3,
                initial_retry_interval_ns: 10 * SECOND,
                retry_timeout_ns: 60 * SECOND,
                ..Default::default()
            },
            false,
        )
    }
}
impl Workflow for Scenario {
    const NAME: &'static str = "precise-retry";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["flaky"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        ctx.call_with_retry("flaky", None, &self.options)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        panic!("replay must never invoke handlers")
    }
    fn on_retry(&self, metric: RetryMetric) {
        self.metrics.borrow_mut().push(metric);
    }
}
fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        event_type: Some(event),
        ..Default::default()
    }
}
fn time(ns: i64) -> Timestamp {
    Timestamp {
        seconds: EPOCH + ns / SECOND,
        nanos: i32::try_from(ns % SECOND).unwrap(),
    }
}
fn turn(ns: i64) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(time(ns)),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}
fn scheduled(id: i32, child: bool) -> HistoryEvent {
    record(
        id,
        if child {
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                instance_id: format!("instance:{id:04x}"),
                name: "flaky".into(),
                ..Default::default()
            })
        } else {
            Event::TaskScheduled(TaskScheduledEvent {
                name: "flaky".into(),
                ..Default::default()
            })
        },
    )
}
fn start(child: bool) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        past_events: vec![
            turn(0),
            record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: Scenario::NAME.into(),
                    orchestration_instance: Some(OrchestrationInstance {
                        instance_id: "instance".into(),
                        execution_id: None,
                    }),
                    ..Default::default()
                }),
            ),
            scheduled(0, child),
        ],
        ..Default::default()
    }
}
fn failed(id: i32, child: bool, kind: &str, message: &str) -> HistoryEvent {
    let failure_details = Some(TaskFailureDetails {
        error_type: kind.into(),
        error_message: message.into(),
        ..Default::default()
    });
    record(
        -1,
        if child {
            Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                task_scheduled_id: id,
                failure_details,
            })
        } else {
            Event::TaskFailed(TaskFailedEvent {
                task_scheduled_id: id,
                failure_details,
            })
        },
    )
}
fn action(w: &Scenario, req: &OrchestratorRequest, id: i32) -> Action {
    let response = replay_turn(w, req.clone()).unwrap();
    assert_eq!(response.actions.len(), 1);
    let only = response.actions.into_iter().next().unwrap();
    assert_eq!(only.id, id);
    only.orchestrator_action_type.unwrap()
}
fn commit(req: &mut OrchestratorRequest) {
    req.past_events.append(&mut req.new_events);
}
#[test]
fn deadline_failure_completes_without_scheduling_more_work() {
    let w = Scenario::bounded();
    let mut req = start(false);
    req.new_events = vec![
        turn(55 * SECOND),
        failed(0, false, "TransientFailure", "retry me"),
    ];
    let Action::CompleteOrchestration(end) = action(&w, &req, 1) else {
        panic!("expected terminal failure")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    assert!(w.metrics.borrow().is_empty());
}
#[test]
fn redelivered_failure_keeps_the_original_deadline() {
    let w = Scenario::bounded();
    let mut req = start(false);
    req.new_events = vec![
        turn(5 * SECOND),
        failed(0, false, "TransientFailure", "retry me"),
    ];
    let timer = action(&w, &req, 1);
    assert_eq!(
        timer,
        Action::CreateTimer(CreateTimerAction {
            fire_at: Some(time(15 * SECOND))
        })
    );
    commit(&mut req);
    assert_eq!(action(&w, &req, 1), timer);
    assert_eq!(w.metrics.borrow().len(), 1);
}
fn observed() -> Scenario {
    Scenario::new(
        RetryPolicy {
            max_attempts: 2,
            initial_retry_interval_ns: SECOND,
            ..Default::default()
        },
        false,
    )
}
#[test]
fn new_failure_reports_one_metric_and_timer() {
    let w = observed();
    let mut req = start(false);
    req.new_events = vec![turn(0), failed(0, false, "flaky", "try again")];
    assert!(matches!(action(&w, &req, 1), Action::CreateTimer(_)));
    let metrics = w.metrics.borrow();
    assert_eq!(metrics.len(), 1);
    let metric = &metrics[0];
    assert_eq!(metric.task_name, "flaky");
    assert_eq!((metric.failed_attempt, metric.next_attempt), (1, 2));
    assert_eq!(metric.delay, Duration::from_secs(1));
}
#[test]
fn committed_failure_emits_no_metric_or_duplicate_timer() {
    let w = observed();
    let mut req = start(false);
    req.past_events.extend([
        failed(0, false, "flaky", "try again"),
        record(1, Event::TimerCreated(TimerCreatedEvent { fire_at: None })),
    ]);
    assert!(replay_turn(&w, req.clone()).unwrap().actions.is_empty());
    assert!(w.metrics.borrow().is_empty());
    let fire = |timer_id, fire_at| {
        vec![
            turn(SECOND),
            record(-1, Event::TimerFired(TimerFiredEvent { timer_id, fire_at })),
        ]
    };
    req.new_events = fire(2, Some(time(SECOND)));
    assert!(replay_turn(&w, req.clone()).is_err());
    // Go ignores the recorded deadlines of a delay that has one part.
    for fire_at in [Some(time(SECOND)), Some(time(SECOND + 1)), None] {
        req.new_events = fire(1, fire_at);
        let Action::ScheduleTask(task) = action(&w, &req, 2) else {
            panic!("expected next activity")
        };
        assert_eq!(task.name, "flaky");
    }
    assert!(w.metrics.borrow().is_empty());
}

#[test]
fn both_task_kinds_replay_exact_submillisecond_delays() {
    for child in [false, true] {
        for (initial, coefficient, cap, delays) in [
            (500_000, 0.5, 0, [500_000, 250_000]),
            (500_000, 1.5, 0, [500_000, 750_000]),
            (1_500_000, 0.5, 750_000, [750_000, 750_000]),
            (500_000, 1e-200, 0, [500_000, 1]),
        ] {
            let w = Scenario::new(
                RetryPolicy {
                    max_attempts: 3,
                    initial_retry_interval_ns: initial,
                    backoff_coefficient: coefficient,
                    max_retry_interval_ns: cap,
                    ..Default::default()
                },
                child,
            );
            let mut now = 0;
            let mut req = start(child);
            for (id, delay) in [0, 2].into_iter().zip(delays) {
                req.new_events = vec![turn(now), failed(id, child, "Transient", "retry")];
                let timer = action(&w, &req, id + 1);
                commit(&mut req);
                assert_eq!(action(&w, &req, id + 1), timer);
                now += delay;
                let fire_at = Some(time(now));
                assert_eq!(timer, Action::CreateTimer(CreateTimerAction { fire_at }));
                req.past_events.push(record(
                    id + 1,
                    Event::TimerCreated(TimerCreatedEvent { fire_at }),
                ));
                req.new_events = vec![
                    turn(now),
                    record(
                        -1,
                        Event::TimerFired(TimerFiredEvent {
                            timer_id: id + 1,
                            fire_at,
                        }),
                    ),
                ];
                match action(&w, &req, id + 2) {
                    Action::ScheduleTask(a) if !child => assert_eq!(a.name, "flaky"),
                    Action::CreateSubOrchestration(a) if child => {
                        assert_eq!(a.name, "flaky");
                        assert_eq!(a.instance_id, format!("instance:{:04x}", id + 2));
                    }
                    other => panic!("unexpected retry {other:?}"),
                }
                commit(&mut req);
                req.past_events.push(scheduled(id + 2, child));
            }
            let result = Some(r#""done""#.into());
            let completed = if child {
                Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                    task_scheduled_id: 4,
                    result,
                })
            } else {
                Event::TaskCompleted(TaskCompletedEvent {
                    task_scheduled_id: 4,
                    result,
                })
            };
            req.new_events = vec![turn(now), record(-1, completed)];
            let terminal = action(&w, &req, 5);
            commit(&mut req);
            assert_eq!(action(&w, &req, 5), terminal);
            let Action::CompleteOrchestration(end) = terminal else {
                panic!("expected completion")
            };
            assert_eq!(end.result.as_deref(), Some(r#""done""#));
            assert_eq!(
                end.orchestration_status,
                i32::from(OrchestrationStatus::Completed)
            );
            assert_eq!(w.metrics.borrow().len(), 2);
        }
    }
}
#[test]
fn child_replay_rejects_an_activity_result_or_a_failure_without_details() {
    let w = Scenario::new(
        RetryPolicy {
            initial_retry_interval_ns: SECOND,
            ..Default::default()
        },
        true,
    );
    let mut req = start(true);
    req.new_events = vec![failed(0, false, "Transient", "retry")];
    assert!(replay_turn(&w, req.clone()).is_err());
    let mut blank = failed(0, true, "", "");
    let Some(Event::SubOrchestrationInstanceFailed(e)) = &mut blank.event_type else {
        unreachable!()
    };
    e.failure_details = None;
    req.new_events = vec![blank];
    let error = replay_turn(&w, req).unwrap_err();
    assert!(!error.is::<DeterministicMismatch>(), "{error}");
}

fn terminated(output: &str) -> HistoryEvent {
    record(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(output.into()),
            recurse: true,
        }),
    )
}
fn suspended() -> HistoryEvent {
    record(-1, Event::ExecutionSuspended(Default::default()))
}
fn resumed() -> HistoryEvent {
    record(-1, Event::ExecutionResumed(Default::default()))
}
fn stopped(response: &OrchestratorResponse, id: i32) {
    let last = response.actions.last().unwrap();
    assert_eq!(last.id, id);
    let Some(Action::CompleteOrchestration(end)) = &last.orchestrator_action_type else {
        panic!("expected a terminal decision, got {last:?}")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Terminated)
    );
    assert_eq!(end.result.as_deref(), Some(r#""stopped""#));
    assert_eq!(end.failure_details, None);
}

// Go keeps sends made earlier in the turn, then numbers termination after them.
#[test]
fn termination_settles_a_waiting_backing_off_or_finished_retry() {
    for child in [false, true] {
        let w = Scenario::new(
            RetryPolicy {
                max_attempts: 2,
                initial_retry_interval_ns: SECOND,
                ..Default::default()
            },
            child,
        );
        let mut waiting = start(child);
        waiting.new_events = vec![turn(SECOND), terminated(r#""stopped""#)];
        let response = replay_turn(&w, waiting).unwrap();
        assert_eq!(response.actions.len(), 1);
        stopped(&response, 1);

        let mut backing_off = start(child);
        backing_off.new_events = vec![
            turn(SECOND),
            failed(0, child, "Transient", "retry"),
            terminated(r#""stopped""#),
        ];
        let response = replay_turn(&w, backing_off).unwrap();
        assert_eq!(response.actions.len(), 2);
        assert_eq!(response.actions[0].id, 1);
        assert!(matches!(
            response.actions[0].orchestrator_action_type,
            Some(Action::CreateTimer(_))
        ));
        stopped(&response, 2);

        // The natural decision used ID 1 before termination replaced it.
        let mut finished = start(child);
        let mut permanent = failed(0, child, "Permanent", "stop");
        match permanent.event_type.as_mut().unwrap() {
            Event::TaskFailed(e) => e.failure_details.as_mut(),
            Event::SubOrchestrationInstanceFailed(e) => e.failure_details.as_mut(),
            _ => unreachable!(),
        }
        .unwrap()
        .is_non_retriable = true;
        finished.new_events = vec![turn(SECOND), permanent, terminated(r#""stopped""#)];
        let response = replay_turn(&w, finished).unwrap();
        assert_eq!(response.actions.len(), 1);
        stopped(&response, 2);
    }
}

#[test]
fn suspension_withholds_a_retry_until_resume_and_never_blocks_termination() {
    let w = Scenario::bounded();
    let mut held = start(false);
    held.new_events = vec![
        suspended(),
        suspended(),
        turn(SECOND),
        failed(0, false, "Transient", "retry"),
    ];
    assert!(replay_turn(&w, held.clone()).unwrap().actions.is_empty());

    let mut ended = held.clone();
    ended.new_events.push(terminated(r#""stopped""#));
    let response = replay_turn(&w, ended).unwrap();
    assert_eq!(
        response.actions.len(),
        1,
        "a held failure is never observed"
    );
    stopped(&response, 1);

    // One resume releases repeated suspends. The held clock still sets the deadline.
    commit(&mut held);
    held.new_events = vec![resumed()];
    let Action::CreateTimer(timer) = action(&w, &held, 1) else {
        panic!("expected a retry timer")
    };
    assert_eq!(timer.fire_at, Some(time(11 * SECOND)));

    // A completed turn that ends suspended also waits for the resume.
    let mut finished = start(false);
    finished.new_events = vec![
        turn(SECOND),
        record(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 0,
                result: Some("7".into()),
            }),
        ),
        suspended(),
    ];
    assert!(
        replay_turn(&w, finished.clone())
            .unwrap()
            .actions
            .is_empty()
    );
    commit(&mut finished);
    finished.new_events = vec![resumed()];
    assert!(matches!(
        action(&w, &finished, 1),
        Action::CompleteOrchestration(_)
    ));
}

// The service can return an explicit empty version for an unversioned action.
#[test]
fn an_empty_version_marker_matches_an_unversioned_action() {
    for child in [false, true] {
        let w = Scenario::new(
            RetryPolicy {
                initial_retry_interval_ns: SECOND,
                ..Default::default()
            },
            child,
        );
        for (version, accepted) in [("", true), ("v2", false)] {
            let mut req = start(child);
            match req.past_events[2].event_type.as_mut().unwrap() {
                Event::TaskScheduled(e) => e.version = Some(version.into()),
                Event::SubOrchestrationInstanceCreated(e) => e.version = Some(version.into()),
                _ => unreachable!(),
            }
            assert_eq!(replay_turn(&w, req).is_ok(), accepted);
        }
    }
}
