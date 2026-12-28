// Microsoft durabletask-go/task/teardown_test.go and scheduler_test.go.
use anyhow::{Result, bail};
use durabletask::{
    Context, EntityId, Workflow, replay_turn,
    retry_policy::RetryPolicy,
    rollover::ContinueAsNew,
    task_teardown::{TaskBlocked, TaskScope, WaitGroup},
    wire::{
        OrchestrationStatus as Status, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde::{Serialize, Serializer};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::Duration,
};
type HostLog = Box<dyn Fn(&str)>;

fn record(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(event),
        ..Default::default()
    }
}

fn start() -> Vec<HistoryEvent> {
    let time = Some(Timestamp {
        seconds: 1_790_553_600,
        nanos: 0,
    });
    vec![
        HistoryEvent {
            timestamp: time,
            ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
        },
        HistoryEvent {
            timestamp: time,
            ..record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: "teardown".into(),
                    orchestration_instance: Some(OrchestrationInstance {
                        instance_id: "teardown-instance".into(),
                        execution_id: Some("teardown-execution".into()),
                    }),
                    ..Default::default()
                }),
            )
        },
    ]
}

fn signal(name: &str, input: Option<&str>) -> HistoryEvent {
    record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: input.map(str::to_owned),
        }),
    )
}

fn terminate() -> HistoryEvent {
    record(
        -1,
        Event::ExecutionTerminated(ExecutionTerminatedEvent::default()),
    )
}

fn scheduled(id: i32, name: &str) -> HistoryEvent {
    record(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}

fn completed(id: i32) -> HistoryEvent {
    record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: None,
        }),
    )
}

fn only(response: &OrchestratorResponse) -> &Action {
    assert_eq!(response.actions.len(), 1, "{response:?}");
    response.actions[0]
        .orchestrator_action_type
        .as_ref()
        .unwrap()
}

fn end(response: &OrchestratorResponse, expected: Status) -> &CompleteOrchestrationAction {
    let Action::CompleteOrchestration(action) = only(response) else {
        panic!("{response:?}")
    };
    assert_eq!(
        action.orchestration_status,
        i32::from(expected),
        "{response:?}"
    );
    action
}

fn scheduled_name(response: &OrchestratorResponse) -> &str {
    let Action::ScheduleTask(action) = only(response) else {
        panic!("{response:?}")
    };
    &action.name
}

fn rollover() -> ContinueAsNew {
    ContinueAsNew {
        input: Some(json!("next")),
        keep_events: true,
        new_version: None,
    }
}

#[derive(Default)]
struct Scenario {
    mode: &'static str,
    calls: Cell<usize>,
    blocked: Cell<bool>,
    resumed: Cell<bool>,
    converted: Cell<usize>,
    handler: Cell<usize>,
    logs: Rc<RefCell<Vec<String>>>,
    host: RefCell<Option<HostLog>>,
}

struct Input<'a>(&'a Cell<usize>);
impl Serialize for Input<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.set(self.0.get() + 1);
        serializer.serialize_str("payload")
    }
}

impl Scenario {
    fn new(mode: &'static str) -> Self {
        Self {
            mode,
            ..Self::default()
        }
    }

    fn turn(
        &self,
        past_events: Vec<HistoryEvent>,
        new_events: Vec<HistoryEvent>,
    ) -> Result<OrchestratorResponse> {
        replay_turn(
            self,
            OrchestratorRequest {
                instance_id: "teardown-instance".into(),
                past_events,
                new_events,
                ..Default::default()
            },
        )
    }

    fn first(
        &self,
        events: impl IntoIterator<Item = HistoryEvent>,
    ) -> Result<OrchestratorResponse> {
        self.turn(vec![], start().into_iter().chain(events).collect())
    }

    fn terminal<'a, 'h>(&'a self, scope: &mut TaskScope<'a, 'h>) -> Result<Value> {
        scope.set_status("live")?;
        scope.listen(
            "child-signal",
            |_, _| Ok(()),
            |child| {
                self.calls.set(self.calls.get() + 1);
                let activity = child.activity("cleanup", None::<&Value>, None);
                let status = child.set_status("teardown");
                self.blocked.set(
                    activity.is_err_and(|e| e.is::<TaskBlocked>())
                        && status.is_err_and(|e| e.is::<TaskBlocked>()),
                );
                Ok(())
            },
        )?;
        if self.mode == "child-panic" {
            scope.listen("finish", |_, _| panic!("child failure"), |_| Ok(()))?;
            return scope.wait_event("never");
        }
        scope.wait_event("finish")?;
        match self.mode {
            "continued" => scope.continue_as_new(rollover())?,
            "error" => bail!("root failure"),
            "panic" => panic!("root failure"),
            _ => {}
        }
        Ok(json!("done"))
    }

    fn probe<'a, 'h>(&'a self, scope: &mut TaskScope<'a, 'h>) -> Result<Value> {
        scope.set_status("live")?;
        let channel = scope.channel("buffered")?;
        let pending = scope.subscribe("pending")?;
        let done = scope.new_task()?;
        scope.resolve(&done, "42".into())?;
        let group = WaitGroup::default();
        group.add()?;
        let empty = WaitGroup::default();
        scope.defer(move |child| {
            self.calls.set(self.calls.get() + 1);
            let input = Input(&self.converted);
            let before = child.progress();
            let mut operation = || -> Result<()> {
                match self.mode {
                    "activity" => {
                        child.activity("cleanup", Some(&input), None)?;
                    }
                    "activity-retry" => {
                        child.activity(
                            "cleanup",
                            None::<&Value>,
                            Some(&RetryPolicy {
                                max_attempts: 2,
                                initial_retry_interval_ns: 1_000_000_000,
                                ..Default::default()
                            }),
                        )?;
                    }
                    "sub-orchestration" => child.sub_orchestration("cleanup", &input)?,
                    "timer" => child.timer(Duration::from_secs(3600))?,
                    "event-wait" => {
                        child.wait_event("new-wait")?;
                    }
                    "event-timeout" => {
                        child.wait_timeout("new-wait", Duration::from_secs(3600))?;
                    }
                    "event-ready" => {
                        child.wait_timeout("buffered", Duration::ZERO)?;
                    }
                    "channel-new" => {
                        child.channel("new-channel")?;
                    }
                    "channel-cached" => {
                        child.channel("buffered")?;
                    }
                    "channel-try" => {
                        child.try_receive(&channel)?;
                    }
                    "channel-receive" => {
                        child.receive(&channel)?;
                    }
                    "continue" => child.continue_as_new(rollover())?,
                    "keep-option" => child.keep_unprocessed_events()?,
                    "version-option" => child.set_next_version("next")?,
                    "status" => child.set_status("finished")?,
                    "raw-status" => child.set_raw_status("finished")?,
                    "typed-status" => child.set_status_value(&input)?,
                    "guid" => {
                        child.new_guid()?;
                    }
                    "entity-call" => {
                        child.call_entity(&EntityId::new("counter", "teardown")?, "cleanup")?;
                    }
                    "task-factory" => {
                        let _ = child.new_task()?;
                    }
                    "task-pending" => {
                        child.await_task(&pending)?;
                    }
                    "task-completed" => {
                        let result = child.await_task(&done)?;
                        self.handler.set(serde_json::from_str(&result)?);
                    }
                    "when-any" => {
                        child.when_any(std::slice::from_ref(&done))?;
                    }
                    "when-all" => child.when_all(std::slice::from_ref(&done))?,
                    "select" => {
                        child.select(std::slice::from_ref(&done), |_| self.handler.set(1))?
                    }
                    "group-wait" => child.wait_group(&group)?,
                    "group-ready" => child.wait_group(&empty)?,
                    _ => bail!("unknown probe"),
                }
                self.resumed.set(true);
                Ok(())
            };
            let result = operation();
            self.blocked.set(
                result.as_ref().is_err_and(|e| e.is::<TaskBlocked>()) && before == child.progress(),
            );
            result
        })?;
        scope.wait_event("never")
    }
}

impl Workflow for Scenario {
    const NAME: &'static str = "teardown";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["cleanup", "cleanup-A", "cleanup-B"];
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        panic!("replay dispatched activity")
    }
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        if self.mode == "timer-race" {
            ctx.wait_any_event(&["finish"], Duration::from_secs(10 * 86400))?;
            return Ok(json!("done"));
        }
        ctx.task_scope(|scope| match self.mode {
            "completed" | "continued" | "terminated" | "error" | "panic" | "child-panic" => {
                self.terminal(scope)
            }
            "waiting" => {
                scope.set_status("waiting")?;
                scope.defer(|child| {
                    self.calls.set(self.calls.get() + 1);
                    child.set_status("finished")
                })?;
                scope.wait_event("finish")
            }
            "late" => {
                scope.listen("never", |_, _| Ok(()), |child| child.set_status("teardown"))?;
                scope.wait_event("finish")
            }
            "carry" => {
                let channel = scope.channel("carry")?;
                scope.listen(
                    "child-signal",
                    |_, _| Ok(()),
                    move |child| {
                        self.calls.set(self.calls.get() + 1);
                        child.try_receive(&channel)?;
                        Ok(())
                    },
                )?;
                scope.wait_event("finish")?;
                scope.continue_as_new(rollover())?;
                Ok(Value::Null)
            }
            "nested" => {
                for name in ["cleanup-A", "cleanup-B"] {
                    scope
                        .defer(move |child| child.activity(name, None::<&Value>, None).map(drop))?;
                }
                Ok(json!("done"))
            }
            "return" | "defer-error" | "defer-panic" | "joined-child" => {
                if self.mode == "joined-child" {
                    let group = WaitGroup::default();
                    group.add()?;
                    let finished = group.clone();
                    scope.spawn(move |child| {
                        child.defer(move |_| finished.done())?;
                        child.defer(|child| {
                            child.activity("cleanup", None::<&Value>, None).map(drop)
                        })
                    })?;
                    scope.wait_group(&group)?;
                } else {
                    scope
                        .defer(|child| child.activity("cleanup", None::<&Value>, None).map(drop))?;
                }
                match self.mode {
                    "defer-error" => bail!("root failure"),
                    "defer-panic" => panic!("root failure"),
                    _ => Ok(json!("done")),
                }
            }
            "root-failure" => panic!("root boom"),
            "child-failure" => {
                scope.spawn(|_| panic!("boom"))?;
                scope.wait_event("never")
            }
            "local" => {
                let group = WaitGroup::default();
                group.add()?;
                scope.defer(move |child| {
                    group.done()?;
                    group.add()?;
                    group.done()?;
                    child.when_all(&[])?;
                    self.resumed.set(true);
                    Ok(())
                })?;
                scope.wait_event("never")
            }
            "cancel-select" | "cancel-first" | "cancel-work" | "cleanup-fails" => {
                let id = if self.mode == "cancel-select" {
                    scope.listen_any(
                        &["work"],
                        |_, _, _| bail!("work won"),
                        |child| child.activity("cleanup", None::<&Value>, None).map(drop),
                    )?
                } else {
                    scope.listen(
                        "work",
                        |_, _| bail!("work won"),
                        |child| child.activity("cleanup", None::<&Value>, None).map(drop),
                    )?
                };
                if self.mode != "cancel-first" {
                    scope.wait_event("stop")?;
                }
                scope.cancel_and_join(id)?;
                Ok(json!("joined"))
            }

            "options" => {
                scope.keep_unprocessed_events()?;
                scope.set_next_version("v2")?;
                scope.wait_event("finish")?;
                scope.continue_as_new(ContinueAsNew::default())?;
                Ok(Value::Null)
            }
            "guard" => {
                let child = scope.listen("never", |_, _| Ok(()), |_| Ok(()))?;
                scope.cancel_and_join(child.clone())?;
                scope.defer(|_| {
                    self.calls.set(self.calls.get() + 1);
                    Ok(())
                })?;
                scope.defer(move |root| {
                    self.blocked.set(root.progress().children.is_empty());
                    child.set_status(root, "finished")?;
                    self.calls.set(self.calls.get() + 100);
                    Ok(())
                })?;
                scope.set_status("live")?;
                scope.wait_event("never")
            }
            "logging" => {
                let child = scope.listen("never", |_, _| Ok(()), |_| Ok(()))?;
                let log = Rc::clone(&self.logs);
                let cached =
                    child.logger(move |_, message| log.borrow_mut().push(message.to_owned()));
                scope.cancel_and_join(child.clone())?;
                let log = Rc::clone(&self.logs);
                let root =
                    scope.logger(move |_, message| log.borrow_mut().push(message.to_owned()));
                root.info("live-message");
                self.host
                    .replace(Some(Box::new(move |message| root.info(message))));
                scope.defer(move |scope| {
                    self.calls.set(self.calls.get() + 1);
                    self.resumed.set(scope.is_replaying());
                    scope
                        .logger(|_, v| self.logs.borrow_mut().push(v.into()))
                        .info("unwind-message");
                    child
                        .logger(|_, v| self.logs.borrow_mut().push(v.into()))
                        .info("unwind-child");
                    cached.info("unwind-cached");
                    Ok(())
                })?;
                scope.wait_event("never")
            }
            "choice" => {
                scope.listen_any(
                    &["first", "second"],
                    |_, at, payload| {
                        self.handler.set(at + 1);
                        self.converted.set(serde_json::from_value(payload)?);
                        Ok(())
                    },
                    |_| Ok(()),
                )?;
                scope.wait_event("finish")
            }
            "live" => {
                let channel = scope.channel("buffered")?;
                let task = scope.subscribe("ready")?;
                let joined = scope.subscribe("joined")?;
                scope.select(&[task.clone(), joined.clone()], |at| {
                    self.handler.set(at + 1)
                })?;
                let first = scope.when_any(&[task.clone(), joined.clone()])?;
                let payload = scope.await_task(&joined)?;
                scope.when_all(&[task, joined])?;
                let value = scope.try_receive(&channel)?;
                scope.set_status_value(&Input(&self.converted))?;
                Ok(json!([first, payload, value]))
            }
            _ => self.probe(scope),
        })
    }
}

#[test]
fn terminal_outcomes_release_waiting_children_without_late_actions() -> Result<()> {
    for (mode, status) in [
        ("completed", Status::Completed),
        ("continued", Status::ContinuedAsNew),
        ("terminated", Status::Terminated),
        ("error", Status::Failed),
        ("panic", Status::Failed),
        ("child-panic", Status::Failed),
    ] {
        let case = Scenario::new(mode);
        let response = case.first([if mode == "terminated" {
            terminate()
        } else {
            signal("finish", None)
        }])?;
        assert_eq!(case.calls.get(), 1, "{mode}");
        assert!(case.blocked.get(), "{mode}");
        end(&response, status);
        assert_eq!(response.custom_status.as_deref(), Some("live"));
    }
    Ok(())
}

#[test]
fn blocked_and_suspended_turns_preserve_status() -> Result<()> {
    for events in [
        vec![],
        vec![record(
            -1,
            Event::ExecutionSuspended(ExecutionSuspendedEvent {
                input: Some("pause".into()),
            }),
        )],
    ] {
        let case = Scenario::new("waiting");
        let response = case.first(events)?;
        assert_eq!(case.calls.get(), 1);
        assert_eq!(response.custom_status.as_deref(), Some("waiting"));
        assert!(response.actions.is_empty());
    }
    Ok(())
}

#[test]
fn teardown_rejects_durable_access_before_conversion_or_observation() -> Result<()> {
    for operation in [
        "activity",
        "activity-retry",
        "sub-orchestration",
        "timer",
        "event-wait",
        "event-timeout",
        "event-ready",
        "channel-new",
        "channel-cached",
        "channel-try",
        "channel-receive",
        "continue",
        "status",
        "keep-option",
        "version-option",
        "raw-status",
        "typed-status",
        "guid",
        "entity-call",
        "task-factory",
        "task-pending",
        "task-completed",
        "when-any",
        "when-all",
        "select",
        "group-wait",
        "group-ready",
    ] {
        let case = Scenario::new(operation);
        let response = case.first([signal("buffered", Some("7"))])?;
        assert_eq!(case.calls.get(), 1, "{operation}");
        assert!(case.blocked.get(), "{operation}");
        assert!(!case.resumed.get(), "{operation}");
        assert_eq!(case.handler.get(), 0, "{operation}");
        assert_eq!(case.converted.get(), 0, "{operation}");
        assert!(response.actions.is_empty(), "{operation}");
        assert_eq!(
            response.custom_status.as_deref(),
            Some("live"),
            "{operation}"
        );
    }
    Ok(())
}

#[test]
fn local_coordination_survives_forced_unload() -> Result<()> {
    let case = Scenario::new("local");
    assert!(case.first([])?.actions.is_empty());
    assert!(case.resumed.get());
    Ok(())
}

#[test]
fn late_termination_replaces_the_live_result() -> Result<()> {
    let response = Scenario::new("late").first([signal("finish", None), terminate()])?;
    end(&response, Status::Terminated);
    assert!(response.custom_status.unwrap_or_default().is_empty());
    Ok(())
}

#[test]
fn unjoined_child_cannot_steal_carryover() -> Result<()> {
    let case = Scenario::new("carry");
    let response = case.first([signal("carry", Some("7")), signal("finish", None)])?;
    assert_eq!(case.calls.get(), 1);
    let completed = end(&response, Status::ContinuedAsNew);
    assert_eq!(completed.carryover_events.len(), 1);
    assert_eq!(
        completed.carryover_events[0].event_type,
        signal("carry", Some("7")).event_type
    );
    Ok(())
}

#[test]
fn deferred_await_replays_in_reverse_order_until_termination() -> Result<()> {
    let case = Scenario::new("nested");
    assert_eq!(scheduled_name(&case.first([])?), "cleanup-B");
    let mut old = start();
    old.push(scheduled(0, "cleanup-B"));
    end(
        &case.turn(old.clone(), vec![terminate()])?,
        Status::Terminated,
    );
    assert_eq!(
        scheduled_name(&case.turn(old.clone(), vec![completed(0)])?),
        "cleanup-A"
    );
    old.extend([completed(0), scheduled(1, "cleanup-A")]);
    end(&case.turn(old, vec![completed(1)])?, Status::Completed);
    Ok(())
}

#[test]
fn normal_exit_awaits_cleanup_before_reporting_outcome() -> Result<()> {
    for (mode, status) in [
        ("return", Status::Completed),
        ("defer-error", Status::Failed),
        ("defer-panic", Status::Failed),
        ("joined-child", Status::Completed),
    ] {
        let case = Scenario::new(mode);
        assert_eq!(scheduled_name(&case.first([])?), "cleanup");
        let mut old = start();
        old.push(scheduled(0, "cleanup"));
        end(&case.turn(old, vec![completed(0)])?, status);
    }
    Ok(())
}

#[test]
fn root_and_child_panics_report_coroutine_identity() -> Result<()> {
    for (mode, message) in [
        ("root-failure", "coroutine 0 panicked: root boom"),
        ("child-failure", "coroutine 1 panicked: boom"),
    ] {
        let response = Scenario::new(mode).first([])?;
        assert_eq!(
            end(&response, Status::Failed)
                .failure_details
                .as_ref()
                .unwrap()
                .error_message,
            message
        );
    }
    Ok(())
}

#[test]
fn canceled_work_joins_cleanup_and_propagates_failure() -> Result<()> {
    for mode in [
        "cancel-work",
        "cancel-select",
        "cancel-first",
        "cleanup-fails",
    ] {
        let case = Scenario::new(mode);
        let mut old = start();
        if mode != "cancel-first" {
            old.push(signal("stop", None));
        }
        assert_eq!(scheduled_name(&case.turn(vec![], old.clone())?), "cleanup");
        old.push(scheduled(0, "cleanup"));
        if mode == "cleanup-fails" {
            let failed = record(
                -1,
                Event::TaskFailed(TaskFailedEvent {
                    task_scheduled_id: 0,
                    failure_details: Some(TaskFailureDetails {
                        error_type: "CleanupFailure".into(),
                        error_message: "cleanup failed".into(),
                        ..Default::default()
                    }),
                }),
            );
            let response = case.turn(old, vec![failed])?;
            assert!(
                end(&response, Status::Failed)
                    .failure_details
                    .as_ref()
                    .unwrap()
                    .error_message
                    .contains("cleanup failed")
            );
        } else {
            end(&case.turn(old, vec![completed(0)])?, Status::Completed);
        }
    }
    Ok(())
}

#[test]
fn finish_prevents_late_timer_chunks() -> Result<()> {
    let case = Scenario::new("timer-race");
    let first = case.first([])?;
    let Action::CreateTimer(timer) = only(&first) else {
        panic!("expected timer")
    };
    let fire_at = timer.fire_at;
    let mut old = start();
    old.push(record(
        0,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    let fired = record(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: 0,
            fire_at,
        }),
    );
    assert!(matches!(
        only(&case.turn(old.clone(), vec![fired.clone()])?),
        Action::CreateTimer(_)
    ));
    end(
        &case.turn(old, vec![signal("finish", None), fired])?,
        Status::Completed,
    );
    Ok(())
}

#[test]
fn live_scope_routes_events_to_tasks_in_history_order() -> Result<()> {
    let case = Scenario::new("live");
    let response = case.first([
        signal("buffered", Some("7")),
        signal("joined", Some("42")),
        signal("ready", Some("12")),
    ])?;
    let completed = end(&response, Status::Completed);
    assert_eq!(case.handler.get(), 2);
    assert_eq!(case.converted.get(), 1);
    assert_eq!(response.custom_status.as_deref(), Some(r#""payload""#));
    assert_eq!(completed.result.as_deref(), Some(r#"[1,"42",7]"#));
    Ok(())
}

#[test]
fn canceled_child_respects_root_unload_before_local_cleanup() -> Result<()> {
    let case = Scenario::new("guard");
    let response = case.first([signal("other", None)])?;
    assert!(case.blocked.get());
    assert_eq!(case.calls.get(), 1);
    assert_eq!(response.custom_status.as_deref(), Some("live"));
    Ok(())
}

#[test]
fn cached_loggers_mute_only_during_unload() -> Result<()> {
    let case = Scenario::new("logging");
    let response = case.first([signal("other", None)])?;
    assert!(response.actions.is_empty());
    case.host.borrow().as_ref().unwrap()("host-message");
    assert_eq!(case.calls.get(), 1);
    assert!(!case.resumed.get());
    assert_eq!(*case.logs.borrow(), ["live-message", "host-message"]);
    Ok(())
}

#[test]
fn live_rollover_uses_staged_options_and_live_select_uses_history_order() -> Result<()> {
    let response =
        Scenario::new("options").first([signal("carry", Some("7")), signal("finish", None)])?;
    let next = end(&response, Status::ContinuedAsNew);
    assert_eq!(next.new_version.as_deref(), Some("v2"));
    assert_eq!(next.carryover_events.len(), 1);
    let case = Scenario::new("choice");
    let response = case.first([
        signal("second", Some("7")),
        signal("first", Some("4")),
        signal("finish", None),
    ])?;
    end(&response, Status::Completed);
    assert_eq!(case.handler.get(), 2);
    assert_eq!(case.converted.get(), 7);
    Ok(())
}
