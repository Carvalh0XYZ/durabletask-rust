// Pinned durabletask-go/task/{registry,versioning,failure_contract,context,tag_identity}_test.go.
use anyhow::Result;
use durabletask::{
    DeterministicMismatch, EntityId, VersionMatch,
    activity_context::{ActivityCall, OrchestrationIdentity},
    local_wait::{ConcurrentTasks, PendingTask},
    retry_policy::{RetryOptions, RetryPolicy},
    rollover::ContinueAsNew,
    schedules::ScheduledTask,
    task_cancel::Scopes,
    task_registry::{
        ChildOptions, DispatchError, FailureStrategy, Orchestration, Registration, TaskRegistry,
    },
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
    worker_options::VersionPolicy,
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

fn record(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(event),
        ..Default::default()
    }
}

fn instance(name: &str) -> OrchestrationInstance {
    OrchestrationInstance {
        instance_id: name.into(),
        execution_id: None,
    }
}

fn start(name: &str, version: &str) -> ExecutionStartedEvent {
    ExecutionStartedEvent {
        name: name.into(),
        version: Some(version.into()),
        orchestration_instance: Some(instance("instance")),
        ..Default::default()
    }
}

fn request(start: ExecutionStartedEvent) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: start
            .orchestration_instance
            .as_ref()
            .unwrap()
            .instance_id
            .clone(),
        new_events: vec![record(-1, Event::ExecutionStarted(start))],
        ..Default::default()
    }
}

fn activity(name: &str, version: &str) -> ActivityRequest {
    ActivityRequest {
        name: name.into(),
        version: Some(version.into()),
        task_id: 1,
        orchestration_instance: Some(instance("instance")),
        ..Default::default()
    }
}

fn completion(response: &OrchestratorResponse) -> &CompleteOrchestrationAction {
    let Some(Action::CompleteOrchestration(c)) =
        &response.actions.last().unwrap().orchestrator_action_type
    else {
        panic!("missing completion {response:?}")
    };
    c
}

fn output(response: &OrchestratorResponse) -> Value {
    let end = completion(response);
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed),
        "{end:?}"
    );
    serde_json::from_str(end.result.as_deref().unwrap()).unwrap()
}

fn child(response: &OrchestratorResponse) -> &CreateSubOrchestrationAction {
    response
        .actions
        .iter()
        .find_map(|a| match &a.orchestrator_action_type {
            Some(Action::CreateSubOrchestration(c)) => Some(c),
            _ => None,
        })
        .expect("missing child action")
}

#[test]
fn dispatch_prefers_exact_versions_and_limits_legacy_fallback() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Process",
        "",
        &[],
        Some(Box::new(|_, _| Ok(json!("unversioned")))),
    )?;
    registry.add_orchestrator("process", "V1", &[], Some(Box::new(|_, _| Ok(json!("v1")))))?;
    registry.add_activity("legacy", "", Some(Box::new(|_, _| Ok(json!("legacy")))))?;
    registry.add_activity("activity", "v1", Some(Box::new(|_, _| Ok(json!("v1")))))?;
    registry.add_activity("*", "", Some(Box::new(|_, _| Ok(json!("wildcard")))))?;
    let executor = registry.executor();
    assert_eq!(
        output(&executor.orchestrate(request(start("PROCESS", "v1")))?),
        "v1"
    );
    assert_eq!(
        output(&executor.orchestrate(request(start("process", "")))?),
        "unversioned"
    );
    assert!(!registry.has_orchestrator("process", "v2"));
    assert_eq!(
        executor
            .activity(activity("LEGACY", "v2"))?
            .result
            .as_deref(),
        Some(r#""legacy""#)
    );
    for version in ["v2", ""] {
        assert!(!registry.has_activity("activity", version));
        let failure = executor
            .activity(activity("activity", version))?
            .failure_details
            .unwrap();
        assert_eq!(failure.error_type, "ActivityTaskNotFound");
    }
    assert_eq!(
        executor
            .activity(activity("unknown", "v2"))?
            .result
            .as_deref(),
        Some(r#""wildcard""#)
    );
    Ok(())
}

#[test]
fn invalid_registrations_do_not_replace_handlers() -> Result<()> {
    let mut registry = TaskRegistry::default();
    for (name, version, ok) in [
        ("Process", "V1", true),
        ("process", "v1", false),
        ("process", "v2", true),
        ("process", " ", false),
    ] {
        let result = registry.add_orchestrator(
            name,
            version,
            &[],
            Some(Box::new(move |_, _| Ok(json!(name)))),
        );
        assert_eq!(result.is_ok(), ok);
    }
    assert!(registry.add_orchestrator("empty", "", &[], None).is_err());
    assert!(registry.add_activity("empty", "", None).is_err());
    assert!(registry.add_entity("empty", None).is_err());
    assert_eq!(
        output(
            &registry
                .executor()
                .orchestrate(request(start("process", "v1")))?
        ),
        "Process"
    );
    Ok(())
}

#[test]
fn sorted_snapshot_preserves_spelling_and_owns_its_values() -> Result<()> {
    let mut registry = TaskRegistry::default();
    for (name, version) in [("B", "v2"), ("a", "")] {
        registry.add_orchestrator(name, version, &[], Some(Box::new(|_, _| Ok(Value::Null))))?;
    }
    registry.add_activity("A", "v1", Some(Box::new(|_, _| Ok(Value::Null))))?;
    registry.add_entity("Counter", Some(Box::new(|_| Ok(None))))?;
    let mut snapshot = registry.snapshot();
    assert_eq!(
        snapshot.orchestrators,
        [
            Registration {
                name: "a".into(),
                version: String::new()
            },
            Registration {
                name: "B".into(),
                version: "v2".into()
            }
        ]
    );
    assert_eq!(
        snapshot.activities,
        [Registration {
            name: "A".into(),
            version: "v1".into()
        }]
    );
    assert_eq!(snapshot.entities, ["counter"]);
    snapshot.orchestrators[0].name = "changed".into();
    assert_eq!(registry.snapshot().orchestrators[0].name, "a");
    Ok(())
}

fn permanent(response: &OrchestratorResponse, category: &str) {
    let end = completion(response);
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    let failure = end.failure_details.as_ref().unwrap();
    assert_eq!(failure.error_type, category);
    assert!(failure.is_non_retriable);
}

#[test]
fn missing_handlers_fail_permanently_or_reject_before_execution() -> Result<()> {
    let registry = TaskRegistry::default();
    let mut executor = registry.executor();
    let req = request(start("missing", ""));
    permanent(
        &executor.orchestrate(req.clone())?,
        "OrchestratorTaskNotFound",
    );
    let response = executor.activity(ActivityRequest {
        task_id: 4,
        version: None,
        ..activity("missing", "")
    })?;
    assert_eq!(response.task_id, 4);
    let failure = response.failure_details.unwrap();
    assert_eq!(failure.error_type, "ActivityTaskNotFound");
    assert!(failure.is_non_retriable);
    executor.missing_orchestrator = FailureStrategy::Reject;
    let error = executor.orchestrate(req).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<DispatchError>(),
        Some(DispatchError::NotRegistered { .. })
    ));
    Ok(())
}

#[test]
fn worker_version_precedes_handler_lookup() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "versioned",
        "",
        &[],
        Some(Box::new(|_, _| Ok(json!("legacy")))),
    )?;
    let mut worker = registry.executor();
    worker.policy = VersionPolicy::new(VersionMatch::CurrentOrOlder, "1.0", "");
    let req = request(start("versioned", "2.0"));
    let error = worker.orchestrate(req.clone()).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<DispatchError>(),
        Some(DispatchError::VersionMismatch { .. })
    ));
    let empty = TaskRegistry::default();
    let mut worker = empty.executor();
    worker.policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "");
    worker.mismatch = FailureStrategy::Fail;
    permanent(&worker.orchestrate(req)?, "VersionMismatch");
    let failed = worker
        .activity(activity("activity", "2.0"))?
        .failure_details
        .unwrap();
    assert!(failed.is_non_retriable);
    assert_eq!(failed.error_type, "VersionMismatch");
    Ok(())
}

#[test]
fn strict_system_exceptions_only_admit_unversioned_work() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator("system", "", &[], Some(Box::new(|_, _| Ok(json!("ok")))))?;
    registry.add_activity("SystemActivity", "", Some(Box::new(|_, _| Ok(json!("ok")))))?;
    let mut worker = registry.executor();
    worker.policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "");
    assert!(worker.activity(activity("SystemActivity", "")).is_err());
    worker.policy.allow_orchestrations(&["system"])?;
    worker.policy.allow_activities(&["systemactivity"])?;
    assert_eq!(
        output(&worker.orchestrate(request(start("system", "")))?),
        "ok"
    );
    assert_eq!(
        worker
            .activity(activity("SystemActivity", ""))?
            .result
            .as_deref(),
        Some(r#""ok""#)
    );
    assert!(worker.activity(activity("SystemActivity", "9.9")).is_err());
    Ok(())
}

fn lifecycle(explicit: bool, version: &str) -> Result<OrchestratorResponse> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        version,
        &["activity"],
        Some(Box::new(move |turn, _| {
            let mut call = ActivityCall::default();
            call.version = explicit.then(String::new);
            turn.context.schedule_activity("activity", &call)?;
            turn.schedule_child(
                "child",
                &ChildOptions {
                    version: explicit.then(String::new),
                    ..Default::default()
                },
            )?;
            let next = if explicit {
                Some(String::new())
            } else {
                turn.context
                    .version()
                    .filter(|v| !v.is_empty())
                    .map(|_| "v3".into())
            };
            turn.context.continue_as_new(ContinueAsNew {
                input: next
                    .as_ref()
                    .filter(|v| !v.is_empty())
                    .map(|_| json!("next")),
                new_version: next,
                ..Default::default()
            })?;
            Ok(Value::Null)
        })),
    )?;
    let mut executor = registry.executor();
    executor.policy = VersionPolicy::new(
        VersionMatch::Any,
        "",
        if version.is_empty() { "" } else { "v2" },
    );
    executor.orchestrate(request(start("parent", version)))
}

#[test]
fn inherited_default_and_explicit_empty_versions_remain_distinct() -> Result<()> {
    for explicit in [false, true] {
        let response = lifecycle(explicit, "v1")?;
        assert_eq!(response.actions.len(), 3);
        let Some(Action::ScheduleTask(task)) = &response.actions[0].orchestrator_action_type else {
            panic!("no activity")
        };
        assert_eq!(
            task.version.as_deref(),
            Some(if explicit { "" } else { "v1" })
        );
        assert_eq!(
            child(&response).version.as_deref(),
            Some(if explicit { "" } else { "v2" })
        );
        let end = completion(&response);
        assert_eq!(
            end.orchestration_status,
            i32::from(OrchestrationStatus::ContinuedAsNew)
        );
        assert_eq!(
            end.new_version.as_deref(),
            Some(if explicit { "" } else { "v3" })
        );
    }
    Ok(())
}

#[test]
fn untagged_lifecycle_emits_no_synthetic_identity() -> Result<()> {
    let response = lifecycle(false, "")?;
    assert_eq!(response.actions.len(), 3);
    let Some(Action::ScheduleTask(task)) = &response.actions[0].orchestrator_action_type else {
        panic!("no activity")
    };
    assert!(task.tags.is_empty());
    assert!(child(&response).tags.is_empty());
    assert!(completion(&response).tags.is_empty());
    Ok(())
}

fn parent_info(id: &str) -> ParentInstanceInfo {
    ParentInstanceInfo {
        orchestration_instance: Some(instance(id)),
        name: Some("parent".into()),
        ..Default::default()
    }
}

#[test]
fn legacy_handler_gets_persisted_identity_independent_of_host() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "context-test",
        "",
        &[],
        Some(Box::new(|turn, _| {
            Ok(json!([turn.identity(), turn.context.context_fields()]))
        })),
    )?;
    let mut start = start("context-test", "v2");
    start.orchestration_instance = Some(instance("context-instance"));
    start.parent_instance = Some(parent_info("parent-instance"));
    let mut metadata = CreateInstanceRequest::default();
    let mut fields = HashMap::from([("tenant".into(), "alpha".into())]);
    metadata.add_context_fields(&fields)?;
    fields.insert("tenant".into(), "mutated".into());
    start.tags = metadata.tags;
    let req = request(start);
    let run = |field: &str| -> Result<_> {
        let mut worker = registry.executor();
        worker.host.fields.insert("worker".into(), field.into());
        worker.orchestrate(req.clone())
    };
    let first = run("first-worker")?;
    assert_eq!(first, run("second-worker")?);
    let (identity, fields): (OrchestrationIdentity, HashMap<String, String>) =
        serde_json::from_value(output(&first))?;
    assert_eq!(
        identity,
        OrchestrationIdentity {
            instance_id: "context-instance".into(),
            name: "context-test".into(),
            version: "v2".into(),
            parent_instance_id: "parent-instance".into()
        }
    );
    assert_eq!(fields, HashMap::from([("tenant".into(), "alpha".into())]));
    Ok(())
}

#[test]
fn logger_observes_the_transition_from_replay_to_live_delivery() -> Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&log);
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "logger-test",
        "v1",
        &[],
        Some(Box::new(move |turn, _| {
            let logger = turn.context.replay_safe_logger(
                |_| true,
                |_, message| sink.lock().unwrap().push(message.to_owned()),
            );
            logger.info("replayed");
            turn.context.wait_event("resume")?;
            logger.info("live");
            Ok(Value::Null)
        })),
    )?;
    let mut req = request(start("logger-test", "v1"));
    req.past_events.append(&mut req.new_events);
    req.new_events.push(record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: "resume".into(),
            input: None,
        }),
    ));
    let response = registry.executor().orchestrate(req)?;
    assert_eq!(output(&response), Value::Null);
    assert_eq!(*log.lock().unwrap(), ["live"]);
    Ok(())
}

fn tagged_parent(user: &str) -> Result<ExecutionStartedEvent> {
    let mut start = start("parent", "v1");
    let mut metadata = CreateInstanceRequest::default();
    metadata.add_context_fields(&HashMap::from([("tenant".into(), "parent".into())]))?;
    metadata.add_tags(&HashMap::from([
        ("scope".into(), "parent".into()),
        ("user".into(), user.into()),
    ]))?;
    start.tags = metadata.tags;
    Ok(start)
}

fn overrides() -> ChildOptions {
    ChildOptions {
        version: Some("c1".into()),
        tags: [("scope".into(), "child".into())].into(),
        context_fields: [("tenant".into(), "child".into())].into(),
        ..Default::default()
    }
}

fn expected_child_tags(user: &str) -> HashMap<String, String> {
    [
        ("__durabletask.context.encoding".into(), "1".into()),
        ("__durabletask.context.field.tenant".into(), "child".into()),
        ("scope".into(), "child".into()),
        ("user".into(), user.into()),
    ]
    .into()
}

#[test]
fn explicit_child_tags_and_fields_are_separate() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "",
        &[],
        Some(Box::new(|turn, _| {
            turn.schedule_child(
                "child",
                &ChildOptions {
                    tags: [("schedule".into(), "daily".into())].into(),
                    context_fields: [("tenant".into(), "north".into())].into(),
                    ..Default::default()
                },
            )?;
            Ok(Value::Null)
        })),
    )?;
    let result = registry
        .executor()
        .orchestrate(request(start("parent", "")))?;
    let tags = &child(&result).tags;
    assert_eq!(tags["schedule"], "daily");
    assert_eq!(tags["__durabletask.context.field.tenant"], "north");
    Ok(())
}

#[test]
fn child_rollover_preserves_native_identity_and_scoped_tags() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "v1",
        &[],
        Some(Box::new(|turn, _| {
            turn.schedule_child("child", &overrides())?;
            Ok(Value::Null)
        })),
    )?;
    registry.add_orchestrator(
        "child",
        "c1",
        &[],
        Some(Box::new(|turn, _| {
            assert_eq!(
                turn.identity(),
                OrchestrationIdentity {
                    instance_id: "instance:0000".into(),
                    name: "child".into(),
                    version: "c1".into(),
                    parent_instance_id: "instance".into()
                }
            );
            turn.context.continue_as_new(ContinueAsNew {
                input: Some(json!("next")),
                new_version: Some("c2".into()),
                ..Default::default()
            })?;
            Ok(Value::Null)
        })),
    )?;
    registry.add_orchestrator(
        "child",
        "c2",
        &[],
        Some(Box::new(|turn, input| {
            assert_eq!(input, "next");
            Ok(json!([turn.identity(), turn.context.context_fields()]))
        })),
    )?;
    let worker = registry.executor();
    let initial = worker.orchestrate(request(tagged_parent("retained")?))?;
    let created = child(&initial);
    assert_eq!(created.instance_id, "instance:0000");
    assert_eq!(created.tags, expected_child_tags("retained"));
    let mut child_start = ExecutionStartedEvent {
        name: created.name.clone(),
        version: created.version.clone(),
        input: created.input.clone(),
        tags: created.tags.clone(),
        orchestration_instance: Some(instance(&created.instance_id)),
        parent_instance: Some(parent_info("instance")),
        ..Default::default()
    };
    let child_response = worker.orchestrate(request(child_start.clone()))?;
    let mut next = completion(&child_response).clone();
    assert_eq!(
        next.orchestration_status,
        i32::from(OrchestrationStatus::ContinuedAsNew)
    );
    assert_eq!(next.tags, expected_child_tags("retained"));
    assert_eq!(next.new_version.as_deref(), Some("c2"));
    child_start.version = next.new_version;
    child_start.input = next.result;
    child_start.tags = next.tags.clone();
    next.tags.insert("scope".into(), "mutated".into());
    let response = worker.orchestrate(request(child_start))?;
    let (identity, fields): (OrchestrationIdentity, HashMap<String, String>) =
        serde_json::from_value(output(&response))?;
    assert_eq!(
        identity,
        OrchestrationIdentity {
            instance_id: "instance:0000".into(),
            name: "child".into(),
            version: "c2".into(),
            parent_instance_id: "instance".into()
        }
    );
    assert_eq!(fields, HashMap::from([("tenant".into(), "child".into())]));
    let mut expected = expected_child_tags("retained");
    expected.remove("__durabletask.context.field.tenant");
    assert_eq!(completion(&response).tags, expected);
    Ok(())
}

fn clock(time: Timestamp) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(time),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}

fn created(id: i32, action: &CreateSubOrchestrationAction) -> HistoryEvent {
    record(
        id,
        Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
            instance_id: action.instance_id.clone(),
            name: action.name.clone(),
            version: action.version.clone(),
            input: action.input.clone(),
            tags: action.tags.clone(),
            ..Default::default()
        }),
    )
}

#[test]
fn retried_child_keeps_tags_and_gets_a_new_deterministic_id() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "v1",
        &[],
        Some(Box::new(|turn, _| {
            let options = ChildOptions {
                input: Some(r#""input""#.into()),
                ..overrides()
            };
            turn.call_child(
                "child",
                &options,
                Some(&RetryPolicy {
                    max_attempts: 2,
                    initial_retry_interval_ns: 1_000_000_000,
                    ..Default::default()
                }),
            )
        })),
    )?;
    let worker = registry.executor();
    let mut req = request(tagged_parent("")?);
    req.new_events.insert(
        0,
        clock(Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
    );
    let first = worker.orchestrate(req.clone())?;
    assert_eq!(child(&first).instance_id, "instance:0000");
    assert_eq!(child(&first).tags, expected_child_tags(""));
    req.past_events.append(&mut req.new_events);
    req.past_events.push(created(0, child(&first)));
    req.past_events.push(record(
        -1,
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: 0,
            failure_details: Some(TaskFailureDetails {
                error_type: "Transient".into(),
                error_message: "retry".into(),
                ..Default::default()
            }),
        }),
    ));
    let delay = worker.orchestrate(req.clone())?;
    assert_eq!(delay.actions.len(), 1);
    assert_eq!(delay.actions[0].id, 1);
    let Some(Action::CreateTimer(timer)) = &delay.actions[0].orchestrator_action_type else {
        panic!("expected timer")
    };
    let fire_at = timer.fire_at;
    req.past_events.push(record(
        1,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    req.new_events = vec![
        clock(fire_at.unwrap()),
        record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                timer_id: 1,
                fire_at,
            }),
        ),
    ];
    let response = worker.orchestrate(req.clone())?;
    req.past_events.append(&mut req.new_events);
    assert_eq!(response, worker.orchestrate(req.clone())?);
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 2);
    let retry = child(&response);
    assert_eq!(retry.instance_id, "instance:0002");
    assert_eq!(retry.name, "child");
    assert_eq!(retry.version.as_deref(), Some("c1"));
    assert_eq!(retry.input.as_deref(), Some(r#""input""#));
    assert_eq!(retry.tags, expected_child_tags(""));
    req.past_events.push(created(2, retry));
    req.new_events.push(record(
        -1,
        Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 2,
            result: Some(r#""completed""#.into()),
        }),
    ));
    assert_eq!(output(&worker.orchestrate(req)?), "completed");
    Ok(())
}

// An optional recorded schedule with its result, for a parent `v1` and a worker default `v2`.
fn settled(
    activities: &'static [&'static str],
    schedule: Option<Event>,
    run: impl Fn(&mut Orchestration<'_, '_>) -> Result<Value> + Send + Sync + 'static,
) -> Result<OrchestratorResponse> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "v1",
        activities,
        Some(Box::new(move |turn, _| run(turn))),
    )?;
    let mut executor = registry.executor();
    executor.policy = VersionPolicy::new(VersionMatch::Any, "", "v2");
    let mut first = start("parent", "v1");
    first.tags = HashMap::from([("team".into(), "ops".into())]);
    let mut req = request(first);
    req.new_events.insert(
        0,
        HistoryEvent {
            timestamp: Some(Timestamp::default()),
            ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
        },
    );
    let Some(schedule) = schedule else {
        return executor.orchestrate(req);
    };
    let result = Some("7".into());
    let done = match schedule {
        Event::TaskScheduled(_) => Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 0,
            result,
        }),
        _ => Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
            task_scheduled_id: 0,
            result,
        }),
    };
    req.past_events.append(&mut req.new_events);
    req.past_events.push(record(0, schedule));
    req.new_events.push(record(-1, done));
    executor.orchestrate(req)
}

// Pinned versionsMatchReplayHistory: an absent recorded version stands for the
// worker default of a child and for the parent version of an activity.
#[test]
fn an_absent_recorded_version_follows_the_default_of_its_kind() -> Result<()> {
    let mut wrong = vec![];
    for (chosen, recorded, accepted) in [
        (None, None, true),
        (Some("V2"), None, true),
        (Some("v1"), None, false),
        (Some(""), None, true),
        (None, Some("v2"), true),
        (None, Some("v1"), false),
        (None, Some(""), false),
    ] {
        let options = ChildOptions {
            version: chosen.map(Into::into),
            ..Default::default()
        };
        let created =
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                name: "child".into(),
                version: recorded.map(Into::into),
                ..Default::default()
            });
        let result = settled(&[], Some(created), move |turn| {
            turn.call_child("child", &options, None)
        });
        let correct = match &result {
            Ok(response) => accepted && output(response) == 7,
            Err(error) => !accepted && error.is::<DeterministicMismatch>(),
        };
        if !correct {
            wrong.push(format!("child {chosen:?} {recorded:?}: {result:?}"));
        }
    }
    for (chosen, accepted) in [(None, true), (Some("v2"), false)] {
        let mut call = ActivityCall::default();
        call.version = chosen.map(Into::into);
        let scheduled = Event::TaskScheduled(TaskScheduledEvent {
            name: "activity".into(),
            ..Default::default()
        });
        let result = settled(&["activity"], Some(scheduled), move |turn| {
            turn.context.call_activity("activity", &call, None)
        });
        if result.is_ok() != accepted {
            wrong.push(format!("activity {chosen:?}: {result:?}"));
        }
    }
    assert_eq!(wrong, [""; 0]);
    Ok(())
}

type Start = fn(&mut Orchestration<'_, '_>) -> Result<Value>;

fn scheduled_target(turn: &mut Orchestration<'_, '_>, version: &str) -> Result<Value> {
    let request = json!({
        "OrchestrationName": "child",
        "OrchestrationInstanceId": "fixed",
        "OrchestrationVersion": version,
    });
    durabletask::Workflow::run(&ScheduledTask, turn.context, request)
}

// Go has one CallSubOrchestrator. Each way to start a child must send its
// worker default and accept the same histories.
const STARTS: [(&str, Start); 6] = [
    ("registry", |turn| {
        turn.call_child("child", &ChildOptions::default(), None)
    }),
    ("queued", |turn| {
        let mut tasks = turn.concurrent_tasks()?;
        let task = tasks.child("child", &ChildOptions::default())?;
        tasks.wait(task)
    }),
    ("retry", |turn| {
        let policy = RetryPolicy {
            initial_retry_interval_ns: 1,
            ..Default::default()
        };
        let options = RetryOptions::sub_orchestration(&policy)?;
        turn.context.call_with_retry("child", None, &options)
    }),
    ("scopes", |turn| {
        let mut scopes = Scopes::new(turn.context)?;
        scopes.sub_orchestration(&scopes.root(), "child")?;
        Ok(Value::Null)
    }),
    ("teardown", |turn| {
        turn.context.task_scope(|scope| {
            scope.sub_orchestration("child", &1)?;
            Ok(Value::Null)
        })
    }),
    ("schedule", |turn| scheduled_target(turn, "")),
];

#[test]
fn every_way_to_start_a_child_sends_the_worker_default() -> Result<()> {
    let mut wrong = vec![];
    for (way, run) in STARTS {
        let response = settled(&[], None, run)?;
        let sent = child(&response);
        if sent.version.as_deref() != Some("v2") {
            wrong.push(format!("{way} sends {:?}", sent.version));
        }
        if sent.tags.get("team").map(String::as_str) != Some("ops") {
            wrong.push(format!("{way} drops the inherited tags"));
        }
        for (recorded, accepted) in [
            (Some("v2"), true),
            (None, true),
            (Some("v1"), false),
            (Some(""), false),
        ] {
            let created =
                Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                    name: "child".into(),
                    version: recorded.map(Into::into),
                    ..Default::default()
                });
            let correct = match settled(&[], Some(created), run) {
                Ok(response) => {
                    accepted
                        && completion(&response).orchestration_status
                            == i32::from(OrchestrationStatus::Completed)
                }
                Err(error) => !accepted && error.is::<DeterministicMismatch>(),
            };
            if !correct {
                wrong.push(format!("{way} with record {recorded:?}"));
            }
        }
    }
    let explicit = settled(&[], None, |turn| scheduled_target(turn, "v3"))?;
    assert_eq!(child(&explicit).version.as_deref(), Some("v3"));
    assert_eq!(wrong, [""; 0]);
    Ok(())
}

// Starts that nobody waits for. The group is dropped at once.
const UNAWAITED: [(&str, Start); 5] = [
    ("activity", |turn| {
        turn.context
            .schedule_activity("activity", &ActivityCall::default())?;
        Ok(Value::Null)
    }),
    ("child", |turn| {
        turn.schedule_child("child", &ChildOptions::default())?;
        Ok(Value::Null)
    }),
    ("grouped activity", |turn| {
        let mut tasks = turn.concurrent_tasks()?;
        let _ = tasks.activity("activity", &ActivityCall::default())?;
        Ok(Value::Null)
    }),
    ("grouped child", |turn| {
        let mut tasks = turn.concurrent_tasks()?;
        let _ = tasks.child("child", &ChildOptions::default())?;
        Ok(Value::Null)
    }),
    ("grouped entity call", |turn| {
        let mut tasks = turn.concurrent_tasks()?;
        let _ = tasks.entity(&EntityId::new("counter", "a")?, "get", None)?;
        Ok(Value::Null)
    }),
];

fn unawaited(
    begin: Start,
    grouped: bool,
    past_events: &[HistoryEvent],
    new_events: &[HistoryEvent],
) -> Result<OrchestratorResponse> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "parent",
        "",
        &["activity"],
        Some(Box::new(move |turn, _| {
            begin(turn)?;
            turn.context.timer(Duration::from_secs(60))?;
            let call = ActivityCall::default();
            if !grouped {
                return turn.context.call_activity("activity", &call, None);
            }
            let mut tasks = turn.concurrent_tasks()?;
            let last = tasks.activity("activity", &call)?;
            tasks.wait(last)
        })),
    )?;
    registry.executor().orchestrate(OrchestratorRequest {
        instance_id: "instance".into(),
        past_events: past_events.to_vec(),
        new_events: new_events.to_vec(),
        entity_parameters: Some(OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        ..Default::default()
    })
}

// The completed and the failed result of the action with ID 0.
fn results(action: &Action) -> [Event; 2] {
    let details = || {
        Some(TaskFailureDetails {
            error_type: "Boom".into(),
            error_message: "boom".into(),
            ..Default::default()
        })
    };
    match action {
        Action::ScheduleTask(_) => [
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 0,
                result: Some("7".into()),
            }),
            Event::TaskFailed(TaskFailedEvent {
                task_scheduled_id: 0,
                failure_details: details(),
            }),
        ],
        Action::CreateSubOrchestration(_) => [
            Event::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                task_scheduled_id: 0,
                result: Some("7".into()),
            }),
            Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                task_scheduled_id: 0,
                failure_details: details(),
            }),
        ],
        Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type:
                Some(send_entity_message_action::EntityMessageType::EntityOperationCalled(call)),
        }) => [
            Event::EntityOperationCompleted(EntityOperationCompletedEvent {
                request_id: call.request_id.clone(),
                output: Some("7".into()),
            }),
            Event::EntityOperationFailed(EntityOperationFailedEvent {
                request_id: call.request_id.clone(),
                failure_details: details(),
            }),
        ],
        other => panic!("unexpected start {other:?}"),
    }
}

fn recorded(action: &Action) -> Event {
    match action {
        Action::ScheduleTask(task) => Event::TaskScheduled(TaskScheduledEvent {
            name: task.name.clone(),
            ..Default::default()
        }),
        Action::CreateSubOrchestration(child) => {
            Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                name: child.name.clone(),
                instance_id: child.instance_id.clone(),
                ..Default::default()
            })
        }
        Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type:
                Some(send_entity_message_action::EntityMessageType::EntityOperationCalled(call)),
        }) => Event::EntityOperationCalled(call.clone()),
        other => panic!("unexpected start {other:?}"),
    }
}

// How it could fail: the recorded start of the second task comes first, so the
// first one is still queued. Its premature success then reaches the live handle,
// and the failure after the recorded start is discarded as unawaited.
#[test]
fn a_live_handle_takes_no_result_before_its_recorded_start() -> Result<()> {
    type Begin = fn(&mut ConcurrentTasks) -> Result<PendingTask>;
    let kinds: [(&str, Begin); 3] = [
        ("activity", |group| {
            group.activity("activity", &ActivityCall::default())
        }),
        ("child", |group| {
            group.child("child", &ChildOptions::default())
        }),
        ("entity call", |group| {
            group.entity(&EntityId::new("counter", "a")?, "get", None)
        }),
    ];
    for (kind, begin) in kinds {
        let run = |past: &[HistoryEvent], new: &[HistoryEvent]| {
            let mut registry = TaskRegistry::default();
            registry.add_orchestrator(
                "parent",
                "",
                &["activity"],
                Some(Box::new(move |turn, _| {
                    let mut group = turn.concurrent_tasks()?;
                    let first = begin(&mut group)?;
                    let second = group.activity("activity", &ActivityCall::default())?;
                    Ok(json!([group.wait(first)?, group.wait(second)?]))
                })),
            )?;
            registry.executor().orchestrate(OrchestratorRequest {
                instance_id: "instance".into(),
                past_events: past.to_vec(),
                new_events: new.to_vec(),
                entity_parameters: Some(OrchestratorEntityParameters {
                    entity_message_reorder_window: Some(Default::default()),
                }),
                ..Default::default()
            })
        };
        let opening = [
            clock(Timestamp::default()),
            record(-1, Event::ExecutionStarted(start("parent", ""))),
        ];
        let queued = run(&[], &opening)?;
        assert_eq!(queued.actions.len(), 2, "{kind}");
        let action = queued.actions[0].orchestrator_action_type.as_ref().unwrap();
        let [good, bad] = results(action).map(|event| record(-1, event));
        let begun = record(0, recorded(action));
        let other = record(
            1,
            Event::TaskScheduled(TaskScheduledEvent {
                name: "activity".into(),
                ..Default::default()
            }),
        );
        let last = record(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 1,
                result: Some("11".into()),
            }),
        );
        let ordered = [
            &opening[..],
            &[other.clone(), begun.clone(), good.clone(), last.clone()],
        ];
        let premature = [
            &opening[..],
            &[other.clone(), good.clone(), begun.clone(), last.clone()],
        ];
        let contradicted = [&opening[..], &[other, good, begun, bad, last]];
        for (case, history) in [
            ("ordered", ordered.concat()),
            ("premature", premature.concat()),
            ("contradicted", contradicted.concat()),
        ] {
            for cut in 0..history.len() {
                let (past, new) = history.split_at(cut);
                match (case, run(past, new)) {
                    ("ordered", Ok(response)) => assert_eq!(
                        output(&response),
                        json!([7, 11]),
                        "{kind}, {case}, cut {cut}"
                    ),
                    ("ordered", Err(error)) => panic!("{kind}, {case}, cut {cut}: {error}"),
                    (_, Err(error)) if !error.is::<DeterministicMismatch>() => {}
                    (_, outcome) => panic!("{kind}, {case}, cut {cut}: {outcome:?}"),
                }
            }
        }
    }
    Ok(())
}

// How it could fail: the result refuses the turn while the workflow waits for
// a timer, before the next schedule, inside a later group, in the delivery of
// the last awaited event, or after the return. Tolerance could also hide a
// result before its start, a duplicate, an unknown task or another kind. Go
// completes every history here. Rust keeps its identity checks for the last four.
#[test]
fn the_result_of_a_start_that_nobody_awaits_does_not_refuse_the_turn() -> Result<()> {
    let at = |seconds| Some(Timestamp { seconds, nanos: 0 });
    let mut wrong = vec![];
    for (kind, begin) in UNAWAITED {
        let opening = [
            clock(at(0).unwrap()),
            record(-1, Event::ExecutionStarted(start("parent", ""))),
        ];
        let first = unawaited(begin, false, &[], &opening)?;
        assert_eq!(first.actions.len(), 2, "{kind}");
        let action = first.actions[0].orchestrator_action_type.as_ref().unwrap();
        let base = [
            opening.to_vec(),
            vec![
                record(0, recorded(action)),
                record(
                    1,
                    Event::TimerCreated(TimerCreatedEvent { fire_at: at(60) }),
                ),
                clock(at(60).unwrap()),
                record(
                    -1,
                    Event::TimerFired(TimerFiredEvent {
                        timer_id: 1,
                        fire_at: at(60),
                    }),
                ),
                record(
                    2,
                    Event::TaskScheduled(TaskScheduledEvent {
                        name: "activity".into(),
                        ..Default::default()
                    }),
                ),
                clock(at(61).unwrap()),
                record(
                    -1,
                    Event::TaskCompleted(TaskCompletedEvent {
                        task_scheduled_id: 2,
                        result: Some("12".into()),
                    }),
                ),
            ],
        ]
        .concat();
        let insert = |place: usize, late: &[Event]| {
            let mut history = base.clone();
            let late = late.iter().map(|event| record(-1, event.clone()));
            history.splice(place..place, late);
            history
        };
        for (grouped, late) in [false, true]
            .into_iter()
            .flat_map(|grouped| results(action).map(|late| (grouped, late)))
        {
            for place in 3..=base.len() {
                let history = insert(place, std::slice::from_ref(&late));
                // Each split of the whole history, then each event on its own.
                for cut in 0..history.len() {
                    let (past, new) = history.split_at(cut);
                    match unawaited(begin, grouped, past, new) {
                        Ok(response) if response.actions.len() == 1 && output(&response) == 12 => {}
                        other => wrong.push(format!("{kind} at {place}, cut {cut}: {other:?}")),
                    }
                    if cut > 1
                        && let Err(error) = unawaited(begin, grouped, past, &history[cut..=cut])
                    {
                        wrong.push(format!("{kind} at {place}, event {cut}: {error}"));
                    }
                }
            }
        }
        let [good, bad] = results(action);
        let unknown = Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 9,
            result: None,
        });
        let other = match action {
            Action::ScheduleTask(_) => Event::SubOrchestrationInstanceCompleted(Default::default()),
            _ => Event::TaskCompleted(Default::default()),
        };
        for (case, history) in [
            ("before its start", insert(2, std::slice::from_ref(&good))),
            ("duplicate", insert(4, &[good, bad])),
            ("unknown task", insert(4, &[unknown])),
            ("another kind", insert(4, &[other])),
        ] {
            for grouped in [false, true] {
                match unawaited(begin, grouped, &history[..2], &history[2..]) {
                    Err(error) if !error.is::<DeterministicMismatch>() => {}
                    outcome => wrong.push(format!("{kind}, {case}: {outcome:?}")),
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong, first:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(12)].join("\n")
    );
    Ok(())
}

// The pinned Go SDK compares names with strings.EqualFold from Unicode 15.
#[test]
fn activity_names_fold_as_in_go() -> Result<()> {
    const NAMES: &[&str] = &[
        "\u{b5}g",
        "\u{212a}elvin",
        "\u{3d0}",
        "\u{1c80}",
        "\u{1e9b}",
        "\u{345}",
        "\u{df}",
        "\u{130}",
        "\u{131}",
        "\u{a7dc}",
    ];
    let mut wrong = vec![];
    for (index, recorded, equal) in [
        (0, "\u{3bc}G", true),
        (0, "\u{39c}g", true),
        (1, "kelvin", true),
        (2, "\u{392}", true),
        (3, "\u{432}", true),
        (4, "\u{1e60}", true),
        (5, "\u{1fbe}", true),
        (6, "\u{1e9e}", true),
        (6, "ss", false),
        (7, "i", false),
        (8, "I", false),
        // Unicode 16 pairs these letters. The pinned Go does not know them.
        (9, "\u{19b}", false),
    ] {
        let scheduled = Event::TaskScheduled(TaskScheduledEvent {
            name: recorded.into(),
            ..Default::default()
        });
        let result = settled(NAMES, Some(scheduled), move |turn| {
            let call = ActivityCall::default();
            turn.context.call_activity(NAMES[index], &call, None)
        });
        let correct = match &result {
            Ok(response) => equal && output(response) == 7,
            Err(error) => !equal && error.is::<DeterministicMismatch>(),
        };
        if !correct {
            wrong.push(format!("{} {recorded}", NAMES[index]));
        }
    }
    assert_eq!(wrong, [""; 0]);
    Ok(())
}
