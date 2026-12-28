// durabletask-go/task/{context,tag_identity,tag_identity_bench,versioning}_test.go
use anyhow::Result;
use durabletask::{
    Context, Workflow,
    activity_context::{ActivityCall, ActivityHost, OrchestrationIdentity},
    context_fields, replay_turn,
    retry_policy::{RetryOptions, RetryPolicy},
    user_tags,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::HashMap};

type Tags = HashMap<String, String>;

fn tags(values: &[(&str, &str)]) -> Tags {
    values.iter().map(|&(k, v)| (k.into(), v.into())).collect()
}

fn encoded(fields: &Tags, user: &Tags) -> Tags {
    let mut start = CreateInstanceRequest::default();
    start.add_context_fields(fields).unwrap();
    start.add_tags(user).unwrap();
    start.tags
}

fn instance(id: &str) -> OrchestrationInstance {
    OrchestrationInstance {
        instance_id: id.into(),
        execution_id: None,
    }
}

fn request(name: &str, task_id: i32, tags: Tags) -> ActivityRequest {
    ActivityRequest {
        name: name.into(),
        orchestration_instance: Some(instance("instance")),
        task_id,
        tags,
        ..Default::default()
    }
}

#[test]
fn explicit_identity_and_durable_fields_win() -> Result<()> {
    let identity = OrchestrationIdentity {
        instance_id: "explicit-instance".into(),
        name: "explicit-name".into(),
        version: "explicit-version".into(),
        parent_instance_id: "explicit-parent".into(),
    };
    let host = ActivityHost {
        orchestration: Some(identity.clone()),
        fields: tags(&[("tenant", "worker"), ("worker", "local")]),
        ..Default::default()
    };
    let metadata = encoded(
        &tags(&[("tenant", "durable")]),
        &tags(&[("user", "not a context field")]),
    );
    let response = host.execute(request("inspect", 4, metadata), |ctx, _| {
        assert_eq!(ctx.orchestration, &identity);
        assert_eq!(
            ctx.fields,
            tags(&[("tenant", "durable"), ("worker", "local")])
        );
        Ok(json!("retained"))
    })?;
    assert_eq!(response.instance_id, "instance");
    assert_eq!(response.result.as_deref(), Some(r#""retained""#));
    Ok(())
}

#[test]
fn decode_fields_without_inventing_parent_identity() -> Result<()> {
    let mut req = request(
        "inspect-tags",
        4,
        encoded(&tags(&[("tenant", "tagged")]), &Tags::new()),
    );
    req.orchestration_instance = Some(instance("tagged-instance"));
    let response = ActivityHost::default()
        .execute(req, |ctx, _| Ok(json!([ctx.orchestration, ctx.fields])))?;
    let (identity, fields): (OrchestrationIdentity, Tags) =
        serde_json::from_str(&response.result.unwrap())?;
    assert_eq!(
        identity,
        OrchestrationIdentity {
            instance_id: "tagged-instance".into(),
            ..Default::default()
        }
    );
    assert_eq!(fields["tenant"], "tagged");
    Ok(())
}

#[test]
fn handler_receives_logger_and_both_identities() -> Result<()> {
    let logs = RefCell::new(Vec::new());
    let logger = |message: &str| logs.borrow_mut().push(message.to_owned());
    let host = ActivityHost {
        orchestration: Some(OrchestrationIdentity {
            instance_id: "activity-context".into(),
            name: "parent".into(),
            version: "v3".into(),
            ..Default::default()
        }),
        fields: tags(&[("feature", "enabled")]),
        logger: Some(&logger),
    };
    let mut req = request("inspect", 9, Tags::new());
    req.orchestration_instance = Some(instance("activity-context"));
    req.version = Some("a1".into());
    let response = host.execute(req, |ctx, _| {
        ctx.log("activity log");
        Ok(json!([ctx.orchestration, ctx.activity, ctx.fields]))
    })?;
    let output: Value = serde_json::from_str(&response.result.unwrap())?;
    assert_eq!(output[0]["name"], "parent");
    assert_eq!(output[0]["version"], "v3");
    assert_eq!(
        output[1],
        json!({"name":"inspect", "version":"a1", "task_id":9, "instance_id":"activity-context"})
    );
    assert_eq!(output[2]["feature"], "enabled");
    assert_eq!(*logs.borrow(), ["activity log"]);
    Ok(())
}

#[test]
fn reject_empty_and_reserved_keys() {
    for key in [
        "",
        "__durabletask.context.tenant",
        "__durabletask.tags.tenant",
    ] {
        assert!(
            ActivityCall::default()
                .with_tags(&tags(&[(key, "value")]))
                .is_err()
        );
    }
}

#[test]
fn report_first_invalid_key_in_sorted_order() {
    for _ in 0..20 {
        let invalid = tags(&[
            ("__durabletask.context.z", "value"),
            ("__durabletask.context.a", "value"),
        ]);
        let error = ActivityCall::default().with_tags(&invalid).unwrap_err();
        assert_eq!(
            error.to_string(),
            r#"activity tag "__durabletask.context.a" uses a reserved prefix"#
        );
    }
}

fn record(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(event),
        ..Default::default()
    }
}

fn turn(timestamp: Timestamp) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(timestamp),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}

fn start(version: &str, tags: Tags) -> OrchestratorRequest {
    let started = ExecutionStartedEvent {
        name: "parent".into(),
        version: Some(version.into()),
        orchestration_instance: Some(instance("instance")),
        parent_instance: Some(ParentInstanceInfo {
            name: Some("root".into()),
            task_scheduled_id: 7,
            orchestration_instance: Some(instance("root-instance")),
            ..Default::default()
        }),
        tags,
        ..Default::default()
    };
    OrchestratorRequest {
        instance_id: "instance".into(),
        new_events: vec![
            turn(Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            record(-1, Event::ExecutionStarted(started)),
        ],
        ..Default::default()
    }
}

struct Parent<const VERSIONED: bool> {
    call: ActivityCall,
    retry: bool,
    host: ActivityHost<'static>,
}

impl<const VERSIONED: bool> Workflow for Parent<VERSIONED> {
    const NAME: &'static str = "parent";
    const VERSION: &'static str = if VERSIONED { "v1" } else { "" };
    const ACTIVITIES: &'static [&'static str] = &["inspect", "flaky", "activity"];

    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        if self.retry {
            return ctx.call_activity(
                "flaky",
                &self.call,
                Some(&RetryPolicy {
                    max_attempts: 2,
                    initial_retry_interval_ns: 1_000_000_000,
                    ..Default::default()
                }),
            );
        }
        if self.call.input.is_none() {
            let mut overrides = tags(&[("scope", "activity"), ("child", "yes")]);
            ctx.schedule_activity("activity", &ActivityCall::default().with_tags(&overrides)?)?;
            overrides.insert("child".into(), "mutated".into());
        } else {
            ctx.schedule_activity("inspect", &self.call)?;
        }
        Ok(Value::Null)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        panic!("replay invoked the activity")
    }
}

fn scheduled(response: &OrchestratorResponse, id: i32) -> &ScheduleTaskAction {
    let action = response.actions.iter().find(|a| a.id == id).unwrap();
    let Some(Action::ScheduleTask(task)) = &action.orchestrator_action_type else {
        panic!("expected scheduled task, got {action:?}")
    };
    task
}

fn history(id: i32, task: &ScheduleTaskAction) -> HistoryEvent {
    record(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: task.name.clone(),
            version: task.version.clone(),
            input: task.input.clone(),
            tags: task.tags.clone(),
            parent_trace_context: task.parent_trace_context.clone(),
        }),
    )
}

fn delivery(id: i32, task: &ScheduleTaskAction) -> ActivityRequest {
    ActivityRequest {
        version: task.version.clone(),
        input: task.input.clone(),
        parent_trace_context: task.parent_trace_context.clone(),
        ..request(&task.name, id, task.tags.clone())
    }
}

fn identity<const VERSIONED: bool>(caller: bool) -> Result<()> {
    let mut fields = Tags::new();
    let mut user = Tags::new();
    let mut call = ActivityCall::default();
    call.input = Some(r#""input""#.into());
    call.version = Some("a2".into());
    if caller {
        fields = tags(&[("tenant", "persisted"), ("empty", "")]);
        user = tags(&[("tenant", "user"), ("scope", "parent"), ("empty", "")]);
        call = call.with_tags(&tags(&[("scope", "activity")]))?;
    }
    let parent = Parent::<VERSIONED> {
        call,
        retry: false,
        host: ActivityHost::default(),
    };
    let response = replay_turn(
        &parent,
        start(Parent::<VERSIONED>::VERSION, encoded(&fields, &user)),
    )?;
    let task = scheduled(&response, 0);
    assert_eq!(task.input.as_deref(), Some(r#""input""#));
    assert_eq!(task.version.as_deref(), Some("a2"));
    assert_eq!(context_fields(&task.tags), fields);
    if caller {
        user.insert("scope".into(), "activity".into());
        assert_eq!(user_tags(&task.tags), user);
    } else {
        assert!(task.tags.is_empty());
    }
    let result = parent.host.execute(delivery(0, task), |ctx, input| {
        assert_eq!(
            *ctx.orchestration,
            OrchestrationIdentity {
                instance_id: "instance".into(),
                ..Default::default()
            }
        );
        assert_eq!(ctx.activity.instance_id, "instance");
        assert_eq!(ctx.activity.name, "inspect");
        assert_eq!(ctx.activity.version, "a2");
        assert_eq!(ctx.activity.task_id, 0);
        assert_eq!(ctx.fields, fields);
        assert_eq!(input, "input");
        Ok(input)
    })?;
    assert_eq!(result.result, task.input);
    Ok(())
}

#[test]
fn work_item_identity_with_and_without_caller_data() -> Result<()> {
    for caller in [false, true] {
        identity::<false>(caller)?;
        identity::<true>(caller)?;
    }
    Ok(())
}

#[test]
fn activity_overrides_are_isolated_from_completion() -> Result<()> {
    let parent = Parent::<false> {
        call: ActivityCall::default(),
        retry: false,
        host: ActivityHost::default(),
    };
    let original = tags(&[("scope", "orchestration"), ("parent", "yes")]);
    let mut request = start("", original.clone());
    request
        .new_events
        .push(record(-1, Event::ExecutionSuspended(Default::default())));
    assert!(replay_turn(&parent, request.clone())?.actions.is_empty());
    request.past_events = std::mem::take(&mut request.new_events);
    request
        .new_events
        .push(record(-1, Event::ExecutionResumed(Default::default())));
    let response = replay_turn(&parent, request)?;
    assert_eq!(response.actions.len(), 2);
    assert_eq!(
        user_tags(&scheduled(&response, 0).tags),
        tags(&[("scope", "activity"), ("parent", "yes"), ("child", "yes")])
    );
    let Some(Action::CompleteOrchestration(end)) = &response.actions[1].orchestrator_action_type
    else {
        panic!("missing completion")
    };
    assert_eq!(user_tags(&end.tags), original);
    Ok(())
}

#[test]
fn native_identity_reduces_all_three_wire_messages() -> Result<()> {
    let mut call = ActivityCall::default();
    call.input = Some(r#""input""#.into());
    let parent = Parent::<true> {
        call,
        retry: false,
        host: ActivityHost::default(),
    };
    let response = replay_turn(&parent, start("v1", Tags::new()))?;
    let mut task = scheduled(&response, 0).clone();
    assert!(task.tags.is_empty());
    task.parent_trace_context = Some(TraceContext {
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
        ..Default::default()
    });
    let mut old = task.clone();
    old.tags = tags(&[
        ("__durabletask.context.encoding", "1"),
        ("__durabletask.context.instance_id", "instance"),
        ("__durabletask.context.orchestration_name", "parent"),
        ("__durabletask.context.orchestration_version", "v1"),
        ("__durabletask.context.parent_instance_id", "root-instance"),
    ]);
    let event = |action| HistoryEvent {
        timestamp: Some(Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
        ..history(0, action)
    };
    fn smaller(current: impl Message, previous: impl Message) {
        assert!(current.encode_to_vec().len() < previous.encode_to_vec().len());
    }
    smaller(event(&task), event(&old));
    smaller(delivery(0, &task), delivery(0, &old));
    smaller(task, old);
    Ok(())
}

struct PlainRetry;
impl Workflow for PlainRetry {
    const NAME: &'static str = "parent";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["activity"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let policy = RetryPolicy {
            max_attempts: 2,
            initial_retry_interval_ns: 1,
            ..Default::default()
        };
        ctx.call_with_retry("activity", None, &RetryOptions::activity(&policy)?)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("replay runs no activity")
    }
}

// Without the tags, an activity cannot see the tenant or trace of its workflow.
#[test]
fn a_plain_retry_inherits_the_metadata_of_the_workflow() -> Result<()> {
    let fields = tags(&[("tenant", "persisted")]);
    let user = tags(&[("scope", "parent")]);
    let response = replay_turn(&PlainRetry, start("", encoded(&fields, &user)))?;
    let task = scheduled(&response, 0);
    assert_eq!(context_fields(&task.tags), fields);
    assert_eq!(user_tags(&task.tags), user);
    Ok(())
}

#[test]
fn retry_redelivery_keeps_metadata_and_completes() -> Result<()> {
    let mut call = ActivityCall::default().with_tags(&tags(&[("scope", "activity")]))?;
    call.input = Some(r#""retry""#.into());
    let mut parent = Parent::<true> {
        call,
        retry: true,
        host: ActivityHost::default(),
    };
    let fields = tags(&[("tenant", "persisted")]);
    let mut req = start(
        "v1",
        encoded(&fields, &tags(&[("scope", "parent"), ("user", "retained")])),
    );
    let initial = replay_turn(&parent, req.clone())?;
    let first = scheduled(&initial, 0);
    assert_eq!(first.version.as_deref(), Some("v1"));
    assert_eq!(first.input.as_deref(), Some(r#""retry""#));
    assert_eq!(
        user_tags(&first.tags),
        tags(&[("scope", "activity"), ("user", "retained")])
    );
    req.past_events.append(&mut req.new_events);
    req.past_events.push(history(0, first));
    req.past_events.push(record(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 0,
            failure_details: Some(TaskFailureDetails {
                error_type: "Transient".into(),
                error_message: "retry".into(),
                ..Default::default()
            }),
        }),
    ));
    let timer = replay_turn(&parent, req.clone())?;
    assert_eq!(timer.actions.len(), 1);
    assert_eq!(timer.actions[0].id, 1);
    let Some(Action::CreateTimer(delay)) = &timer.actions[0].orchestrator_action_type else {
        panic!("missing retry timer")
    };
    let fire_at = delay.fire_at;
    req.past_events.push(record(
        1,
        Event::TimerCreated(TimerCreatedEvent { fire_at }),
    ));
    req.new_events = vec![
        turn(fire_at.unwrap()),
        record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                timer_id: 1,
                fire_at,
            }),
        ),
    ];
    parent.host.fields = tags(&[("host", "first")]);
    let live = replay_turn(&parent, req.clone())?;
    req.past_events.append(&mut req.new_events);
    parent.host.fields = tags(&[("host", "second")]);
    assert_eq!(live, replay_turn(&parent, req.clone())?);
    let retry = scheduled(&live, 2);
    assert_eq!(first, retry);
    let completed = ActivityHost::default().execute(delivery(2, retry), |ctx, _| {
        assert_eq!(
            *ctx.orchestration,
            OrchestrationIdentity {
                instance_id: "instance".into(),
                ..Default::default()
            }
        );
        assert_eq!(ctx.fields, fields);
        Ok(json!("recovered"))
    })?;
    assert_eq!(completed.result.as_deref(), Some(r#""recovered""#));
    req.past_events.push(history(2, retry));
    req.new_events.push(record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: completed.task_id,
            result: completed.result,
        }),
    ));
    let finished = replay_turn(&parent, req)?;
    let Some(Action::CompleteOrchestration(end)) = &finished.actions[0].orchestrator_action_type
    else {
        panic!("missing completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    Ok(())
}
