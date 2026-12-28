//! Behavioral ports from Microsoft durabletask-go/client/{client_grpc,grpc_worker}_tracing_test.go (Apache-2.0).
use anyhow::{Result, bail};
use durabletask::{
    Context, Workflow,
    activity_context::ActivityCall,
    go_tracing::GoTracer,
    retry_policy::RetryPolicy,
    rollover::ContinueAsNew,
    tracing::{Span, SpanContext, SpanKind, SpanStatus, Tracer, attribute as attr},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
    worker_options::{Filters, Routing},
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default, Clone)]
struct Log(Arc<Mutex<Vec<Span>>>);
impl Log {
    fn worker(&self) -> GoTracer {
        let spans = self.clone();
        GoTracer::new(move |s: &Span| spans.0.lock().unwrap().push(s.clone()))
    }
    fn all(&self) -> Vec<Span> {
        self.0.lock().unwrap().clone()
    }
    fn named(&self, name: &str) -> Vec<Span> {
        self.all().into_iter().filter(|s| s.name == name).collect()
    }
    fn one(&self, name: &str) -> Span {
        let mut matches = self.named(name);
        assert_eq!(matches.len(), 1, "{name}");
        matches.pop().unwrap()
    }
}
fn inbound(sampled: bool) -> TraceContext {
    TraceContext {
        trace_parent: format!(
            "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-0{}",
            u8::from(sampled)
        ),
        trace_state: Some("vendor=value".into()),
        ..Default::default()
    }
}
fn event(id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(Timestamp {
            seconds: 100,
            nanos: 0,
        }),
        event_type: Some(kind),
    }
}
fn marker() -> HistoryEvent {
    event(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
}
fn begin<W: Workflow>(instance: &str, parent: Option<TraceContext>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: instance.into(),
        new_events: vec![
            marker(),
            event(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: W::NAME.into(),
                    version: Some(W::VERSION.into()),
                    parent_trace_context: parent,
                    orchestration_instance: Some(OrchestrationInstance {
                        instance_id: instance.into(),
                        execution_id: Some("exec".into()),
                    }),
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}
fn task(response: &OrchestratorResponse) -> &ScheduleTaskAction {
    let Some(Action::ScheduleTask(task)) = &response.actions[0].orchestrator_action_type else {
        panic!("expected scheduled activity")
    };
    task
}
fn advance(
    req: &mut OrchestratorRequest,
    response: &OrchestratorResponse,
    events: Vec<HistoryEvent>,
) {
    req.orchestration_trace_context = response.orchestration_trace_context.clone();
    req.past_events.append(&mut req.new_events);
    for action in &response.actions {
        let kind = match action.orchestrator_action_type.as_ref().unwrap() {
            Action::ScheduleTask(t) => Event::TaskScheduled(TaskScheduledEvent {
                name: t.name.clone(),
                input: t.input.clone(),
                version: t.version.clone(),
                parent_trace_context: t.parent_trace_context.clone(),
                ..Default::default()
            }),
            Action::CreateTimer(t) => Event::TimerCreated(TimerCreatedEvent { fire_at: t.fire_at }),
            _ => panic!("unexpected pending action"),
        };
        req.past_events.push(event(action.id, kind));
    }
    req.new_events.push(marker());
    req.new_events.extend(events);
}
fn completed(id: i32) -> HistoryEvent {
    event(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: None,
        }),
    )
}
fn fired(response: &OrchestratorResponse) -> HistoryEvent {
    let action = &response.actions[0];
    let Some(Action::CreateTimer(t)) = &action.orchestrator_action_type else {
        panic!("expected retry timer")
    };
    event(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: action.id,
            fire_at: t.fire_at,
        }),
    )
}
fn dispatch<W: Workflow>(
    worker: &GoTracer,
    w: &W,
    req: &OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    Ok(worker
        .prepare(w, req.clone(), "token".into(), 1024)?
        .accepted())
}

struct Flow<const VERSIONED: bool, F>(F);
impl<const VERSIONED: bool, F: Fn(&mut Context<'_>) -> Result<Value>> Workflow
    for Flow<VERSIONED, F>
{
    const NAME: &'static str = if VERSIONED { "Versioned" } else { "Work" };
    const VERSION: &'static str = if VERSIONED { "1.0" } else { "" };
    const ACTIVITIES: &'static [&'static str] = &["Work", "Flaky", "Fails", "Panics"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(ctx)
    }
    fn activity(&self, _: &str, _: i32, name: &str, _: Value) -> Result<Value> {
        match name {
            "Fails" => bail!("activity failed"),
            "Panics" => panic!("activity panicked"),
            "Work" => Ok(json!("done")),
            _ => panic!("unregistered handler invoked"),
        }
    }
}
type Work = Flow<false, fn(&mut Context<'_>) -> Result<Value>>;
fn work(ctx: &mut Context<'_>) -> Result<Value> {
    ctx.call_activity("Work", &ActivityCall::default(), None)
}
fn request(parent: Option<TraceContext>) -> OrchestratorRequest {
    begin::<Work>("instance", parent)
}
fn run(
    worker: &GoTracer,
    w: fn(&mut Context<'_>) -> Result<Value>,
    req: &OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    dispatch(worker, &Flow::<false, _>(w), req)
}

#[tokio::test]
async fn producer_context_becomes_the_worker_parent() -> Result<()> {
    for caller in [None, Some(SpanContext::try_from(&inbound(true))?)] {
        let log = Log::default();
        let producer = log.worker().client();
        let mut start = CreateInstanceRequest {
            name: "Work".into(),
            instance_id: "linked".into(),
            ..Default::default()
        };
        let active = match &caller {
            Some(parent) => parent.scope(|| producer.trace_request(&mut start)),
            None => producer.trace_request(&mut start),
        };
        let scheduled = Tracer::rpc(active, async { Ok(start) }).await?;
        let create = log.one("create_orchestration:Work");
        assert_eq!(create.parent, caller);
        assert_eq!(create.kind, SpanKind::Producer);
        let req = begin::<Work>(&scheduled.instance_id, scheduled.parent_trace_context);
        run(&log.worker(), |_| Ok(Value::Null), &req)?;
        let execution = log.one("orchestration:Work");
        assert_eq!(execution.context.trace_id(), create.context.trace_id());
        assert_eq!(execution.parent, Some(create.context));
        assert_eq!(log.all().len(), 2);
    }
    Ok(())
}

#[test]
fn absent_exporter_preserves_sampled_and_unsampled_client_metadata() -> Result<()> {
    for sampled in [true, false] {
        let wire = inbound(sampled);
        let caller = SpanContext::try_from(&wire)?;
        let mut start = CreateInstanceRequest {
            name: "Work".into(),
            ..Default::default()
        };
        let span = caller.scope(|| GoTracer::default().client().trace_request(&mut start));
        assert!(span.is_none());
        let outbound = start.parent_trace_context.unwrap();
        assert_eq!(outbound.trace_parent, wire.trace_parent);
        assert_eq!(outbound.trace_state, wire.trace_state);
    }
    Ok(())
}

#[test]
fn unsampled_producer_still_reserves_a_distinct_span_id() -> Result<()> {
    let log = Log::default();
    let caller = SpanContext::try_from(&inbound(false))?;
    let mut start = CreateInstanceRequest {
        name: "Work".into(),
        ..Default::default()
    };
    caller.scope(|| drop(log.worker().client().trace_request(&mut start)));
    let outgoing = SpanContext::try_from(start.parent_trace_context.as_ref().unwrap())?;
    assert_eq!(outgoing.trace_id(), caller.trace_id());
    assert_ne!(outgoing.span_id(), caller.span_id());
    assert_eq!(outgoing.trace_state(), Some("vendor=value"));
    assert!(!outgoing.is_sampled());
    assert!(log.all().is_empty());
    Ok(())
}

#[test]
fn sampling_and_propagation_survive_an_activity_round_trip() -> Result<()> {
    for mode in ["disabled", "unsampled", "root-unsampled"] {
        let log = Log::default();
        let worker = match mode {
            "disabled" => GoTracer::default(),
            "root-unsampled" => log.worker().with_root_sampler(|_| false),
            _ => log.worker(),
        };
        let mut req = request((mode != "root-unsampled").then(|| inbound(mode == "disabled")));
        if mode == "disabled" {
            req.orchestration_trace_context = Some(OrchestrationTraceContext {
                span_id: Some("0102030405060708".into()),
                span_start_time: None,
            });
        }
        let first = run(&worker, work, &req)?;
        let scheduled = SpanContext::try_from(task(&first).parent_trace_context.as_ref().unwrap())?;
        if mode == "disabled" {
            assert_eq!(
                first.orchestration_trace_context,
                req.orchestration_trace_context
            );
            assert_eq!(
                scheduled.trace_id(),
                SpanContext::try_from(&inbound(true))?.trace_id()
            );
        } else {
            assert!(!scheduled.is_sampled());
            if mode == "unsampled" {
                assert_eq!(scheduled.trace_state(), Some("vendor=value"));
            }
        }
        advance(&mut req, &first, vec![completed(0)]);
        run(&worker, work, &req)?;
        assert!(log.all().is_empty());
    }
    Ok(())
}

#[test]
fn root_identity_survives_fresh_workers_activity_and_timer() -> Result<()> {
    let seen = RefCell::new(Vec::new());
    let workflow = Flow::<false, _>(|ctx: &mut Context<'_>| {
        seen.borrow_mut().push(SpanContext::current().unwrap());
        work(ctx)?;
        ctx.timer(Duration::from_millis(1))?;
        Ok(Value::Null)
    });
    let mut req = request(None);
    let log = Log::default();
    let first = dispatch(&log.worker(), &workflow, &req)?;
    assert!(log.all().is_empty());
    let saved = first.orchestration_trace_context.as_ref().unwrap();
    let scheduled = SpanContext::try_from(task(&first).parent_trace_context.as_ref().unwrap())?;
    assert!(scheduled.is_sampled());
    advance(&mut req, &first, vec![completed(0)]);
    let second = dispatch(&log.worker(), &workflow, &req)?;
    assert_eq!(log.all().len(), 1);
    let activity = log.one("activity:Work");
    assert_eq!(activity.context, scheduled);
    assert_eq!(second.orchestration_trace_context.as_ref(), Some(saved));
    advance(&mut req, &second, vec![fired(&second)]);
    dispatch(&log.worker(), &workflow, &req)?;
    let root = log.one("orchestration:Work");
    assert!(root.parent.is_none());
    assert_eq!(root.context.trace_id(), scheduled.trace_id());
    assert_eq!(root.attributes[attr::STATUS], "Completed");
    assert_eq!(activity.parent.as_ref(), Some(&root.context));
    assert_eq!(
        format!("{:016x}", root.context.span_id()),
        *saved.span_id.as_ref().unwrap()
    );
    let time = saved.span_start_time.unwrap();
    assert_eq!(
        root.start_unix_nanos,
        time.seconds as u64 * 1_000_000_000 + time.nanos as u64
    );
    let timer = log.one("orchestration:Work:timer");
    assert_eq!(timer.context.trace_id(), scheduled.trace_id());
    assert_eq!(timer.parent.as_ref(), Some(&root.context));
    assert_eq!(seen.borrow().len(), 3);
    assert!(seen.borrow().iter().all(|logical| logical == &root.context));
    assert_eq!(log.all().len(), 3);
    Ok(())
}

#[test]
fn same_dispatch_respects_recorded_identity_and_missing_schedule_times() -> Result<()> {
    let scheduled = SpanContext::try_from(&inbound(true))?
        .with_span_id("0909090909090909")
        .unwrap();
    for (start, end) in [(Some(100), Some(101)), (None, Some(101)), (None, None)] {
        let log = Log::default();
        let mut req = request(Some(inbound(true)));
        let mut record = event(
            0,
            Event::TaskScheduled(TaskScheduledEvent {
                name: "Work".into(),
                parent_trace_context: Some((&scheduled).into()),
                ..Default::default()
            }),
        );
        record.timestamp = start.map(|seconds| Timestamp { seconds, nanos: 0 });
        let mut done = completed(0);
        done.timestamp = end.map(|seconds| Timestamp { seconds, nanos: 0 });
        req.new_events.extend([record, done]);
        run(&log.worker(), work, &req)?;
        let call = log.one("activity:Work");
        assert_eq!(call.context, scheduled);
        assert_eq!(call.kind, SpanKind::Client);
        let parent = log.one("orchestration:Work");
        assert_eq!(call.parent, Some(parent.context));
        if let Some(end) = end {
            assert_eq!(
                call.start_unix_nanos,
                start.unwrap_or(end) as u64 * 1_000_000_000
            );
            assert_eq!(call.end_unix_nanos, end as u64 * 1_000_000_000);
        } else {
            assert!(call.start_unix_nanos >= parent.start_unix_nanos);
            assert!(call.end_unix_nanos >= call.start_unix_nanos);
        }
    }
    Ok(())
}

#[test]
fn suspend_and_resume_export_one_activity_completion() -> Result<()> {
    let log = Log::default();
    let mut req = request(Some(inbound(true)));
    let first = run(&log.worker(), work, &req)?;
    advance(
        &mut req,
        &first,
        vec![
            event(-1, Event::ExecutionSuspended(Default::default())),
            completed(0),
        ],
    );
    let held = run(&log.worker(), work, &req)?;
    assert!(held.actions.is_empty());
    assert_eq!(log.all().len(), 1);
    log.one("activity:Work");
    advance(
        &mut req,
        &held,
        vec![event(-1, Event::ExecutionResumed(Default::default()))],
    );
    run(&log.worker(), work, &req)?;
    log.one("activity:Work");
    log.one("orchestration:Work");
    Ok(())
}

#[test]
fn retry_reserves_new_attempt_and_replays_prior_error_once() -> Result<()> {
    fn retry(ctx: &mut Context<'_>) -> Result<Value> {
        ctx.call_activity(
            "Flaky",
            &ActivityCall::default(),
            Some(&RetryPolicy {
                max_attempts: 2,
                initial_retry_interval_ns: 1_000_000,
                ..Default::default()
            }),
        )
    }
    let log = Log::default();
    let mut req = request(Some(inbound(true)));
    let first = run(&log.worker(), retry, &req)?;
    let failure = event(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 0,
            failure_details: Some(TaskFailureDetails {
                error_type: "Boom".into(),
                error_message: "first attempt failed".into(),
                ..Default::default()
            }),
        }),
    );
    advance(&mut req, &first, vec![failure]);
    let timer = run(&log.worker(), retry, &req)?;
    assert_eq!(log.all().len(), 1);
    assert_eq!(
        log.one("activity:Flaky").status,
        SpanStatus::Error("first attempt failed".into())
    );
    advance(&mut req, &timer, vec![fired(&timer)]);
    let second = run(&log.worker(), retry, &req)?;
    assert_ne!(
        SpanContext::try_from(task(&first).parent_trace_context.as_ref().unwrap())?.span_id(),
        SpanContext::try_from(task(&second).parent_trace_context.as_ref().unwrap())?.span_id()
    );
    advance(&mut req, &second, vec![completed(second.actions[0].id)]);
    run(&log.worker(), retry, &req)?;
    assert_eq!(log.named("activity:Flaky").len(), 2);
    log.one("orchestration:Work");
    log.one("orchestration:Work:timer");
    Ok(())
}

#[test]
fn execution_errors_and_oversized_results_use_final_completion_status() -> Result<()> {
    for large in [true, false] {
        let log = Log::default();
        let workflow = Flow::<false, _>(|_: &mut Context<'_>| {
            if large {
                Ok(json!("x".repeat(4096)))
            } else {
                bail!("boom")
            }
        });
        let worker = log.worker();
        let prepared = worker.prepare(
            &workflow,
            request(Some(inbound(true))),
            "token".into(),
            1024,
        )?;
        assert!(log.all().is_empty());
        let Some(Action::CompleteOrchestration(end)) =
            &prepared.response().actions[0].orchestrator_action_type
        else {
            panic!("missing completion")
        };
        assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
        if large {
            assert_eq!(
                end.failure_details.as_ref().unwrap().error_type,
                "OrchestratorResponseTooLarge"
            );
        }
        drop(prepared.accepted());
        let span = log.one("orchestration:Work");
        assert_eq!(span.attributes[attr::STATUS], "Failed");
        assert!(matches!(span.status, SpanStatus::Error(_)));
    }
    Ok(())
}

#[test]
fn receiver_completes_under_its_own_parent_without_a_producer() -> Result<()> {
    let parent: SpanContext = "00-09000000000000000000000000000000-0900000000000000-01".parse()?;
    let log = Log::default();
    let mut req = begin::<Work>("receiver", Some((&parent).into()));
    req.new_events.push(event(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: "approval".into(),
            input: Some(r#""approved""#.into()),
        }),
    ));
    let response = run(&log.worker(), |ctx| ctx.wait_event("approval"), &req)?;
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("missing result")
    };
    assert_eq!(end.result.as_deref(), Some(r#""approved""#));
    let spans = log.all();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].kind, SpanKind::Server);
    assert_eq!(spans[0].parent.as_ref(), Some(&parent));
    assert_eq!(spans[0].context.trace_id(), parent.trace_id());
    Ok(())
}

#[test]
fn rewind_marker_selects_the_latest_parent() -> Result<()> {
    let parent: SpanContext = "00-09080706050403020109080706050403-0908070605040302-01".parse()?;
    let log = Log::default();
    let mut req = request(Some(inbound(true)));
    req.past_events.append(&mut req.new_events);
    req.past_events.extend([
        marker(),
        event(
            -1,
            Event::ExecutionRewound(ExecutionRewoundEvent {
                parent_trace_context: Some((&parent).into()),
                ..Default::default()
            }),
        ),
    ]);
    req.new_events.push(marker());
    run(&log.worker(), |_| Ok(Value::Null), &req)?;
    let span = log.one("orchestration:Work");
    assert_eq!(span.context.trace_id(), parent.trace_id());
    assert_eq!(span.parent, Some(parent));
    Ok(())
}

#[test]
fn continued_and_rewound_executions_reserve_new_identities() -> Result<()> {
    let log = Log::default();
    let mut req = request(Some(inbound(true)));
    let response = run(
        &log.worker(),
        |ctx| {
            ctx.continue_as_new(ContinueAsNew::default())?;
            Ok(Value::Null)
        },
        &req,
    )?;
    let span = log.one("orchestration:Work");
    assert_eq!(span.attributes[attr::STATUS], "ContinuedAsNew");
    let saved = response.orchestration_trace_context.unwrap();
    assert_ne!(
        saved.span_id.unwrap(),
        format!("{:016x}", span.context.span_id())
    );
    let prior = "0707070707070707";
    req.orchestration_trace_context = Some(OrchestrationTraceContext {
        span_id: Some(prior.into()),
        span_start_time: saved.span_start_time,
    });
    req.past_events.append(&mut req.new_events);
    req.past_events.push(event(
        -1,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Failed.into(),
            ..Default::default()
        }),
    ));
    req.new_events.extend([
        marker(),
        event(-1, Event::ExecutionRewound(Default::default())),
    ]);
    let rewritten = run(
        &log.worker(),
        |_| panic!("rewind must not rerun the workflow"),
        &req,
    )?;
    assert!(matches!(
        &rewritten.actions[0].orchestrator_action_type,
        Some(Action::RewindOrchestration(_))
    ));
    assert_ne!(
        rewritten
            .orchestration_trace_context
            .unwrap()
            .span_id
            .unwrap(),
        prior
    );
    Ok(())
}

#[test]
fn termination_keeps_distinct_workflow_and_task_versions() -> Result<()> {
    type Versioned = Flow<true, fn(&mut Context<'_>) -> Result<Value>>;
    let log = Log::default();
    let workflow = Flow::<true, _>(|ctx: &mut Context<'_>| {
        let mut call = ActivityCall::default();
        call.version = Some("2.0".into());
        ctx.call_activity("Work", &call, None)?;
        ctx.wait_event("never")
    });
    let mut req = begin::<Versioned>("versioned", Some(inbound(true)));
    let first = dispatch(&log.worker(), &workflow, &req)?;
    advance(&mut req, &first, vec![completed(0)]);
    let waiting = dispatch(&log.worker(), &workflow, &req)?;
    assert_eq!(
        log.one("activity:Work@(2.0)").attributes[attr::VERSION],
        "2.0"
    );
    advance(
        &mut req,
        &waiting,
        vec![event(
            -1,
            Event::ExecutionTerminated(ExecutionTerminatedEvent {
                input: Some(r#""stop""#.into()),
                recurse: false,
            }),
        )],
    );
    dispatch(&log.worker(), &workflow, &req)?;
    let span = log.one("orchestration:Versioned@(1.0)");
    assert_eq!(span.attributes[attr::VERSION], "1.0");
    assert_eq!(span.attributes[attr::STATUS], "Terminated");
    assert_eq!(span.status, SpanStatus::Unset);
    Ok(())
}

fn item(name: &str) -> ActivityRequest {
    ActivityRequest {
        name: name.into(),
        version: Some("2.0".into()),
        task_id: 3,
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "instance".into(),
            ..Default::default()
        }),
        parent_trace_context: Some(inbound(true)),
        ..Default::default()
    }
}
#[test]
fn registered_activity_uses_provider_identity_and_reports_final_disposition() -> Result<()> {
    let log = Log::default();
    let worker = log.worker().with_activity_id_generator(|_| 42);
    let mut registry = durabletask::task_registry::TaskRegistry::default();
    let seen = Arc::new(Mutex::new(None));
    let observed = Arc::clone(&seen);
    registry.add_activity(
        "Expand",
        "2.0",
        Some(Box::new(move |_, _| {
            *observed.lock().unwrap() = SpanContext::current();
            Ok(json!("x".repeat(4096)))
        })),
    )?;
    let previous = SpanContext::current();
    let response =
        worker.registered_activity(&registry.executor(), item("Expand"), "lease".into(), 512)?;
    assert_eq!(SpanContext::current(), previous);
    assert_eq!(response.completion_token, "lease");
    assert!(response.result.is_none());
    let failure = response.failure_details.unwrap();
    assert_eq!(failure.error_type, "ActivityResponseTooLarge");
    assert!(failure.is_non_retriable);
    let span = log.one("activity:Expand@(2.0)");
    assert_eq!(span.kind, SpanKind::Server);
    assert_eq!(span.attributes[attr::STATUS], "Failed");
    assert!(matches!(span.status, SpanStatus::Error(_)));
    assert_eq!(
        span.parent.unwrap().span_id(),
        SpanContext::try_from(&inbound(true))?.span_id()
    );
    assert_eq!(span.context.span_id(), 42);
    assert_eq!(
        seen.lock().unwrap().as_ref().unwrap().span_id(),
        span.context.span_id()
    );
    Ok(())
}

#[tokio::test]
async fn handler_failure_panic_and_missing_registration_fail_the_work_item() -> Result<()> {
    let workflow: Work = Flow(work);
    for name in ["Fails", "Panics", "Missing"] {
        let log = Log::default();
        let completions = Cell::new(0);
        let worker = log.worker();
        let mut req = item(name);
        req.version = None;
        let accepted = worker
            .activity(
                &workflow,
                &Routing::default(),
                req,
                "token".into(),
                async |response| {
                    assert!(response.failure_details.is_some());
                    assert_eq!(response.completion_token, "token");
                    completions.set(completions.get() + 1);
                    Ok(())
                },
            )
            .await?;
        assert!(accepted);
        assert_eq!(completions.get(), 1);
        let spans = log.all();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].kind, SpanKind::Server);
        assert!(matches!(spans[0].status, SpanStatus::Error(_)));
        assert_eq!(spans[0].attributes[attr::STATUS], "Failed");
    }
    Ok(())
}

#[tokio::test]
async fn admission_precedes_execution_and_lost_ack_does_not_relabel_success() -> Result<()> {
    let log = Log::default();
    let ran = Cell::new(false);
    struct Probe<'a>(&'a Cell<bool>);
    impl Workflow for Probe<'_> {
        const NAME: &'static str = "Probe";
        const VERSION: &'static str = "1.0";
        const ACTIVITIES: &'static [&'static str] = &["Work"];
        fn run(&self, _: &mut Context<'_>, _: Value) -> Result<Value> {
            unreachable!()
        }
        fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
            self.0.set(true);
            Ok(json!("done"))
        }
    }
    let workflow = Probe(&ran);
    let mut filters = Filters::default();
    filters
        .named
        .activities
        .push(ActivityFilter::new("Work", &["1.0"]));
    let worker = log.worker();
    let admitted = worker
        .activity(
            &workflow,
            &filters.compile()?,
            item("Work"),
            "token".into(),
            async |_| panic!("rejected work must not complete"),
        )
        .await?;
    assert!(!admitted && !ran.get());
    assert!(log.all().is_empty());
    let mut calls = 0;
    let err = worker
        .activity(
            &workflow,
            &Routing::default(),
            item("Work"),
            "token".into(),
            async |response| {
                calls += 1;
                assert_eq!(response.result.as_deref(), Some(r#""done""#));
                Err(tonic::Status::not_found("work item gone").into())
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::NotFound
    );
    assert!(ran.get());
    assert_eq!(calls, 1);
    assert_eq!(log.all().len(), 1);
    let span = log.one("activity:Work@(2.0)");
    assert_eq!(span.attributes[attr::VERSION], "2.0");
    assert_eq!(span.attributes[attr::TASK_ID], "3");
    assert_eq!(span.attributes[attr::STATUS], "Completed");
    assert_eq!(span.status, SpanStatus::Unset);
    Ok(())
}

// The Go replay context does not expose SendEvent. Exercise the worker boundary
// with actual queued SDK actions rather than constructing send spans in the test.
fn sending(
    worker: &GoTracer,
    req: OrchestratorRequest,
    flow: fn(&mut Context<'_>) -> Result<Value>,
) -> Result<durabletask::go_tracing::PendingTurn> {
    worker.prepare_with(req, "token".into(), 1024, |request| {
        durabletask::PythonExecutor::default().execute(&Flow::<false, _>(flow), request)
    })
}
fn sender(ctx: &mut Context<'_>) -> Result<Value> {
    ctx.send_event("receiver", "approval", Some(&json!("approved")))?;
    ctx.wait_event("finish")
}

#[test]
fn event_sampling_leaves_the_actual_send_unchanged() -> Result<()> {
    for mode in ["missing-context", "disabled", "unsampled"] {
        let log = Log::default();
        let worker = if mode == "disabled" {
            GoTracer::default()
        } else {
            log.worker()
        };
        let parent = (mode != "missing-context").then(|| inbound(mode == "disabled"));
        let response = sending(&worker, begin::<Work>("sender", parent), |ctx| {
            ctx.send_event("receiver", "approval", Some(&json!(42)))?;
            Ok(Value::Null)
        })?
        .accepted();
        assert_eq!(response.actions.len(), 2);
        let Some(Action::SendEvent(send)) = &response.actions[0].orchestrator_action_type else {
            panic!("missing send")
        };
        assert_eq!(send.name, "approval");
        assert_eq!(send.data.as_deref(), Some("42"));
        if mode == "missing-context" {
            let event = log.one("orchestration_event:approval");
            let root = log.one("orchestration:Work");
            assert!(root.parent.is_none());
            assert_eq!(event.parent.as_ref(), Some(&root.context));
            assert_eq!(
                response
                    .orchestration_trace_context
                    .unwrap()
                    .span_id
                    .unwrap(),
                format!("{:016x}", root.context.span_id())
            );
        } else {
            assert!(log.all().is_empty());
        }
    }
    Ok(())
}

#[test]
fn one_way_send_acknowledged_as_new_history_is_not_reexported() -> Result<()> {
    let log = Log::default();
    let mut req = begin::<Work>("sender", Some(inbound(true)));
    let first = sending(&log.worker(), req.clone(), sender)?.accepted();
    let action = &first.actions[0];
    let Some(Action::SendEvent(send)) = &action.orchestrator_action_type else {
        panic!("expected send")
    };
    assert_eq!(send.data.as_deref(), Some(r#""approved""#));
    let span = log.one("orchestration_event:approval");
    assert_eq!(span.kind, SpanKind::Producer);
    assert_eq!(span.attributes[attr::EVENT_TARGET], "receiver");
    assert_eq!(span.attributes[attr::INSTANCE_ID], "sender");
    assert_eq!(span.context.trace_state(), Some("vendor=value"));
    assert_eq!(
        span.context.trace_id(),
        SpanContext::try_from(&inbound(true))?.trace_id()
    );
    assert_eq!(span.attributes[attr::NAME], "approval");
    assert_eq!(span.attributes[attr::TYPE], "event");
    assert!(!span.attributes.contains_key(attr::TASK_ID));
    assert!(!span.attributes.contains_key(attr::VERSION));
    assert_eq!(span.attributes["durabletask.task.execution_id"], "exec");
    assert_eq!(span.start_unix_nanos, span.end_unix_nanos);
    assert_eq!(
        format!("{:016x}", span.parent.unwrap().span_id()),
        first
            .orchestration_trace_context
            .as_ref()
            .unwrap()
            .span_id
            .as_deref()
            .unwrap()
    );
    req.orchestration_trace_context = first.orchestration_trace_context;
    req.past_events.append(&mut req.new_events);
    req.new_events.extend([
        marker(),
        event(
            action.id,
            Event::EventSent(EventSentEvent {
                instance_id: "receiver".into(),
                name: "approval".into(),
                input: send.data.clone(),
            }),
        ),
    ]);
    let waiting = sending(&log.worker(), req.clone(), sender)?.accepted();
    assert!(waiting.actions.is_empty());
    advance(
        &mut req,
        &waiting,
        vec![event(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: "finish".into(),
                input: None,
            }),
        )],
    );
    let done = sending(&log.worker(), req, sender)?.accepted();
    assert!(matches!(
        done.actions[0].orchestrator_action_type,
        Some(Action::CompleteOrchestration(_))
    ));
    log.one("orchestration_event:approval");
    log.one("orchestration:Work");
    Ok(())
}

#[test]
fn rollover_send_belongs_to_the_completing_execution() -> Result<()> {
    let log = Log::default();
    let response = sending(&log.worker(), request(Some(inbound(true))), |ctx| {
        ctx.send_event("receiver", "approval", None)?;
        ctx.continue_as_new(ContinueAsNew::default())?;
        Ok(Value::Null)
    })?
    .accepted();
    assert_eq!(response.actions.len(), 2);
    assert!(matches!(
        response.actions[0].orchestrator_action_type,
        Some(Action::SendEvent(_))
    ));
    let Some(Action::CompleteOrchestration(end)) = &response.actions[1].orchestrator_action_type
    else {
        panic!("missing rollover")
    };
    assert_eq!(
        end.orchestration_status,
        OrchestrationStatus::ContinuedAsNew as i32
    );
    let span = log.one("orchestration:Work");
    assert_eq!(
        log.one("orchestration_event:approval").parent.as_ref(),
        Some(&span.context)
    );
    assert_ne!(
        response
            .orchestration_trace_context
            .unwrap()
            .span_id
            .unwrap(),
        format!("{:016x}", span.context.span_id())
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn rejected_and_discarded_sends_export_no_producer() -> Result<()> {
    let log = Log::default();
    let pending = sending(&log.worker(), request(Some(inbound(true))), sender)?;
    let mut completions = 0;
    let mut abandons = 0;
    let error = pending
        .submit(
            async |response| {
                completions += 1;
                assert!(matches!(
                    response.actions[0].orchestrator_action_type,
                    Some(Action::SendEvent(_))
                ));
                Err(tonic::Status::invalid_argument("rejected"))
            },
            async |abandon| {
                assert_eq!(abandon.completion_token, "token");
                abandons += 1;
                Ok(())
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!((completions, abandons), (1, 1));
    // An oversized response must not end a workflow while its entities remain locked.
    let mut locked = request(Some(inbound(true)));
    locked.past_events.push(event(
        1,
        Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: "section".into(),
            lock_set: (0..200).map(|i| format!("@stock@{i}")).collect(),
            ..Default::default()
        }),
    ));
    let pending = log
        .worker()
        .prepare_with(locked, "locked".into(), 1024, |_| {
            Ok(OrchestratorResponse {
                custom_status: Some("x".repeat(4096)),
                ..Default::default()
            })
        })?;
    let mut released = None;
    pending
        .submit(
            async |_| panic!("partial completion"),
            async |request| {
                released = Some(request.completion_token);
                Ok(())
            },
        )
        .await
        .unwrap_err();
    assert_eq!(released.as_deref(), Some("locked"));
    assert!(log.all().is_empty());
    let response = sending(&log.worker(), request(Some(inbound(true))), |ctx| {
        ctx.send_event("receiver", "approval", Some(&json!("x".repeat(4096))))?;
        Ok(Value::Null)
    })?
    .accepted();
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("missing terminal failure")
    };
    assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
    assert!(log.named("orchestration_event:approval").is_empty());
    Ok(())
}
