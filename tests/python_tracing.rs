//! Durable Task Python tracing scenarios with real replay and protobuf messages.
use anyhow::Result;
use durabletask::{
    Context, Workflow,
    retry_policy::{RetryOptions, RetryPolicy, RetryTarget},
    rollover::RolloverProtocol::Python,
    tracing::{
        ClientSpan, OrchestrationSpan, Span, SpanContext, SpanKind, SpanOptions, SpanStatus,
        TimerSpan, Tracer, orchestration_trace_context,
    },
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const ID: &str = "00f067aa0ba902b7";
fn inbound() -> TraceContext {
    TraceContext {
        trace_parent: PARENT.into(),
        trace_state: Some("vendor=one".into()),
        ..Default::default()
    }
}
fn capture() -> (Tracer, Arc<Mutex<Vec<Span>>>) {
    let out = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&out);
    (
        Tracer::new(move |s: &Span| sink.lock().unwrap().push(s.clone())),
        out,
    )
}
fn event(id: i32, seconds: i64, e: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(Timestamp { seconds, nanos: 0 }),
        event_type: Some(e),
    }
}
fn request(parent: Option<TraceContext>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "inst".into(),
        new_events: vec![
            event(
                -1,
                50,
                Event::OrchestratorStarted(OrchestratorStartedEvent {}),
            ),
            event(
                -1,
                50,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: "Flow".into(),
                    parent_trace_context: parent,
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}
enum Work {
    Call(bool),
    Timers,
    User(Tracer),
}
impl Workflow for Work {
    const NAME: &'static str = "Flow";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["Say"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        match self {
            Self::Call(child) => {
                let policy = RetryPolicy {
                    initial_retry_interval_ns: 1,
                    max_attempts: 1,
                    ..Default::default()
                };
                let options = if *child {
                    RetryOptions::sub_orchestration(&policy)?
                } else {
                    RetryOptions::activity(&policy)?
                };
                ctx.call_with_retry("Say", None, &options)
            }
            Self::Timers => {
                ctx.timer(Duration::from_secs(1))?;
                ctx.timer(Duration::from_secs(2))?;
                Ok(Value::Null)
            }
            Self::User(t) => Ok(t.in_span(SpanOptions::new("user-orchestrator"), |_| Value::Null)),
        }
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

#[test]
fn calls_resume_under_one_server_and_past_results_stay_silent() -> Result<()> {
    for child in [false, true] {
        for failed in [false, true] {
            let (t, out) = capture();
            let flow = Work::Call(child);
            let mut req = request(Some(inbound()));
            let first = t.replay_turn(&flow, req.clone(), Python)?;
            assert!(out.lock().unwrap().is_empty());
            let saved = first.orchestration_trace_context.unwrap();
            let server = SpanContext::try_from(&inbound())?
                .with_span_id(saved.span_id.as_deref().unwrap())
                .unwrap();
            assert_ne!(server.span_id(), 0xb7ad6b7169203331);
            let scheduled = match first.actions[0].orchestrator_action_type.as_ref().unwrap() {
                Action::ScheduleTask(a) if !child => a.parent_trace_context.clone().unwrap(),
                Action::CreateSubOrchestration(a) if child => {
                    a.parent_trace_context.clone().unwrap()
                }
                _ => panic!("missing call"),
            };
            let client = SpanContext::try_from(&scheduled)?;
            assert_eq!(client.trace_id(), server.trace_id());
            assert_ne!(client.span_id(), server.span_id());
            assert_eq!(client.trace_state(), Some("vendor=one"));
            req.orchestration_trace_context = Some(saved.clone());
            req.past_events = std::mem::take(&mut req.new_events);
            let start = if child { 150 } else { 100 };
            let end = if child {
                300
            } else if failed {
                250
            } else {
                200
            };
            req.past_events.push(event(
                1,
                start,
                if child {
                    Event::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                        name: "Say".into(),
                        instance_id: "inst:0001".into(),
                        parent_trace_context: Some(scheduled),
                        ..Default::default()
                    })
                } else {
                    Event::TaskScheduled(TaskScheduledEvent {
                        name: "Say".into(),
                        parent_trace_context: Some(scheduled),
                        ..Default::default()
                    })
                },
            ));
            let failure_details = Some(TaskFailureDetails {
                error_type: "Error".into(),
                error_message: "boom".into(),
                ..Default::default()
            });
            req.new_events.push(event(
                -1,
                end,
                match (child, failed) {
                    (false, false) => Event::TaskCompleted(TaskCompletedEvent {
                        task_scheduled_id: 1,
                        result: Some("42".into()),
                    }),
                    (false, true) => Event::TaskFailed(TaskFailedEvent {
                        task_scheduled_id: 1,
                        failure_details,
                    }),
                    (true, false) => Event::SubOrchestrationInstanceCompleted(
                        SubOrchestrationInstanceCompletedEvent {
                            task_scheduled_id: 1,
                            result: Some("42".into()),
                        },
                    ),
                    (true, true) => {
                        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                            task_scheduled_id: 1,
                            failure_details,
                        })
                    }
                },
            ));
            let decoded = OrchestratorRequest::decode(req.encode_to_vec().as_slice())?;
            let final_turn = t.replay_turn(&flow, decoded, Python)?;
            assert_eq!(
                final_turn.orchestration_trace_context.as_ref(),
                Some(&saved)
            );
            let spans = std::mem::take(&mut *out.lock().unwrap());
            assert_eq!(spans.len(), 2);
            let (call, workflow) = (&spans[0], &spans[1]);
            assert_eq!(call.kind, SpanKind::Client);
            assert_eq!(
                call.name,
                if child {
                    "orchestration:Say"
                } else {
                    "activity:Say"
                }
            );
            assert_eq!(call.context, client);
            assert_eq!(call.parent.as_ref(), Some(&server));
            assert_eq!(call.start_unix_nanos, start as u64 * 1_000_000_000);
            assert_eq!(call.end_unix_nanos, end as u64 * 1_000_000_000);
            assert_eq!(workflow.kind, SpanKind::Server);
            assert_eq!(workflow.name, "orchestration:Flow");
            assert_eq!(workflow.context, server);
            assert_eq!(workflow.parent.as_ref().unwrap().to_string(), PARENT);
            let stamp = saved.span_start_time.unwrap();
            assert_eq!(
                workflow.start_unix_nanos,
                stamp.seconds as u64 * 1_000_000_000 + stamp.nanos as u64
            );
            assert_eq!(workflow.attributes["durabletask.type"], "orchestration");
            assert_eq!(workflow.attributes["durabletask.task.name"], "Flow");
            assert_eq!(workflow.attributes["durabletask.task.instance_id"], "inst");
            if failed {
                assert_eq!(call.status, SpanStatus::Error("boom".into()));
                assert!(matches!(workflow.status, SpanStatus::Error(_)));
                assert_eq!(workflow.attributes["durabletask.task.status"], "Failed");
            } else {
                assert_eq!(workflow.status, SpanStatus::Unset);
                assert_eq!(workflow.attributes["durabletask.task.status"], "Completed");
            }
            req.past_events.append(&mut req.new_events);
            t.replay_turn(&flow, req, Python)?;
            assert_eq!(
                out.lock()
                    .unwrap()
                    .iter()
                    .map(|s| s.kind)
                    .collect::<Vec<_>>(),
                [SpanKind::Server]
            );
        }
    }
    Ok(())
}

#[test]
fn timer_replay_uses_persisted_parent_and_only_new_firing() -> Result<()> {
    let (t, out) = capture();
    let mut req = request(Some(inbound()));
    req.orchestration_trace_context = Some(OrchestrationTraceContext {
        span_id: Some(ID.into()),
        span_start_time: Some(Timestamp {
            seconds: 49,
            nanos: 123,
        }),
    });
    req.past_events = std::mem::take(&mut req.new_events);
    for id in 1..=2 {
        let fire_at = Some(Timestamp {
            seconds: 50 + i64::from(id),
            nanos: 0,
        });
        req.past_events.push(event(
            id,
            50,
            Event::TimerCreated(TimerCreatedEvent { fire_at }),
        ));
        let fired = event(
            -1,
            50 + i64::from(id),
            Event::TimerFired(TimerFiredEvent {
                timer_id: id,
                fire_at,
            }),
        );
        if id == 1 {
            req.past_events.push(fired);
        } else {
            req.new_events.push(fired);
        }
    }
    let response = t.replay_turn(&Work::Timers, req, Python)?;
    assert_eq!(
        response
            .orchestration_trace_context
            .unwrap()
            .span_id
            .as_deref(),
        Some(ID)
    );
    let spans = out.lock().unwrap();
    assert_eq!(spans.len(), 2);
    let timer = &spans[0];
    assert_eq!(timer.kind, SpanKind::Internal);
    assert_eq!(timer.name, "orchestration:Flow:timer");
    assert_eq!(timer.attributes["durabletask.type"], "timer");
    assert_eq!(
        timer.attributes["durabletask.fire_at"],
        "1970-01-01T00:00:52+00:00"
    );
    assert_eq!(timer.attributes["durabletask.task.task_id"], "2");
    assert_eq!(timer.start_unix_nanos, 50_000_000_000);
    assert!(timer.end_unix_nanos > timer.start_unix_nanos);
    assert_eq!(timer.parent.as_ref(), Some(&spans[1].context));
    assert_eq!(timer.context.trace_id(), spans[1].context.trace_id());
    assert_eq!(spans[1].context.span_id(), 0x00f067aa0ba902b7);
    assert_eq!(spans[1].start_unix_nanos, 49_000_000_123);
    Ok(())
}

#[tokio::test]
async fn producer_to_worker_scopes_restore_the_host() -> Result<()> {
    let (t, out) = capture();
    let host = SpanContext::try_from(&inbound())?;
    assert!(t.current_trace_context().is_none());
    host.clone()
        .scope_async(async {
            let mut req = CreateInstanceRequest {
                name: "Flow".into(),
                instance_id: "inst".into(),
                ..Default::default()
            };
            let pass = Tracer::propagate_only();
            assert!(pass.trace_request(&mut req).is_none());
            assert_eq!(
                req.parent_trace_context.as_ref().unwrap().trace_parent,
                PARENT
            );
            assert!(pass.start_event("Go", "inst").is_none());
            tokio::task::yield_now().await;
            let producer = t.trace_request(&mut req).unwrap();
            let wire = req.parent_trace_context.unwrap();
            assert_eq!(SpanContext::try_from(&wire)?, *producer.context());
            assert_ne!(wire.trace_parent, PARENT);
            drop(producer);
            let response =
                pass.replay_turn(&Work::User(t.clone()), request(Some(wire.clone())), Python)?;
            assert!(response.orchestration_trace_context.is_none());
            pass.activity("inst", 1, "Say", Some(&wire), || {
                t.in_span(SpanOptions::new("user-activity"), |_| Ok(()))
            })?;
            assert_eq!(SpanContext::current().as_ref(), Some(&host));
            drop(t.start_orchestration("Flow", "inst", Some("2.0"), None));
            drop(t.start_event("Go", "inst"));
            t.record_event("approval", "inst", Some("dest"), Some(&host));
            t.record_event("local", "inst", None, None);
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    assert!(SpanContext::current().is_none());
    let spans = out.lock().unwrap();
    assert_eq!(spans.len(), 7);
    let create = &spans[0];
    assert_eq!(create.name, "create_orchestration:Flow");
    assert_eq!(create.kind, SpanKind::Producer);
    assert_eq!(create.parent.as_ref(), Some(&host));
    assert_eq!(create.attributes["durabletask.type"], "orchestration");
    assert_eq!(create.attributes["durabletask.task.name"], "Flow");
    assert_eq!(create.attributes["durabletask.task.instance_id"], "inst");
    assert_eq!(spans[1].name, "user-orchestrator");
    assert_eq!(spans[2].name, "user-activity");
    for user in &spans[1..3] {
        assert_eq!(user.parent.as_ref(), Some(&create.context));
        assert_eq!(user.context.trace_id(), host.trace_id());
    }
    assert_eq!(spans[3].name, "create_orchestration:Flow@(2.0)");
    assert_eq!(spans[3].attributes["durabletask.task.version"], "2.0");
    assert_eq!(spans[4].name, "orchestration_event:Go");
    assert_eq!(spans[4].kind, SpanKind::Producer);
    assert_eq!(spans[4].attributes["durabletask.type"], "event");
    assert_eq!(spans[4].attributes["durabletask.task.name"], "Go");
    assert_eq!(
        spans[4].attributes["durabletask.event.target_instance_id"],
        "inst"
    );
    assert_eq!(spans[5].name, "orchestration_event:approval");
    assert_eq!(spans[5].kind, SpanKind::Producer);
    assert_eq!(spans[5].attributes["durabletask.type"], "event");
    assert_eq!(
        spans[5].attributes["durabletask.event.target_instance_id"],
        "dest"
    );
    assert_eq!(spans[5].parent.as_ref(), Some(&host));
    assert_eq!(spans[5].context.trace_id(), host.trace_id());
    assert!(
        !spans[6]
            .attributes
            .contains_key("durabletask.event.target_instance_id")
    );
    Ok(())
}

#[test]
fn traceparent_round_trip_rejects_corruption_and_preserves_sampling() -> Result<()> {
    let (t, out) = capture();
    assert!(t.extract(None).is_none());
    assert!(t.client_trace_context(None).is_none());
    for bad in [
        "",
        "not-a-traceparent",
        "00-abc",
        "00-00000000000000000000000000000000-b7ad6b7169203331-01",
        "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b716920333z-01",
        "00-0af7651916cd43dd8448eb211c80319C-b7ad6b7169203331-01",
    ] {
        let invalid = TraceContext {
            trace_parent: bad.into(),
            ..Default::default()
        };
        assert!(t.extract(Some(&invalid)).is_none());
        assert!(t.reconstruct(&invalid, ID).is_none());
        assert!(t.client_trace_context(Some(&invalid)).is_none());
    }
    let original = inbound();
    let parent = t.extract(Some(&original)).unwrap();
    assert_eq!(parent.trace_id(), 0x0af7651916cd43dd8448eb211c80319c);
    assert_eq!(parent.span_id(), 0xb7ad6b7169203331);
    assert_eq!(parent.flags(), 1);
    assert_eq!(parent.trace_state(), Some("vendor=one"));
    let child = t.client_trace_context(Some(&original)).unwrap();
    let parsed = SpanContext::try_from(&child)?;
    assert_eq!(parsed.trace_id(), parent.trace_id());
    assert_ne!(parsed.span_id(), parent.span_id());
    #[expect(deprecated, reason = "Python callers read spanID")]
    let legacy = &child.span_id;
    assert_eq!(legacy, &format!("{:016x}", parsed.span_id()));
    assert!(t.reconstruct(&original, "0000000000000000").is_none());
    for flags in ["00", "01"] {
        let source = TraceContext {
            trace_parent: format!("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-{flags}"),
            ..inbound()
        };
        let rebuilt = t.reconstruct(&source, ID).unwrap();
        assert_eq!(
            rebuilt.trace_parent,
            format!("00-0af7651916cd43dd8448eb211c80319c-{ID}-{flags}")
        );
        #[expect(deprecated, reason = "Python callers read spanID")]
        let legacy = &rebuilt.span_id;
        assert_eq!(legacy, ID);
        t.activity("inst", 1, "Say", Some(&rebuilt), || {
            let active = SpanContext::current().unwrap();
            assert_eq!(active.flags(), u8::from(flags == "01"));
            assert_eq!(active.trace_state(), Some("vendor=one"));
            Ok(())
        })?;
    }
    assert_eq!(out.lock().unwrap().len(), 1);
    assert!(orchestration_trace_context(None, Some(&parent)).is_none());
    for context in [None, Some(&parent)] {
        let saved = orchestration_trace_context(Some(1_704_067_200_000_000_000), context).unwrap();
        assert_eq!(
            saved.span_start_time,
            Some(Timestamp {
                seconds: 1_704_067_200,
                nanos: 0
            })
        );
        assert_eq!(
            saved.span_id.as_deref(),
            context.map(|_| "b7ad6b7169203331")
        );
    }
    Ok(())
}

#[test]
fn custom_spans_and_deferred_calls_keep_ids_times_and_errors() -> Result<()> {
    let (t, out) = capture();
    let mut options = SpanOptions::new("root");
    options.attributes.insert("key1".into(), "value1".into());
    options.attributes.insert("key2".into(), "value2".into());
    t.in_span(options, |span| {
        let wire = t.current_trace_context().unwrap();
        let current = SpanContext::try_from(&wire).unwrap();
        assert_eq!(&current, span.unwrap().context());
        assert_eq!(wire.trace_parent.len(), 55);
        #[expect(deprecated, reason = "Python callers read spanID")]
        let legacy = &wire.span_id;
        assert_eq!(legacy, &wire.trace_parent[36..52]);
    });
    let parent = SpanContext::try_from(&inbound())?;
    let mut opts = SpanOptions::new("child");
    opts.parent = Some(parent.clone());
    t.in_span(opts, |span| span.unwrap().fail("something went wrong"));
    let wire = t.reconstruct(&inbound(), ID).unwrap();
    let call = ClientSpan {
        target: RetryTarget::Activity,
        name: "SayHello",
        instance_id: "inst-1",
        task_id: 5,
        version: None,
        context: &wire,
        parent: Some(&parent),
        start_unix_nanos: Some(5_000_000_000),
        end_unix_nanos: Some(10_000_000_000),
        error: Some("task failed"),
    };
    t.record_client(&ClientSpan {
        context: &TraceContext::default(),
        ..call
    });
    t.record_client(&call);
    t.record_client(&ClientSpan {
        target: RetryTarget::SubOrchestration,
        name: "SubOrch",
        version: Some("2.0"),
        context: &t.client_trace_context(Some(&inbound())).unwrap(),
        error: None,
        ..call
    });
    let spans = out.lock().unwrap();
    assert_eq!(spans.len(), 4);
    assert_eq!(spans[0].name, "root");
    assert!(spans[0].parent.is_none());
    assert_eq!(spans[0].attributes["key1"], "value1");
    assert_eq!(spans[0].attributes["key2"], "value2");
    assert_eq!(spans[1].name, "child");
    assert_eq!(spans[1].context.trace_id(), parent.trace_id());
    assert_eq!(
        spans[1].status,
        SpanStatus::Error("something went wrong".into())
    );
    let activity = &spans[2];
    assert_eq!(activity.name, "activity:SayHello");
    assert_eq!(activity.kind, SpanKind::Client);
    assert_eq!(activity.context.trace_id(), parent.trace_id());
    assert_eq!(activity.context.span_id(), 0x00f067aa0ba902b7);
    assert_eq!(activity.parent.as_ref(), Some(&parent));
    assert_eq!(activity.attributes["durabletask.type"], "activity");
    assert_eq!(activity.attributes["durabletask.task.name"], "SayHello");
    assert_eq!(
        activity.attributes["durabletask.task.instance_id"],
        "inst-1"
    );
    assert_eq!(activity.attributes["durabletask.task.task_id"], "5");
    assert_eq!(activity.status, SpanStatus::Error("task failed".into()));
    assert_eq!(
        (activity.start_unix_nanos, activity.end_unix_nanos),
        (5_000_000_000, 10_000_000_000)
    );
    assert_eq!(spans[3].name, "orchestration:SubOrch@(2.0)");
    assert_eq!(spans[3].attributes["durabletask.task.version"], "2.0");
    Ok(())
}

#[test]
fn disabled_tracing_and_missing_parents_leave_calls_unlinked() -> Result<()> {
    let disabled = Tracer::disabled();
    let (t, out) = capture();
    let parent = SpanContext::try_from(&inbound())?;
    parent.scope(|| {
        assert!(disabled.current_trace_context().is_none());
        assert!(disabled.extract(Some(&inbound())).is_none());
        assert!(disabled.client_trace_context(Some(&inbound())).is_none());
        assert!(disabled.reconstruct(&inbound(), ID).is_none());
        disabled.in_span(SpanOptions::new("ignored"), |s| assert!(s.is_none()));
        assert!(
            disabled
                .start_orchestration("Flow", "inst", None, None)
                .is_none()
        );
        assert!(disabled.start_event("Go", "inst").is_none());
        disabled.record_event("Go", "inst", Some("other"), None);
        disabled.record_orchestration(&OrchestrationSpan::default());
        disabled.record_timer(&TimerSpan {
            orchestration: "Flow",
            instance_id: "inst",
            timer_id: 1,
            fire_at: Timestamp::default(),
            start_unix_nanos: None,
            parent: None,
        });
        disabled.record_client(&ClientSpan {
            target: RetryTarget::Activity,
            name: "Say",
            instance_id: "inst",
            task_id: 1,
            version: None,
            context: &inbound(),
            parent: None,
            start_unix_nanos: None,
            end_unix_nanos: None,
            error: None,
        });
    });
    for child in [false, true] {
        for (policy, source, expected) in [
            (&disabled, Some(inbound()), None),
            (&t, None, None),
            (&Tracer::propagate_only(), Some(inbound()), Some(PARENT)),
        ] {
            let first = policy.replay_turn(&Work::Call(child), request(source), Python)?;
            let wire = match first.actions[0].orchestrator_action_type.as_ref().unwrap() {
                Action::ScheduleTask(a) if !child => a.parent_trace_context.as_ref(),
                Action::CreateSubOrchestration(a) if child => a.parent_trace_context.as_ref(),
                _ => panic!("missing call"),
            };
            assert_eq!(wire.map(|w| w.trace_parent.as_str()), expected);
            assert!(
                first
                    .orchestration_trace_context
                    .and_then(|c| c.span_id)
                    .is_none()
            );
        }
    }
    assert!(out.lock().unwrap().is_empty());
    for id in ["a", "b"] {
        let mut req = request(None);
        req.instance_id = id.into();
        t.replay_turn(&Work::User(disabled.clone()), req, Python)?;
    }
    let spans = out.lock().unwrap();
    assert_eq!(spans.len(), 2);
    assert_ne!(spans[0].context.trace_id(), spans[1].context.trace_id());
    assert_eq!(spans[0].attributes["durabletask.task.instance_id"], "a");
    assert_eq!(spans[1].attributes["durabletask.task.instance_id"], "b");
    Ok(())
}

#[tokio::test]
async fn rpc_scope_uses_explicit_parent_and_preserves_transport_failure() -> Result<()> {
    let (tracer, out) = capture();
    let explicit = SpanContext::try_from(&inbound())?;
    let ambient = explicit.child();
    let mut request = CreateInstanceRequest {
        name: "Flow".into(),
        instance_id: "inst".into(),
        parent_trace_context: Some(inbound()),
        ..Default::default()
    };
    ambient
        .clone()
        .scope_async(async {
            let span = tracer.trace_request(&mut request);
            let result: Result<()> = Tracer::rpc(span, async {
                tokio::task::yield_now().await;
                assert_eq!(tracer.current_trace_context(), request.parent_trace_context);
                anyhow::bail!("scheduler unavailable")
            })
            .await;
            assert_eq!(result.unwrap_err().to_string(), "scheduler unavailable");
            assert_eq!(SpanContext::current(), Some(ambient));

            let result: Result<()> = Tracer::rpc(None, async { anyhow::bail!("offline") }).await;
            assert_eq!(result.unwrap_err().to_string(), "offline");
        })
        .await;
    let spans = out.lock().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].parent.as_ref(), Some(&explicit));
    assert_eq!(
        spans[0].status,
        SpanStatus::Error("scheduler unavailable".into())
    );
    Ok(())
}
