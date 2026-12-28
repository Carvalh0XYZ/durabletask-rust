//! Entity delivery and orchestration replay through SDK completion boundaries.
use anyhow::{Result, bail};
use durabletask::{
    delivery_tracing::{
        Decision, EntityTracer, Sampling, action_trace_context, missing_spans, set_span_error,
    },
    entity_dispatch::{EntityBatch, EntityRegistry},
    entity_worker::EntityWorker,
    tracing::{Span, SpanContext, SpanKind, SpanOptions, SpanStatus, Tracer},
    wire::{
        self, history_event::EventType as Event, operation_action::OperationActionType as Action,
        operation_result::ResultType as Outcome,
    },
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

fn request() -> wire::EntityRequest {
    wire::EntityRequest {
        instance_id: "@counter@key".into(),
        operation_requests: vec![
            wire::HistoryEvent {
                event_type: Some(Event::EntityOperationSignaled(
                    wire::EntityOperationSignaledEvent {
                        operation: "add".into(),
                        request_id: "01010101-0101-4010-8010-111111111111".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
            wire::HistoryEvent {
                event_type: Some(Event::EntityOperationCalled(
                    wire::EntityOperationCalledEvent {
                        parent_instance_id: Some("caller".into()),
                        operation: "get".into(),
                        request_id: "02020202-0202-4020-8020-222222222222".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<Span>>>);
impl Log {
    fn sink(&self) -> impl Fn(&Span) + Send + Sync + 'static {
        let log = self.clone();
        move |span| log.0.lock().unwrap().push(span.clone())
    }
    fn read(&self) -> Vec<Span> {
        self.0.lock().unwrap().clone()
    }
}

fn nanos(time: prost_types::Timestamp) -> u64 {
    u64::try_from(time.seconds).unwrap() * 1_000_000_000 + u64::try_from(time.nanos).unwrap()
}

#[tokio::test]
async fn scoped_actions_and_outcomes_follow_acknowledgement() -> Result<()> {
    for mode in ["sampled", "disabled", "unsampled", "rejected"] {
        let operations = Log::default();
        let app = Log::default();
        let tracer = Tracer::new(app.sink());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let handlers = seen.clone();
        let mut registry = EntityRegistry::default();
        registry.register("Counter", move |ctx| {
            let current = SpanContext::current();
            let child = current
                .as_ref()
                .and_then(|_| tracer.in_span(SpanOptions::new("app"), |_| SpanContext::current()));
            handlers.lock().unwrap().push((current, child));
            ctx.signal(&"@next@key".parse()?, "run", None, None)?;
            ctx.start_orchestration(wire::StartNewOrchestrationAction {
                name: "flow".into(),
                ..Default::default()
            })?;
            if !ctx.is_signal() {
                bail!("operation failed")
            }
            Ok(Some(3))
        })?;
        let mut worker = EntityWorker::new(registry)?;
        if mode != "disabled" {
            worker = worker.with_tracing(EntityTracer::new(operations.sink()).with_sampler(
                move |_, _| {
                    Sampling::new(if mode == "unsampled" {
                        Decision::Drop
                    } else {
                        Decision::Sample
                    })
                },
            ));
        }
        let (result, delivery) = worker.prepare_v2(request(), "lease", 65536).await?;
        assert!(SpanContext::current().is_none());
        assert!(operations.read().is_empty());
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert_eq!(result.actions.len(), 2);
        let Some(Action::SendSignal(signal)) = &result.actions[0].operation_action_type else {
            panic!()
        };
        let Some(Action::StartNewOrchestration(start)) = &result.actions[1].operation_action_type
        else {
            panic!()
        };
        let expected = seen[0].0.as_ref().map(wire::TraceContext::from);
        assert_eq!(signal.parent_trace_context, expected);
        assert_eq!(start.parent_trace_context, expected);
        let Some(Outcome::Success(success)) = &result.results[0].result_type else {
            panic!()
        };
        let Some(Outcome::Failure(failure)) = &result.results[1].result_type else {
            panic!()
        };
        let times = [
            success.start_time_utc,
            success.end_time_utc,
            failure.start_time_utc,
            failure.end_time_utc,
        ]
        .map(|t| nanos(t.unwrap()));
        let before_ack = operations.clone();
        let ack = delivery
            .submit(result, |body| async move {
                assert_eq!(body.completion_token, "lease");
                assert!(before_ack.read().is_empty());
                if mode == "rejected" {
                    bail!("completion rejected")
                }
                Ok(())
            })
            .await;
        assert_eq!(ack.is_err(), mode == "rejected");
        let spans = operations.read();
        if mode == "disabled" {
            assert!(seen.iter().all(|(root, _)| root.is_none()));
            assert!(spans.is_empty());
            continue;
        }
        let root = seen[0].0.as_ref().unwrap();
        assert_ne!(root.trace_id(), seen[1].0.as_ref().unwrap().trace_id());
        for (parent, child) in &seen {
            let parent = parent.as_ref().unwrap();
            assert_eq!(parent.is_sampled(), mode != "unsampled");
            assert_eq!(parent.trace_id(), child.as_ref().unwrap().trace_id());
        }
        if mode == "unsampled" {
            assert!(app.read().is_empty())
        } else {
            assert_eq!(app.read()[0].parent.as_ref(), Some(root))
        }
        if mode != "sampled" {
            assert!(spans.is_empty());
            continue;
        }
        assert_eq!(spans.len(), 2);
        let (signal, call) = (&spans[0], &spans[1]);
        assert_eq!(signal.kind, SpanKind::Consumer);
        assert_eq!(call.kind, SpanKind::Server);
        assert_eq!(signal.name, "entity:counter:add");
        assert_eq!(call.name, "entity:counter:get");
        for (index, span) in spans.iter().enumerate() {
            assert!(span.parent.is_none());
            assert_eq!(Some(&span.context), seen[index].0.as_ref());
            assert_eq!(
                span.attributes["durabletask.task.instance_id"],
                "@counter@key"
            );
            assert_eq!(span.attributes["durabletask.task.name"], "counter");
            assert_eq!(
                span.attributes["durabletask.entity.operation"],
                ["add", "get"][index]
            );
            assert_eq!(
                span.attributes["durabletask.task.operation"],
                ["signal_entity", "call_entity"][index]
            );
            assert_eq!(span.start_unix_nanos, times[2 * index]);
            assert_eq!(span.end_unix_nanos, times[2 * index + 1]);
        }
        assert_eq!(signal.status, SpanStatus::Unset);
        assert!(
            !signal
                .attributes
                .contains_key("durabletask.entity.error_message")
        );
        assert_eq!(call.status, SpanStatus::Error("operation failed".into()));
        assert_eq!(
            call.attributes["durabletask.entity.error_message"],
            "operation failed"
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_batch_and_incomplete_results_fail_each_operation() -> Result<()> {
    for malformed in [false, true] {
        let log = Log::default();
        let mut registry = EntityRegistry::default();
        registry.register_factory("counter", move |_| {
            Ok(EntityBatch::new(|_| Ok(Some(1))).with_close(move || {
                if malformed {
                    Ok(())
                } else {
                    bail!("batch failed")
                }
            }))
        })?;
        let worker = EntityWorker::new(registry)?.with_tracing(EntityTracer::new(log.sink()));
        let (mut result, delivery) = worker.prepare_v2(request(), "lease", 65536).await?;
        if malformed {
            for op in &mut result.results {
                op.result_type = None;
            }
        } else {
            assert!(result.failure_details.is_some());
        }
        delivery.submit(result, |_| async { Ok(()) }).await?;
        let spans = log.read();
        assert_eq!(spans.len(), 2);
        for span in spans {
            let SpanStatus::Error(message) = span.status else {
                panic!()
            };
            assert!(message.contains(if malformed {
                "without success or failure"
            } else {
                "batch failed"
            }));
            assert_eq!(span.attributes["durabletask.entity.error_message"], message);
        }
    }
    Ok(())
}

#[tokio::test]
async fn sampling_is_reserved_once_per_handler() -> Result<()> {
    use Decision::{Drop, RecordOnly, Sample};
    for (first, next) in [
        (Sample, Drop),
        (Sample, Sample),
        (RecordOnly, Sample),
        (Drop, Sample),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let recorded = Log::default();
        let exported = Log::default();
        let app = Log::default();
        let child = Tracer::new(app.sink());
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let seen = contexts.clone();
        let mut registry = EntityRegistry::default();
        registry.register("counter", move |_| {
            seen.lock().unwrap().push(SpanContext::current().unwrap());
            child.in_span(SpanOptions::new("entity-app"), |_| ());
            Ok(Some(1))
        })?;
        let tracer = EntityTracer::new(exported.sink())
            .with_processor(recorded.sink())
            .with_sampler(move |name, _| {
                let i = count.fetch_add(1, Ordering::SeqCst);
                let op = if i >= 2 {
                    "subsequent"
                } else {
                    name.rsplit(':').next().unwrap()
                };
                let mut sample = Sampling::new(if i == 0 { first } else { next });
                sample.state = Some(format!("vendor={op}"));
                sample.attributes.insert("test.sampling".into(), op.into());
                sample
            });
        let worker = EntityWorker::new(registry)?.with_tracing(tracer);
        let (result, delivery) = worker.prepare_v2(request(), "lease", 65536).await?;
        assert!(recorded.read().is_empty());
        delivery.submit(result, |_| async { Ok(()) }).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let roots = contexts.lock().unwrap();
        assert_eq!(roots.len(), 2);
        for (i, (op, decision)) in [("add", first), ("get", next)].into_iter().enumerate() {
            let root = &roots[i];
            assert_eq!(root.is_sampled(), decision == Sample);
            assert_eq!(root.trace_state(), Some(format!("vendor={op}").as_str()));
            let records = recorded
                .read()
                .into_iter()
                .filter(|s| s.context == *root)
                .collect::<Vec<_>>();
            assert_eq!(records.len(), usize::from(decision != Drop));
            if let Some(span) = records.first() {
                assert_eq!(span.name, format!("entity:counter:{op}"));
                assert_eq!(span.attributes["test.sampling"], op);
            }
            assert_eq!(
                exported
                    .read()
                    .iter()
                    .filter(|s| s.context == *root)
                    .count(),
                usize::from(decision == Sample)
            );
            let children = app
                .read()
                .into_iter()
                .filter(|s| s.parent.as_ref() == Some(root))
                .collect::<Vec<_>>();
            assert_eq!(children.len(), usize::from(decision == Sample));
            if let Some(child) = children.first() {
                assert_eq!(child.context.trace_state(), root.trace_state());
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn processor_starts_fresh_roots_and_children() -> Result<()> {
    let log = Log::default();
    let nested = Log::default();
    let tracer = Tracer::new(nested.sink());
    let entity = EntityTracer::new(log.sink()).with_processor(move |span: &Span| {
        tracer.in_span(SpanOptions::new("processor-root"), |_| ());
        span.context
            .scope(|| tracer.in_span(SpanOptions::new("processor-child"), |_| ()));
    });
    let mut registry = EntityRegistry::default();
    registry.register("counter", |_| Ok(Some(1)))?;
    let worker = EntityWorker::new(registry)?.with_tracing(entity);
    let (result, delivery) = worker.prepare_v2(request(), "lease", 65536).await?;
    delivery.submit(result, |_| async { Ok(()) }).await?;
    let nested = nested.read();
    assert_eq!(nested.len(), 4);
    for (i, span) in log.read().iter().enumerate() {
        let root = &nested[2 * i];
        let child = &nested[2 * i + 1];
        assert_ne!(root.context.trace_id(), span.context.trace_id());
        assert_ne!(root.context.span_id(), span.context.span_id());
        assert_eq!(child.parent.as_ref(), Some(&span.context));
        assert_eq!(child.context.trace_id(), span.context.trace_id());
        assert_ne!(child.context.span_id(), span.context.span_id());
    }
    Ok(())
}

#[test]
fn collector_matches_one_trace_and_role() -> Result<()> {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"ABC","name":"schedule"},{"traceId":"abc","name":"activity:A","kind":3}]}]}]}
    {"spans":[{"trace_id":"abc","name":"activity:B","kind":"SPAN_KIND_SERVER"},{"traceID":"stale","name":"target"}]}"#;
    let required = [
        ("schedule", None),
        ("activity:A", Some(SpanKind::Client)),
        ("activity:B", Some(SpanKind::Server)),
    ];
    assert!(missing_spans(body, "abc", &required)?.is_empty());
    assert_eq!(missing_spans(body, "other", &required)?.len(), 3);
    assert_eq!(
        missing_spans(
            body,
            "abc",
            &[("target", None), ("activity:A", Some(SpanKind::Server))]
        )?,
        ["target", "activity:A (server)"]
    );
    assert!(missing_spans(&format!("{body}{{"), "abc", &required).is_err());
    Ok(())
}

#[test]
fn schedule_validation_and_optional_activity_errors() -> Result<()> {
    let mut parent = wire::TraceContext {
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
        trace_state: Some("vendor=value".into()),
        ..Default::default()
    };
    let first = action_trace_context(Some(&parent))?.unwrap();
    let second = action_trace_context(Some(&parent))?.unwrap();
    assert_ne!(first.trace_parent, parent.trace_parent);
    assert_ne!(first.trace_parent, second.trace_parent);
    assert!(
        first
            .trace_parent
            .starts_with("00-0123456789abcdef0123456789abcdef-")
    );
    assert_eq!(first.trace_state, parent.trace_state);
    for bad in [
        "invalid",
        "00-00000000000000000000000000000000-0123456789abcdef-01",
    ] {
        parent.trace_parent = bad.into();
        assert!(action_trace_context(Some(&parent)).is_err());
    }
    assert!(action_trace_context(None)?.is_none());
    let log = Log::default();
    for tracer in [
        Tracer::disabled(),
        Tracer::propagate_only(),
        Tracer::new(log.sink()),
    ] {
        let result: Result<()> = tracer.in_span(SpanOptions::new("handler"), |span| {
            set_span_error(span, "handler failed");
            bail!("original")
        });
        assert_eq!(result.unwrap_err().to_string(), "original");
    }
    assert_eq!(log.read().len(), 1);
    assert_eq!(
        log.read()[0].status,
        SpanStatus::Error("handler failed".into())
    );
    Ok(())
}

#[test]
fn invariant_entity_name_preserves_dotted_capital_i() {
    let mut bytes = [0; 4];
    for c in char::MIN..=char::MAX {
        let input = c.encode_utf8(&mut bytes);
        let got = durabletask::lower_invariant(input);
        if c == 'İ' {
            assert_eq!(got, "İ")
        } else {
            assert!(got.chars().eq(c.to_lowercase()), "U+{:04X}", u32::from(c))
        }
    }
}

// Real protocol replay. Each subsequent request carries only the previous
// accepted action envelopes, saved context and newly delivered records.
mod orchestration {
    use super::*;
    use durabletask::{
        Context, EntityId, Workflow,
        activity_context::ActivityCall,
        entity_locks::EntityLocks,
        executor_turns::Activities,
        go_tracing::GoTracer,
        wire::{
            orchestrator_action::OrchestratorActionType as Op,
            send_entity_message_action::EntityMessageType as Msg,
        },
    };
    use serde_json::{Value, json};
    use std::time::Duration;

    fn at(seconds: i64) -> prost_types::Timestamp {
        prost_types::Timestamp { seconds, nanos: 0 }
    }
    fn record(id: i32, time: i64, event: Event) -> wire::HistoryEvent {
        wire::HistoryEvent {
            event_id: id,
            timestamp: Some(at(time)),
            event_type: Some(event),
        }
    }
    fn tick() -> wire::HistoryEvent {
        record(-1, 100, Event::OrchestratorStarted(Default::default()))
    }
    fn raised(name: &str) -> wire::HistoryEvent {
        record(
            -1,
            110,
            Event::EventRaised(wire::EventRaisedEvent {
                name: name.into(),
                input: None,
            }),
        )
    }
    fn initial(sampled: bool) -> wire::OrchestratorRequest {
        wire::OrchestratorRequest {
            instance_id: "caller".into(),
            entity_parameters: Some(wire::OrchestratorEntityParameters {
                entity_message_reorder_window: Some(Default::default()),
            }),
            new_events: vec![
                tick(),
                record(
                    -1,
                    100,
                    Event::ExecutionStarted(wire::ExecutionStartedEvent {
                        name: "Work".into(),
                        orchestration_instance: Some(wire::OrchestrationInstance {
                            instance_id: "caller".into(),
                            execution_id: Some("exec".into()),
                        }),
                        parent_trace_context: Some(wire::TraceContext {
                            trace_parent: format!(
                                "00-0123456789abcdef0123456789abcdef-0123456789abcdef-0{}",
                                u8::from(sampled)
                            ),
                            trace_state: Some("vendor=value".into()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                ),
            ],
            ..Default::default()
        }
    }
    fn ack(action: &wire::OrchestratorAction) -> wire::HistoryEvent {
        let event = match action.orchestrator_action_type.as_ref().unwrap() {
            Op::SendEntityMessage(m) => match m.entity_message_type.as_ref().unwrap() {
                Msg::EntityOperationSignaled(s) => Event::EntityOperationSignaled(s.clone()),
                Msg::EntityOperationCalled(c) => Event::EntityOperationCalled(c.clone()),
                _ => panic!("unexpected lock operation"),
            },
            Op::SendEvent(s) => Event::EventSent(wire::EventSentEvent {
                instance_id: s.instance.as_ref().unwrap().instance_id.clone(),
                name: s.name.clone(),
                input: s.data.clone(),
            }),
            Op::ScheduleTask(t) => Event::TaskScheduled(wire::TaskScheduledEvent {
                name: t.name.clone(),
                version: t.version.clone(),
                input: t.input.clone(),
                parent_trace_context: t.parent_trace_context.clone(),
                ..Default::default()
            }),
            Op::CreateTimer(t) => {
                Event::TimerCreated(wire::TimerCreatedEvent { fire_at: t.fire_at })
            }
            _ => panic!("unexpected terminal response"),
        };
        record(action.id, 101, event)
    }
    fn advance(
        req: &mut wire::OrchestratorRequest,
        resp: &wire::OrchestratorResponse,
        events: Vec<wire::HistoryEvent>,
    ) {
        req.orchestration_trace_context = resp.orchestration_trace_context.clone();
        req.past_events.append(&mut req.new_events);
        req.past_events.extend(resp.actions.iter().map(ack));
        req.new_events.push(tick());
        req.new_events.extend(events);
    }
    struct Flow<F>(F);
    impl<F: Fn(&mut Context<'_>) -> Result<Value>> Workflow for Flow<F> {
        const NAME: &'static str = "Work";
        const VERSION: &'static str = "";
        const ACTIVITIES: &'static [&'static str] = &["Work"];
        fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
            (self.0)(ctx)
        }
        fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
            unreachable!()
        }
    }
    fn completed(id: i32, time: i64) -> wire::HistoryEvent {
        record(
            -1,
            time,
            Event::TaskCompleted(wire::TaskCompletedEvent {
                task_scheduled_id: id,
                result: Some(id.to_string()),
            }),
        )
    }
    fn assert_done(response: &wire::OrchestratorResponse) {
        let Some(Op::CompleteOrchestration(end)) =
            &response.actions.last().unwrap().orchestrator_action_type
        else {
            panic!()
        };
        assert_eq!(
            end.orchestration_status,
            wire::OrchestrationStatus::Completed as i32,
            "{:?}",
            end.failure_details
        );
    }
    fn worker(log: &Log) -> GoTracer {
        GoTracer::new(log.sink())
    }
    fn dispatch(
        w: &GoTracer,
        flow: &impl Workflow,
        req: &wire::OrchestratorRequest,
        budget: usize,
    ) -> Result<wire::OrchestratorResponse> {
        Ok(
            w.prepare_budgeted(flow, req.clone(), "lease".into(), 65536, budget)?
                .accepted(),
        )
    }
    fn target() -> Result<EntityId> {
        EntityId::new("CoUnTeR", "Key")
    }

    #[test]
    fn scheduled_signal_and_call_use_recorded_outcomes() -> Result<()> {
        for mode in ["enabled", "disabled", "unsampled", "failed-call"] {
            let mut req = initial(mode != "unsampled");
            let log = Log::default();
            let w = if mode == "disabled" {
                GoTracer::default()
            } else {
                worker(&log)
            };
            let locks = EntityLocks::new(&req)?;
            let flow = Flow(|ctx: &mut Context<'_>| {
                ctx.go_signal_entity_at(&locks, &target()?, "add", None, Some(at(3600)))?;
                if let Err(error) = ctx.call_entity(&target()?, "get", None)
                    && error.to_string() != "entity failed"
                {
                    return Err(error);
                }
                ctx.wait_event("finish")
            });
            let pending = w.prepare(&flow, req.clone(), "lease".into(), 65536)?;
            assert!(log.read().is_empty());
            let response = pending.accepted();
            assert_eq!(response.actions.len(), 2);
            let Some(Event::EntityOperationCalled(call)) = ack(&response.actions[1]).event_type
            else {
                panic!()
            };
            let emit = matches!(mode, "enabled" | "failed-call");
            assert_eq!(log.read().len(), usize::from(emit));
            advance(&mut req, &response, vec![]);
            let waiting = dispatch(&w, &flow, &req, 0)?;
            assert!(waiting.actions.is_empty());
            assert_eq!(log.read().len(), usize::from(emit));
            let outcome = if mode == "failed-call" {
                Event::EntityOperationFailed(wire::EntityOperationFailedEvent {
                    request_id: call.request_id,
                    failure_details: Some(wire::TaskFailureDetails {
                        error_message: "entity failed".into(),
                        ..Default::default()
                    }),
                })
            } else {
                Event::EntityOperationCompleted(wire::EntityOperationCompletedEvent {
                    request_id: call.request_id,
                    output: Some("42".into()),
                })
            };
            advance(&mut req, &waiting, vec![record(-1, 127, outcome)]);
            let next = dispatch(&w, &flow, &req, 0)?;
            assert!(next.actions.is_empty());
            advance(&mut req, &next, vec![]);
            assert!(dispatch(&w, &flow, &req, 0)?.actions.is_empty());
            let spans = log.read();
            assert_eq!(spans.len(), if emit { 2 } else { 0 });
            if !emit {
                continue;
            }
            let (signal, call) = (&spans[0], &spans[1]);
            assert_eq!(signal.kind, SpanKind::Producer);
            assert_eq!(
                signal.attributes["durabletask.task.scheduled_time"],
                "1970-01-01T01:00:00Z"
            );
            assert_eq!(call.kind, SpanKind::Client);
            assert_eq!(call.start_unix_nanos, 101_000_000_000);
            assert_eq!(call.end_unix_nanos, 127_000_000_000);
            assert_eq!(
                call.status,
                if mode == "failed-call" {
                    SpanStatus::Error("entity failed".into())
                } else {
                    SpanStatus::Unset
                }
            );
            for (i, span) in spans.iter().enumerate() {
                let op = ["add", "get"][i];
                assert_eq!(span.name, format!("entity:counter:{op}"));
                assert_eq!(
                    span.attributes["durabletask.task.operation"],
                    ["signal_entity", "call_entity"][i]
                );
                assert_eq!(span.attributes["durabletask.entity.operation"], op);
                assert_eq!(
                    span.attributes["durabletask.task.task_id"],
                    response.actions[i].id.to_string()
                );
                assert_eq!(
                    span.attributes["durabletask.event.target_instance_id"],
                    "@counter@Key"
                );
                assert_eq!(span.context.trace_id(), 0x0123456789abcdef0123456789abcdef);
                assert_eq!(span.context.trace_state(), Some("vendor=value"));
                assert_eq!(
                    Some(format!("{:016x}", span.parent.as_ref().unwrap().span_id())),
                    response
                        .orchestration_trace_context
                        .as_ref()
                        .unwrap()
                        .span_id
                );
            }
        }
        Ok(())
    }

    #[test]
    fn same_turn_and_deferred_confirmations_preserve_one_producer() -> Result<()> {
        for entity in [true, false] {
            for mode in ["same", "new-deferred", "old-deferred", "accepted"] {
                let mut req = initial(true);
                let locks = EntityLocks::new(&req)?;
                let flow = Flow(|ctx: &mut Context<'_>| {
                    if entity {
                        ctx.go_signal_entity(&locks, &target()?, "add", None)?
                    } else {
                        ctx.go_send_event("receiver", "approval", &"approved")?
                    }
                    ctx.wait_event("finish")
                });
                let log = Log::default();
                let w = worker(&log);
                let preview = w.prepare(&flow, req.clone(), "probe".into(), 65536)?;
                let confirmation = ack(&preview.response().actions[0]);
                drop(preview);
                assert!(log.read().is_empty());
                if mode == "same" || mode == "new-deferred" {
                    req.new_events.push(confirmation.clone());
                }
                let first = dispatch(&w, &flow, &req, usize::from(mode == "new-deferred"))?;
                assert_eq!(first.actions.len(), usize::from(mode != "same"));
                if mode == "new-deferred" {
                    assert_eq!(first.num_events_processed, Some(1));
                    req.new_events.pop();
                }
                let span = log.read();
                assert_eq!(span.len(), 1);
                let span = &span[0];
                assert_eq!(span.kind, SpanKind::Producer);
                assert_eq!(
                    span.name,
                    if entity {
                        "entity:counter:add"
                    } else {
                        "orchestration_event:approval"
                    }
                );
                assert_eq!(
                    span.attributes["durabletask.event.target_instance_id"],
                    if entity { "@counter@Key" } else { "receiver" }
                );
                assert_eq!(span.start_unix_nanos, span.end_unix_nanos);
                assert_eq!(span.context.trace_state(), Some("vendor=value"));
                assert_eq!(
                    Some(format!("{:016x}", span.parent.as_ref().unwrap().span_id())),
                    first.orchestration_trace_context.as_ref().unwrap().span_id
                );
                if !entity && mode == "accepted" {
                    let Some(Op::SendEvent(send)) = &first.actions[0].orchestrator_action_type
                    else {
                        panic!()
                    };
                    assert_eq!(send.data.as_deref(), Some("\"approved\""));
                    assert_eq!(span.attributes["durabletask.type"], "event");
                    assert_eq!(span.attributes["durabletask.task.name"], "approval");
                    assert_eq!(span.attributes["durabletask.task.instance_id"], "caller");
                    assert_eq!(span.attributes["durabletask.task.execution_id"], "exec");
                    assert!(!span.attributes.contains_key("durabletask.task.task_id"));
                    assert!(!span.attributes.contains_key("durabletask.task.version"));
                }
                req.orchestration_trace_context = first.orchestration_trace_context;
                req.past_events.append(&mut req.new_events);
                if mode == "old-deferred" {
                    req.new_events = vec![tick(), raised("other"), confirmation.clone()];
                    let partial = dispatch(&w, &flow, &req, 1)?;
                    assert_eq!(partial.num_events_processed, Some(1));
                    assert_eq!(partial.actions, first.actions);
                    assert_eq!(log.read().len(), 1);
                    req.new_events.pop();
                    req.past_events.append(&mut req.new_events);
                }
                req.new_events = vec![tick()];
                if mode != "same" {
                    req.new_events.push(confirmation);
                }
                let waiting = dispatch(&w, &flow, &req, 1)?;
                assert!(waiting.actions.is_empty());
                advance(&mut req, &waiting, vec![raised("finish")]);
                assert_done(&dispatch(&w, &flow, &req, 1)?);
                assert_eq!(
                    log.read()
                        .iter()
                        .filter(|s| s.kind == SpanKind::Producer)
                        .count(),
                    1
                );
            }
        }
        Ok(())
    }

    #[test]
    fn held_receipts_only_export_on_release() -> Result<()> {
        for mode in ["buffered", "suspended", "event-budget", "entity"] {
            let mut req = initial(true);
            let locks = EntityLocks::new(&req)?;
            let flow = Flow(|ctx: &mut Context<'_>| {
                if mode == "buffered" {
                    ctx.wait_event("ready")?;
                }
                for _ in 0..if mode == "entity" { 1 } else { 2 } {
                    ctx.wait_event("next")?;
                    if mode == "entity" {
                        ctx.go_signal_entity(&locks, &target()?, "add", None)?
                    } else {
                        ctx.go_send_event("receiver", "forwarded", &Value::Null)?
                    }
                }
                ctx.wait_event("finish")
            });
            let log = Log::default();
            let w = worker(&log);
            let first = dispatch(&w, &flow, &req, 1)?;
            let suspended = matches!(mode, "suspended" | "entity");
            let mut arrivals = vec![raised("next")];
            if mode != "entity" {
                arrivals.push(raised("next"));
            }
            if suspended {
                advance(
                    &mut req,
                    &first,
                    vec![record(
                        -1,
                        105,
                        Event::ExecutionSuspended(Default::default()),
                    )],
                );
                let paused = dispatch(&w, &flow, &req, 1)?;
                advance(&mut req, &paused, arrivals);
            } else {
                advance(&mut req, &first, arrivals);
            }
            let mut output = dispatch(&w, &flow, &req, 1)?;
            assert_eq!(log.read().len(), usize::from(mode == "event-budget"));
            if mode != "entity" {
                assert_eq!(output.num_events_processed, Some(1));
                let second = req.new_events.pop().unwrap();
                advance(&mut req, &output, vec![second]);
                output = dispatch(&w, &flow, &req, 1)?;
            }
            if mode != "event-budget" {
                assert!(log.read().is_empty());
                let release = if suspended {
                    record(-1, 130, Event::ExecutionResumed(Default::default()))
                } else {
                    raised("ready")
                };
                advance(&mut req, &output, vec![release]);
                output = dispatch(&w, &flow, &req, 1)?;
            }
            let count = if mode == "entity" { 1 } else { 2 };
            assert_eq!(log.read().len(), count);
            assert!(log.read().iter().all(|s| s.name
                == if mode == "entity" {
                    "entity:counter:add"
                } else {
                    "orchestration_event:forwarded"
                }));
            advance(&mut req, &output, vec![raised("finish")]);
            assert_done(&dispatch(&w, &flow, &req, 1)?);
            assert_eq!(
                log.read()
                    .iter()
                    .filter(|s| s.kind == SpanKind::Producer)
                    .count(),
                count
            );
        }
        Ok(())
    }

    #[test]
    fn timer_and_fanout_keep_one_parent_across_admitted_prefixes() -> Result<()> {
        let flow = Flow(|ctx: &mut Context<'_>| {
            ctx.timer(Duration::from_secs(2))?;
            let mut calls = Activities::new();
            let tasks = (0..3)
                .map(|i| calls.schedule("Work", json!(i), None))
                .collect::<Vec<_>>();
            let join = calls.when_all(&tasks)?;
            calls.wait(ctx, &join)
        });
        let log = Log::default();
        let w = worker(&log);
        let run = |req: &wire::OrchestratorRequest, budget| {
            w.prepare_budgeted_with(req.clone(), "lease".into(), 65536, budget, |req| {
                durabletask::PythonExecutor::default().execute(&flow, req)
            })
        };
        let mut req = initial(true);
        let first = run(&req, 0)?.accepted();
        assert!(log.read().is_empty());
        let saved = first.orchestration_trace_context.clone().unwrap();
        let Some(Op::CreateTimer(timer)) = &first.actions[0].orchestrator_action_type else {
            panic!()
        };
        advance(
            &mut req,
            &first,
            vec![record(
                -1,
                103,
                Event::TimerFired(wire::TimerFiredEvent {
                    timer_id: first.actions[0].id,
                    fire_at: timer.fire_at,
                }),
            )],
        );
        let fan = run(&req, 0)?.accepted();
        assert_eq!(fan.orchestration_trace_context.as_ref(), Some(&saved));
        assert_eq!(fan.actions.len(), 3);
        assert_eq!(log.read().len(), 1);
        assert_eq!(log.read()[0].kind, SpanKind::Internal);
        assert_eq!(
            Some(format!(
                "{:016x}",
                log.read()[0].parent.as_ref().unwrap().span_id()
            )),
            saved.span_id
        );
        let completions = fan
            .actions
            .iter()
            .enumerate()
            .map(|(i, a)| completed(a.id, 120 + i as i64))
            .collect();
        advance(&mut req, &fan, completions);
        let partial = run(&req, 1)?.accepted();
        assert_eq!(partial.num_events_processed, Some(1));
        assert_eq!(log.read().len(), 2);
        assert_eq!(log.read()[1].end_unix_nanos, 120_000_000_000);
        let tail = req.new_events.split_off(2);
        advance(&mut req, &partial, tail);
        let pending = run(&req, 0)?;
        assert_eq!(log.read().len(), 2);
        assert_done(&pending.accepted());
        let spans = log.read();
        assert_eq!(spans.len(), 5);
        let server = spans.iter().find(|s| s.kind == SpanKind::Server).unwrap();
        assert_eq!(server.name, "orchestration:Work");
        assert_eq!(
            Some(format!("{:016x}", server.context.span_id())),
            saved.span_id
        );
        assert_eq!(
            server.start_unix_nanos,
            nanos(saved.span_start_time.unwrap())
        );
        for (i, span) in spans
            .iter()
            .filter(|s| s.kind == SpanKind::Client)
            .enumerate()
        {
            assert_eq!(span.parent.as_ref(), Some(&server.context));
            assert_eq!(span.start_unix_nanos, 101_000_000_000);
            assert_eq!(span.end_unix_nanos, (120 + i as u64) * 1_000_000_000);
            let Some(Op::ScheduleTask(task)) = &fan.actions[i].orchestrator_action_type else {
                panic!()
            };
            assert_eq!(
                Some(wire::TraceContext::from(&span.context)),
                task.parent_trace_context
            );
        }
        Ok(())
    }

    #[test]
    fn custom_sampler_keeps_a_root_activity_round_trip() -> Result<()> {
        let mut req = initial(true);
        let Some(Event::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
            panic!()
        };
        start.parent_trace_context = None;
        let log = Log::default();
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let sampled = decisions.clone();
        let w = worker(&log).with_root_sampler(move |id| {
            sampled.lock().unwrap().push(id);
            true
        });
        let flow =
            Flow(|ctx: &mut Context<'_>| ctx.call_activity("Work", &ActivityCall::default(), None));
        let first = dispatch(&w, &flow, &req, 0)?;
        let Some(Op::ScheduleTask(task)) = &first.actions[0].orchestrator_action_type else {
            panic!()
        };
        let scheduled = SpanContext::try_from(task.parent_trace_context.as_ref().unwrap())?;
        assert!(scheduled.is_sampled());
        assert_eq!(
            decisions.lock().unwrap().as_slice(),
            &[scheduled.trace_id()]
        );
        advance(&mut req, &first, vec![completed(first.actions[0].id, 129)]);
        assert_done(&dispatch(&w, &flow, &req, 0)?);
        let spans = log.read();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].name, "activity:Work");
        assert_eq!(spans[0].context, scheduled);
        assert_eq!(spans[0].parent.as_ref(), Some(&spans[1].context));
        assert_eq!(spans[1].name, "orchestration:Work");
        assert!(spans[1].parent.is_none());
        Ok(())
    }

    struct Parent {
        seen: Mutex<Vec<SpanContext>>,
        app: Tracer,
    }
    impl Workflow for Parent {
        const NAME: &'static str = "Work";
        const VERSION: &'static str = "";
        const ACTIVITIES: &'static [&'static str] = &["Hello"];
        fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
            use durabletask::retry_policy::{RetryOptions, RetryPolicy};
            self.seen
                .lock()
                .unwrap()
                .push(SpanContext::current().unwrap());
            let mut call = ActivityCall::default();
            call.input = Some(json!("world").to_string());
            let greeting = ctx.call_activity("Hello", &call, None)?;
            ctx.timer(Duration::from_millis(1))?;
            let retry = RetryOptions::sub_orchestration(&RetryPolicy {
                max_attempts: 1,
                initial_retry_interval_ns: 1,
                ..Default::default()
            })?;
            ctx.call_with_retry("Child", None, &retry)?;
            Ok(greeting)
        }
        fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
            anyhow::ensure!(
                name == "Hello" && input == json!("world"),
                "unexpected invocation"
            );
            self.app
                .in_span(SpanOptions::new("app-work"), |_| Ok(json!("hello")))
        }
    }

    #[tokio::test]
    async fn fresh_workers_reconstruct_activity_timer_child_and_server() -> Result<()> {
        let app = Log::default();
        let parent = Parent {
            seen: Mutex::new(Vec::new()),
            app: Tracer::new(app.sink()),
        };
        let mut req = initial(true);
        let log = Log::default();
        let first = dispatch(&worker(&log), &parent, &req, 0)?;
        assert!(log.read().is_empty());
        let saved = first.orchestration_trace_context.clone().unwrap();
        let Some(Op::ScheduleTask(task)) = &first.actions[0].orchestrator_action_type else {
            panic!()
        };
        let scheduled = SpanContext::try_from(task.parent_trace_context.as_ref().unwrap())?;
        let request = wire::ActivityRequest {
            name: task.name.clone(),
            task_id: first.actions[0].id,
            input: task.input.clone(),
            parent_trace_context: task.parent_trace_context.clone(),
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: "caller".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut output = None;
        let activity = worker(&log).with_activity_id_generator(|_| 0x0100000000000000);
        assert!(
            activity
                .activity(
                    &parent,
                    &Default::default(),
                    request,
                    "act".into(),
                    async |reply| {
                        assert!(reply.failure_details.is_none());
                        output = reply.result;
                        Ok(())
                    }
                )
                .await?
        );
        assert_eq!(output.as_deref(), Some("\"hello\""));
        let server = log.read().pop().unwrap();
        assert_eq!(server.name, "activity:Hello");
        assert_eq!(server.kind, SpanKind::Server);
        assert_eq!(server.instrumentation_scope, "Microsoft.DurableTask");
        assert_eq!(server.context.span_id(), 0x0100000000000000);
        assert_eq!(server.context.trace_id(), scheduled.trace_id());
        assert_eq!(server.parent.as_ref(), Some(&scheduled));
        assert_eq!(
            server.attributes["durabletask.task.task_id"],
            first.actions[0].id.to_string()
        );
        assert_eq!(app.read().len(), 1);
        assert_eq!(app.read()[0].parent.as_ref(), Some(&server.context));
        assert_ne!(app.read()[0].context.span_id(), scheduled.span_id());
        advance(
            &mut req,
            &first,
            vec![record(
                -1,
                113,
                Event::TaskCompleted(wire::TaskCompletedEvent {
                    task_scheduled_id: first.actions[0].id,
                    result: output,
                }),
            )],
        );
        let second = dispatch(&worker(&log), &parent, &req, 0)?;
        assert_eq!(second.orchestration_trace_context.as_ref(), Some(&saved));
        assert_eq!(log.read().len(), 2);
        let client = &log.read()[1];
        assert_eq!(client.kind, SpanKind::Client);
        assert_eq!(client.name, "activity:Hello");
        assert_eq!(client.context, scheduled);
        assert_eq!(client.attributes["durabletask.task.name"], "Hello");
        assert_eq!(client.attributes["durabletask.task.instance_id"], "caller");
        assert_eq!(
            client.attributes["durabletask.task.task_id"],
            first.actions[0].id.to_string()
        );
        assert_eq!(client.end_unix_nanos, 113_000_000_000);
        let Some(Op::CreateTimer(timer)) = &second.actions[0].orchestrator_action_type else {
            panic!()
        };
        advance(
            &mut req,
            &second,
            vec![record(
                -1,
                120,
                Event::TimerFired(wire::TimerFiredEvent {
                    timer_id: second.actions[0].id,
                    fire_at: timer.fire_at,
                }),
            )],
        );
        let third = dispatch(&worker(&log), &parent, &req, 0)?;
        assert_eq!(third.orchestration_trace_context.as_ref(), Some(&saved));
        assert_eq!(log.read().len(), 3);
        let deadline = &log.read()[2];
        assert_eq!(deadline.kind, SpanKind::Internal);
        assert_eq!(deadline.name, "orchestration:Work:timer");
        assert!(!deadline.attributes["durabletask.fire_at"].is_empty());
        let Some(Op::CreateSubOrchestration(child)) = &third.actions[0].orchestrator_action_type
        else {
            panic!()
        };
        let child_id = third.actions[0].id;
        let expected = SpanContext::try_from(child.parent_trace_context.as_ref().unwrap())?;
        req.orchestration_trace_context = third.orchestration_trace_context.clone();
        req.past_events.append(&mut req.new_events);
        req.past_events.push(record(
            child_id,
            121,
            Event::SubOrchestrationInstanceCreated(wire::SubOrchestrationInstanceCreatedEvent {
                instance_id: child.instance_id.clone(),
                name: child.name.clone(),
                version: child.version.clone(),
                input: child.input.clone(),
                parent_trace_context: child.parent_trace_context.clone(),
                ..Default::default()
            }),
        ));
        req.new_events = vec![
            tick(),
            record(
                -1,
                140,
                Event::SubOrchestrationInstanceCompleted(
                    wire::SubOrchestrationInstanceCompletedEvent {
                        task_scheduled_id: child_id,
                        result: None,
                    },
                ),
            ),
        ];
        let final_turn = dispatch(&worker(&log), &parent, &req, 0)?;
        assert_done(&final_turn);
        let spans = log.read();
        assert_eq!(spans.len(), 5);
        let (child, root) = (&spans[3], &spans[4]);
        assert_eq!(child.kind, SpanKind::Client);
        assert_eq!(child.name, "orchestration:Child");
        assert_eq!(child.context, expected);
        assert_eq!(child.attributes["durabletask.task.instance_id"], "caller");
        assert_eq!(
            child.attributes["durabletask.task.task_id"],
            child_id.to_string()
        );
        assert_eq!(root.kind, SpanKind::Server);
        assert_eq!(root.name, "orchestration:Work");
        assert_eq!(root.status, SpanStatus::Unset);
        assert_eq!(root.attributes["durabletask.task.status"], "Completed");
        assert_eq!(root.context.trace_state(), Some("vendor=value"));
        assert_eq!(root.context.trace_id(), 0x0123456789abcdef0123456789abcdef);
        assert_eq!(root.parent.as_ref().unwrap().span_id(), 0x0123456789abcdef);
        assert_eq!(
            Some(format!("{:016x}", root.context.span_id())),
            saved.span_id
        );
        assert_eq!(root.start_unix_nanos, nanos(saved.span_start_time.unwrap()));
        for span in [client, deadline, child] {
            assert_eq!(span.parent.as_ref(), Some(&root.context));
        }
        let seen = parent.seen.lock().unwrap();
        assert_eq!(seen.len(), 4);
        assert!(
            seen.iter()
                .all(|c| c.is_remote() && c.span_id() == root.context.span_id())
        );
        Ok(())
    }

    #[test]
    fn reconstruction_preserves_sampling_and_isolates_processor_ids() -> Result<()> {
        for parented in [false, true] {
            for decision in [Decision::Sample, Decision::RecordOnly, Decision::Drop] {
                let mut req = initial(true);
                if !parented {
                    let Some(Event::ExecutionStarted(s)) = &mut req.new_events[1].event_type else {
                        panic!()
                    };
                    s.parent_trace_context = None;
                }
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = calls.clone();
                let exported = Log::default();
                let records = Log::default();
                let inspector = records.sink();
                let nested = Log::default();
                let app = Tracer::new(nested.sink());
                let later = app.clone();
                let tracer = worker(&exported)
                    .with_sampling(move |_| {
                        let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                        let mut s = Sampling::new(if n == 1 { decision } else { Decision::Drop });
                        s.state = Some(format!("sampler={n}"));
                        s.attributes.insert("sampler.call".into(), n.to_string());
                        s
                    })
                    .with_processor(move |span: &Span| {
                        inspector(span);
                        app.in_span(SpanOptions::new("processor-root"), |_| ());
                        span.context
                            .scope(|| app.in_span(SpanOptions::new("processor-child"), |_| ()));
                    });
                let seen = Mutex::new(None);
                let flow = Flow(|_: &mut Context<'_>| {
                    *seen.lock().unwrap() = SpanContext::current();
                    Ok(Value::Null)
                });
                let pending = tracer.prepare(&flow, req, "lease".into(), 65536)?;
                let reserved = seen.lock().unwrap().clone().unwrap();
                assert!(records.read().is_empty());
                assert_done(&pending.accepted());
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(!parented));
                let sampled = parented || decision == Decision::Sample;
                assert_eq!(reserved.is_sampled(), sampled);
                assert_eq!(exported.read().len(), usize::from(sampled));
                let spans = records.read();
                if !parented && decision == Decision::Drop {
                    assert!(spans.is_empty());
                    continue;
                }
                assert_eq!(spans.len(), 1);
                let span = &spans[0];
                assert_eq!(span.context.trace_id(), reserved.trace_id());
                assert_eq!(span.context.span_id(), reserved.span_id());
                assert_eq!(span.context.is_sampled(), sampled);
                assert_eq!(span.parent.is_some(), parented);
                if !parented {
                    assert_eq!(span.context.trace_state(), Some("sampler=1"));
                    assert_eq!(span.attributes["sampler.call"], "1");
                }
                later.in_span(SpanOptions::new("later-root"), |_| ());
                let children = nested.read();
                assert_eq!(children.len(), if sampled { 3 } else { 2 });
                for root in children.iter().filter(|s| s.name.ends_with("-root")) {
                    assert_ne!(root.context.trace_id(), reserved.trace_id());
                    assert_ne!(root.context.span_id(), reserved.span_id());
                    assert!(root.parent.is_none());
                }
                if sampled {
                    let child = &children[1];
                    assert_eq!(child.parent.as_ref(), Some(&span.context));
                    assert_eq!(child.context.trace_id(), reserved.trace_id());
                    assert_ne!(child.context.span_id(), reserved.span_id());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn prepared_sends_and_canceled_execution_obey_receipts() -> Result<()> {
        let log = Log::default();
        let tracer = worker(&log).with_trace_ratio(1.0)?;
        assert_eq!(
            tracer.sampler_description(),
            "DurableTaskSampler{TraceIDRatioBased{1}}"
        );
        let flow = Flow(|ctx: &mut Context<'_>| {
            ctx.go_send_event("receiver", "approval", &"approved")?;
            ctx.wait_event("finish")
        });
        let pending = tracer.prepare_with(initial(true), "lease".into(), 65536, |req| {
            let mut result = durabletask::replay_turn(&flow, req)?;
            let mut fallback = result.actions[0].clone();
            fallback.id += 1;
            let Some(Op::SendEvent(send)) = &mut fallback.orchestrator_action_type else {
                panic!()
            };
            send.name = "fallback".into();
            result.actions.push(fallback);
            Ok(result)
        })?;
        let prepared = pending.prepared_unix_nanos();
        let saved = pending
            .response()
            .orchestration_trace_context
            .clone()
            .unwrap();
        pending
            .submit(
                async |response| {
                    assert!(log.read().is_empty());
                    let Some(Op::SendEvent(event)) = &response.actions[0].orchestrator_action_type
                    else {
                        panic!()
                    };
                    assert_eq!(event.data.as_deref(), Some("\"approved\""));
                    Ok(())
                },
                async |_| panic!(),
            )
            .await?;
        let spans = log.read();
        assert_eq!(spans.len(), 2);
        for (s, name) in spans.iter().zip(["approval", "fallback"]) {
            assert_eq!(s.name, format!("orchestration_event:{name}"));
            assert_eq!(s.kind, SpanKind::Producer);
            assert_eq!(s.instrumentation_scope, "Microsoft.DurableTask");
            assert_eq!(s.context.trace_id(), 0x0123456789abcdef0123456789abcdef);
            assert_eq!(s.context.trace_state(), Some("vendor=value"));
            assert_eq!(
                Some(format!("{:016x}", s.parent.as_ref().unwrap().span_id())),
                saved.span_id
            );
            assert_eq!(s.attributes["durabletask.type"], "event");
            assert_eq!(s.attributes["durabletask.task.name"], name);
            assert_eq!(s.attributes["durabletask.task.instance_id"], "caller");
            assert_eq!(s.attributes["durabletask.task.execution_id"], "exec");
            assert_eq!(
                s.attributes["durabletask.event.target_instance_id"],
                "receiver"
            );
            assert!(!s.attributes.contains_key("durabletask.task.task_id"));
            assert!(!s.attributes.contains_key("durabletask.task.version"));
            assert_eq!(s.start_unix_nanos, prepared);
            assert_eq!(s.end_unix_nanos, prepared);
        }
        let mut abandoned = Vec::new();
        let canceled = tracer
            .dispatch_with(
                initial(true),
                "cancel".into(),
                65536,
                |req| {
                    let _ = durabletask::replay_turn(&flow, req)?;
                    Err(tonic::Status::cancelled("canceled").into())
                },
                async |_| panic!(),
                async |req| {
                    abandoned.push(req.completion_token);
                    Ok(())
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            canceled.downcast_ref::<tonic::Status>().unwrap().code(),
            tonic::Code::Cancelled
        );
        assert_eq!(abandoned, ["cancel"]);
        assert_eq!(log.read().len(), 2);
        Ok(())
    }

    #[test]
    fn lock_control_records_leave_only_the_call() -> Result<()> {
        let log = Log::default();
        let flow = Flow(|ctx: &mut Context<'_>| {
            ctx.task_scope(|s| {
                let entity = target()?;
                let section = s.lock_entities(std::slice::from_ref(&entity))?;
                s.call_entity(&entity, "get")?;
                s.unlock_entities(section)?;
                s.wait_event("finish")
            })
        });
        let mut req = initial(true);
        let first = dispatch(&worker(&log), &flow, &req, 0)?;
        let Some(Op::SendEntityMessage(m)) = &first.actions[0].orchestrator_action_type else {
            panic!()
        };
        let Some(Msg::EntityLockRequested(lock)) = &m.entity_message_type else {
            panic!()
        };
        req.orchestration_trace_context = first.orchestration_trace_context;
        req.past_events.append(&mut req.new_events);
        req.past_events.push(record(
            first.actions[0].id,
            101,
            Event::EntityLockRequested(lock.clone()),
        ));
        req.new_events = vec![
            tick(),
            record(
                -1,
                102,
                Event::EntityLockGranted(wire::EntityLockGrantedEvent {
                    critical_section_id: lock.critical_section_id.clone(),
                }),
            ),
        ];
        let second = dispatch(&worker(&log), &flow, &req, 0)?;
        let Some(Event::EntityOperationCalled(call)) = ack(&second.actions[0]).event_type else {
            panic!()
        };
        assert!(log.read().is_empty());
        advance(
            &mut req,
            &second,
            vec![record(
                -1,
                103,
                Event::EntityOperationCompleted(wire::EntityOperationCompletedEvent {
                    request_id: call.request_id,
                    output: None,
                }),
            )],
        );
        let third = dispatch(&worker(&log), &flow, &req, 0)?;
        let Some(Op::SendEntityMessage(m)) = &third.actions[0].orchestrator_action_type else {
            panic!()
        };
        let Some(Msg::EntityUnlockSent(unlock)) = &m.entity_message_type else {
            panic!()
        };
        req.past_events.append(&mut req.new_events);
        req.past_events.push(record(
            third.actions[0].id,
            104,
            Event::EntityUnlockSent(unlock.clone()),
        ));
        req.new_events = vec![tick()];
        assert!(dispatch(&worker(&log), &flow, &req, 0)?.actions.is_empty());
        let spans = log.read();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "entity:counter:get");
        assert_eq!(spans[0].kind, SpanKind::Client);
        Ok(())
    }

    #[test]
    fn worker_provider_negotiates_reserved_ids_and_sampling_before_replay() -> Result<()> {
        use durabletask::go_tracing::{SamplingQuery, UnsupportedProvider, WorkerProvider};
        fn reserve(q: &mut SamplingQuery<'_>) -> Decision {
            q.reserve(Sampling::new(Decision::Sample))
        }
        let log = Log::default();
        let plain = || WorkerProvider::new(Tracer::new(log.sink()));
        let ids = || plain().with_id_generator(|_, reserved| reserved.unwrap_or(91));
        let compatible = || ids().with_sampler(reserve);
        assert!(GoTracer::from_provider(None).is_err());
        assert!(GoTracer::from_provider(Some(WorkerProvider::new(Tracer::disabled()))).is_err());
        for (provider, bad_ids, bad_sampler, records) in [
            (plain(), true, true, false),
            (
                compatible()
                    .with_id_generator(|_, reserved| if reserved == Some(42) { 43 } else { 42 }),
                true,
                false,
                false,
            ),
            (ids(), false, true, false),
            (
                compatible().with_sampler(|_| Decision::Sample),
                false,
                true,
                true,
            ),
            (
                ids().with_sampler(|q| {
                    if let Some(parent) = q.parent {
                        if parent.is_sampled() {
                            Decision::Sample
                        } else {
                            Decision::Drop
                        }
                    } else {
                        reserve(q)
                    }
                }),
                false,
                true,
                false,
            ),
        ] {
            let before = log.read().len();
            let Err(error) = GoTracer::from_provider(Some(provider)) else {
                panic!("incompatible worker installed")
            };
            assert!(error.is::<UnsupportedProvider>());
            assert_eq!(
                error
                    .to_string()
                    .contains("sampler is not tracing.WithSampler"),
                bad_sampler
            );
            assert_eq!(
                error
                    .to_string()
                    .contains("ID generator is not tracing.WithIDGenerator"),
                bad_ids
            );
            let spans = log.read();
            assert_eq!(spans.len() - before, usize::from(records));
            if records {
                let probe = spans.last().unwrap();
                assert_eq!(probe.name, "durabletask.probe");
                assert!(!probe.parent.as_ref().unwrap().is_sampled());
                assert!(probe.context.is_sampled());
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let w = GoTracer::from_provider(Some(ids().with_sampler(move |q| {
            if q.parent.is_none() {
                count.fetch_add(1, Ordering::SeqCst);
            }
            let mut sample = Sampling::new(Decision::Sample);
            sample
                .attributes
                .insert("policy".into(), "application".into());
            q.reserve(sample)
        })))?;
        let mut req = initial(true);
        let Some(Event::ExecutionStarted(start)) = &mut req.new_events[1].event_type else {
            panic!()
        };
        start.parent_trace_context = None;
        let flow = Flow(|ctx: &mut Context<'_>| ctx.wait_event("done"));
        let first = dispatch(&w, &flow, &req, 0)?;
        let saved = first
            .orchestration_trace_context
            .as_ref()
            .unwrap()
            .span_id
            .clone()
            .unwrap();
        advance(&mut req, &first, vec![raised("done")]);
        assert_done(&dispatch(&w, &flow, &req, 0)?);
        let spans = log.read();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[1].name, "orchestration:Work");
        assert_eq!(spans[1].attributes["policy"], "application");
        assert_eq!(format!("{:016x}", spans[1].context.span_id()), saved);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        Ok(())
    }
    // An inline executor for a fan-out workflow. The SDK allocates call IDs,
    // confirms sends, enforces the history budget and publishes accepted spans.
    fn fanout(
        req: wire::OrchestratorRequest,
        operations: &[&str],
    ) -> Result<wire::OrchestratorResponse> {
        let mut locks = EntityLocks::new(&req)?;
        let clock = req
            .past_events
            .iter()
            .chain(&req.new_events)
            .next()
            .unwrap()
            .timestamp
            .unwrap();
        let mut next = 0;
        let target = target()?;
        let mut waiting = std::collections::HashSet::new();
        for operation in operations {
            waiting.insert(locks.call(&target, operation, None, clock, &mut next)?);
        }
        let mut suspended = false;
        for row in req.past_events.iter().chain(&req.new_events) {
            let event = row.event_type.as_ref().unwrap();
            match event {
                Event::EntityOperationCalled(call) => {
                    locks.confirm_go_call(row.event_id, call, &target, &mut next)?
                }
                Event::ExecutionSuspended(_) => suspended = true,
                Event::ExecutionResumed(_) => suspended = false,
                Event::EntityOperationCompleted(reply) => {
                    locks.observe(row.event_id, event, &mut next)?;
                    anyhow::ensure!(waiting.remove(&reply.request_id), "unknown reply");
                }
                _ => {}
            }
        }
        let done = (!suspended && waiting.is_empty()).then(|| wire::CompleteOrchestrationAction {
            orchestration_status: wire::OrchestrationStatus::Completed as i32,
            ..Default::default()
        });
        Ok(wire::OrchestratorResponse {
            actions: locks.into_actions(next, done)?,
            ..Default::default()
        })
    }

    fn receipt(action: &wire::OrchestratorAction, time: i64) -> wire::HistoryEvent {
        let Some(Event::EntityOperationCalled(call)) = ack(action).event_type else {
            panic!()
        };
        record(
            -1,
            time,
            Event::EntityOperationCompleted(wire::EntityOperationCompletedEvent {
                request_id: call.request_id,
                output: None,
            }),
        )
    }

    #[test]
    fn concurrent_call_receipts_survive_budget_and_suspension() -> Result<()> {
        for suspended in [false, true] {
            let log = Log::default();
            let mut req = initial(true);
            let prepare = |req: &wire::OrchestratorRequest| {
                worker(&log).prepare_budgeted_with(
                    req.clone(),
                    "lease".into(),
                    65536,
                    if suspended { 0 } else { 1 },
                    |req| fanout(req, &["get", "read"]),
                )
            };
            let first = prepare(&req)?.accepted();
            assert_eq!(first.actions.len(), 2);
            let mut replies = vec![
                receipt(&first.actions[1], 102),
                receipt(&first.actions[0], 103),
            ];
            if suspended {
                replies.insert(
                    0,
                    record(-1, 101, Event::ExecutionSuspended(Default::default())),
                );
            }
            advance(&mut req, &first, replies);
            drop(prepare(&req)?);
            assert!(log.read().is_empty());
            let mid = prepare(&req)?.accepted();
            assert!(mid.actions.is_empty());
            let release = if suspended {
                assert_eq!(log.read().len(), 2);
                record(-1, 104, Event::ExecutionResumed(Default::default()))
            } else {
                assert_eq!(mid.num_events_processed, Some(1));
                let spans = log.read();
                assert_eq!(spans.len(), 1);
                assert_eq!(spans[0].name, "entity:counter:read");
                req.new_events.pop().unwrap()
            };
            advance(&mut req, &mid, vec![release]);
            assert_done(&prepare(&req)?.accepted());
            let spans = log.read();
            assert_eq!(spans.len(), 3);
            let server = spans
                .iter()
                .find(|s| s.name == "orchestration:Work")
                .unwrap();
            assert_eq!(server.kind, SpanKind::Server);
            for (name, time) in [("entity:counter:get", 103), ("entity:counter:read", 102)] {
                let call = spans.iter().find(|s| s.name == name).unwrap();
                assert_eq!(call.kind, SpanKind::Client);
                assert_eq!(call.parent.as_ref(), Some(&server.context));
                assert_eq!(call.end_unix_nanos, time * 1_000_000_000);
            }
        }
        Ok(())
    }

    #[test]
    fn damaged_call_target_does_not_invent_a_client_span() -> Result<()> {
        for target in [None, Some("counter"), Some("@counter@other")] {
            let log = Log::default();
            let prepare = |req| {
                worker(&log).prepare_with(req, "lease".into(), 65536, |req| fanout(req, &["get"]))
            };
            let mut req = initial(true);
            let first = prepare(req.clone())?.accepted();
            advance(&mut req, &first, vec![receipt(&first.actions[0], 103)]);
            let Some(Event::EntityOperationCalled(call)) =
                &mut req.past_events.last_mut().unwrap().event_type
            else {
                panic!()
            };
            call.target_instance_id = target.map(str::to_owned);
            let mut changed = req.clone();
            let Some(Event::EntityOperationCalled(call)) =
                &mut changed.past_events.last_mut().unwrap().event_type
            else {
                panic!()
            };
            call.request_id.push('x');
            assert!(prepare(changed).is_err());
            if target == Some("@counter@other") {
                assert!(prepare(req).is_err());
                assert!(log.read().is_empty());
                continue;
            }
            let response = prepare(req)?.accepted();
            assert_eq!(response.actions.len(), 1);
            assert_done(&response);
            let spans = log.read();
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].kind, SpanKind::Server);
            assert_eq!(spans[0].name, "orchestration:Work");
        }
        Ok(())
    }
}

#[tokio::test]
async fn payload_failure_obeys_the_entity_lease() -> Result<()> {
    use durabletask::payload::{
        AsyncPayloadStore, MemoryStore, PayloadCodec, PayloadError, PayloadPolicy,
    };
    struct Fault {
        cancel: bool,
        hydrate: bool,
    }
    impl Fault {
        fn fail(&self) -> PayloadError {
            let cause = Arc::new(std::io::Error::other("private storage endpoint"));
            if self.cancel {
                PayloadError::Cancelled(cause)
            } else {
                PayloadError::Store(cause)
            }
        }
    }
    impl PayloadPolicy for Fault {}
    impl AsyncPayloadStore for Fault {
        async fn upload_async(
            &self,
            _: &[u8],
            _: Option<&str>,
        ) -> std::result::Result<String, PayloadError> {
            assert!(!self.hydrate);
            Err(self.fail())
        }
        async fn download_async(
            &self,
            _: &str,
            _: usize,
        ) -> std::result::Result<Vec<u8>, PayloadError> {
            assert!(self.hydrate);
            Err(self.fail())
        }
    }
    for hydrate in [true, false] {
        for mode in ["accepted", "rejected", "canceled", "ambiguous"] {
            let log = Log::default();
            let mut req = request();
            req.operation_requests.truncate(1);
            let Some(Event::EntityOperationSignaled(signal)) =
                &mut req.operation_requests[0].event_type
            else {
                panic!()
            };
            signal.operation = "run".into();
            if hydrate {
                let store = MemoryStore::default();
                signal.input = Some("\"large\"".into());
                PayloadCodec::new(Some(&store), 1, 1024)?
                    .externalize(&mut signal.input, Some("@counter@key"))?;
            }
            let runs = Arc::new(AtomicUsize::new(0));
            let observed = runs.clone();
            let mut registry = EntityRegistry::default();
            registry.register("counter", move |ctx| {
                observed.fetch_add(1, Ordering::SeqCst);
                anyhow::ensure!(
                    SpanContext::current().is_some(),
                    "missing operation context"
                );
                ctx.set_state(&"large")?;
                Ok(Some(42))
            })?;
            let fault = Fault {
                cancel: mode == "canceled",
                hydrate,
            };
            let codec = PayloadCodec::new(Some(&fault), 1, 1024)?;
            let mut submitted = Vec::new();
            let mut abandoned = Vec::new();
            let result = EntityTracer::new(log.sink())
                .dispatch_payload(
                    Arc::new(registry),
                    &codec,
                    wire::WorkItem {
                        completion_token: "lease".into(),
                        request: Some(wire::work_item::Request::EntityRequestV2(req)),
                    },
                    65536,
                    async |body| {
                        assert!(log.read().is_empty());
                        submitted.push(body);
                        match mode {
                            "rejected" => Err(tonic::Status::invalid_argument("rejected")),
                            "ambiguous" => Err(tonic::Status::unavailable("unknown")),
                            _ => Ok(()),
                        }
                    },
                    async |lease| {
                        abandoned.push(lease);
                        Ok(())
                    },
                )
                .await;
            assert_eq!(runs.load(Ordering::SeqCst), usize::from(!hydrate));
            assert_eq!(result.is_ok(), mode == "accepted");
            assert_eq!(submitted.len(), usize::from(mode != "canceled"));
            assert_eq!(
                abandoned.len(),
                usize::from(matches!(mode, "canceled" | "rejected"))
            );
            if !abandoned.is_empty() {
                assert_eq!(abandoned, ["lease"]);
            }
            if mode == "canceled" {
                assert!(matches!(
                    result.unwrap_err().downcast_ref::<PayloadError>(),
                    Some(PayloadError::Cancelled(_))
                ));
            }
            if let Some(body) = submitted.first() {
                assert_eq!(body.completion_token, "lease");
                assert!(body.actions.is_empty());
                assert!(body.entity_state.is_none());
                assert_eq!(
                    body.failure_details.as_ref().unwrap().error_message,
                    "payload storage failed"
                );
            }
            let records = log.read();
            if mode != "accepted" {
                assert!(records.is_empty());
                continue;
            }
            assert_eq!(records.len(), 1);
            let span = &records[0];
            assert_eq!(span.kind, SpanKind::Consumer);
            assert_eq!(span.name, "entity:counter:run");
            let SpanStatus::Error(message) = &span.status else {
                panic!()
            };
            assert!(message.contains(if hydrate {
                "hydrate failed"
            } else {
                "externalize failed"
            }));
            assert!(!message.contains("private storage endpoint"));
            assert_eq!(
                &span.attributes["durabletask.entity.error_message"],
                message
            );
        }
    }
    Ok(())
}

mod client {
    use super::*;
    use durabletask::{
        Client, ClientError,
        go_tracing::GoTracer,
        payload::{AsyncPayloadStore, PayloadCodec, PayloadError, PayloadPolicy},
        tracing::attribute,
    };
    use std::{
        convert::Infallible,
        future::{Ready, ready},
        task::{Context, Poll},
    };
    use tonic::{
        body::Body,
        codegen::{Service, http},
        server::NamedService,
        transport::{Server, server::TcpIncoming},
    };

    #[derive(Clone)]
    struct Counter(Arc<AtomicUsize>);
    impl NamedService for Counter {
        const NAME: &'static str = "TaskHubSidecarService";
    }
    impl Service<http::Request<Body>> for Counter {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _: http::Request<Body>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            ready(Ok(
                tonic::Status::unavailable("transport reached").into_http()
            ))
        }
    }
    struct Fixture {
        client: Client,
        calls: Arc<AtomicUsize>,
        log: Log,
        _server: tokio::task::JoinSet<Result<(), tonic::transport::Error>>,
    }
    impl Fixture {
        async fn new() -> Result<Self> {
            let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
            let port = incoming.local_addr()?.port();
            let calls = Arc::new(AtomicUsize::new(0));
            let mut server = tokio::task::JoinSet::new();
            server.spawn(
                Server::builder()
                    .add_service(Counter(calls.clone()))
                    .serve_with_incoming(incoming),
            );
            let mut client = Client::emulator(port, "trace-hub").await?;
            let log = Log::default();
            client.set_tracer(GoTracer::new(log.sink()).client());
            Ok(Self {
                client,
                calls,
                log,
                _server: server,
            })
        }
    }
    fn start(id: &str) -> wire::CreateInstanceRequest {
        wire::CreateInstanceRequest {
            name: "Orch".into(),
            instance_id: id.into(),
            ..Default::default()
        }
    }
    fn producer_error(span: &Span, name: &str, message: &str) {
        assert_eq!(span.name, name);
        assert_eq!(span.kind, SpanKind::Producer);
        let SpanStatus::Error(description) = &span.status else {
            panic!()
        };
        assert!(description.contains(message), "{description}");
        assert_eq!(span.events.len(), 1);
        assert_eq!(span.events[0].name, "exception");
        assert_eq!(&span.events[0].message, description);
    }

    #[tokio::test]
    async fn configuration_failures_keep_valid_options_and_stop_before_rpc() -> Result<()> {
        let mut f = Fixture::new().await?;
        let bad = std::collections::BTreeMap::from([((1, 2), true)]);
        let mut body = start("input-id");
        body.version = Some("2.0".into());
        for error in [
            f.client.schedule_json(body, &bad).await.unwrap_err(),
            f.client
                .schedule_json(start("@counter@key"), &42)
                .await
                .unwrap_err(),
            f.client
                .raise_event_json("instance-1", "Approved", &bad)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(
                error.downcast_ref::<ClientError>(),
                Some(&ClientError::InvalidArgument)
            );
        }
        assert_eq!(f.calls.load(Ordering::SeqCst), 0);
        let spans = f.log.read();
        assert_eq!(spans.len(), 3);
        for (span, name) in spans.iter().zip([
            "create_orchestration:Orch@(2.0)",
            "create_orchestration:Orch",
            "orchestration_event:Approved",
        ]) {
            producer_error(span, name, "failed to configure");
        }
        assert_eq!(spans[0].attributes[attribute::INSTANCE_ID], "input-id");
        assert_eq!(spans[0].attributes[attribute::VERSION], "2.0");
        assert!(
            spans[1]
                .attributes
                .get(attribute::INSTANCE_ID)
                .is_none_or(String::is_empty)
        );
        assert_eq!(spans[2].attributes[attribute::EVENT_TARGET], "instance-1");
        assert!(f.client.schedule_json(start("valid"), &42).await.is_err());
        assert!(
            f.client
                .raise_event_json("valid", "Approved", &42)
                .await
                .is_err()
        );
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
        assert_eq!(f.log.read().len(), 5);
        Ok(())
    }

    struct Unavailable(AtomicUsize);
    impl PayloadPolicy for Unavailable {}
    impl AsyncPayloadStore for Unavailable {
        async fn upload_async(&self, _: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(PayloadError::StorePoisoned)
        }
        async fn download_async(&self, _: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn upload_failure_ends_both_producers_before_transport() -> Result<()> {
        let mut f = Fixture::new().await?;
        let store = Unavailable(AtomicUsize::new(0));
        let mut body = start("instance-1");
        body.input = Some("input".into());
        let event = wire::RaiseEventRequest {
            instance_id: "instance-1".into(),
            name: "Approved".into(),
            input: Some("data".into()),
        };
        let mut client = PayloadCodec::new(Some(&store), 1, 1024)?.client(&mut f.client);
        for err in [
            client.schedule(body).await.unwrap_err(),
            client.raise_event(event).await.unwrap_err(),
        ] {
            assert!(err.to_string().contains("store unavailable"), "{err}");
        }
        assert_eq!(store.0.load(Ordering::SeqCst), 2);
        assert_eq!(f.calls.load(Ordering::SeqCst), 0);
        let spans = f.log.read();
        assert_eq!(spans.len(), 2);
        producer_error(&spans[0], "create_orchestration:Orch", "store unavailable");
        assert!(!spans[0].attributes.contains_key(attribute::VERSION));
        producer_error(
            &spans[1],
            "orchestration_event:Approved",
            "store unavailable",
        );
        assert!(f.client.schedule(start("valid")).await.is_err());
        assert_eq!(f.calls.load(Ordering::SeqCst), 1);
        Ok(())
    }
}

#[path = "delivery_tracing/logger.rs"]
mod logger;
