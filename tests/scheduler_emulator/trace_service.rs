//! Microsoft durabletask-go/tests/durabletaskscheduler/dts_tracing_{tree,enabled}_test.go.
use super::{
    BUDGET, Client, ContinueAsNew, Duration, Event, Status, Uuid, WAIT, WorkerExit, check,
    emulator, isolate, raw_history, start_request, timeout, wire, worker_run,
};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    EntityId, VersionMatch, Workflow,
    delivery_tracing::EntityTracer,
    entity_worker::EntityWorker,
    go_tracing::GoTracer,
    scheduled_models::ScheduleCreationOptions,
    scheduler_client::register_scheduled_tasks,
    schedules::{ScheduleOperation, ScheduledTask},
    streamed_history::WorkerLimits,
    task_registry::{ChildOptions, Registration, TaskRegistry},
    tracing::{Span, SpanContext, SpanKind, SpanOptions, SpanStatus, Tracer, attribute},
    wire::work_item::Request,
    worker_filters::{Settlement, WorkerIntake, WorkerIo},
    worker_options::{Registry, Selection, VersionPolicy, WorkerOptions},
    worker_sessions::{cleanup_owned, finish_cleanup},
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;

#[tokio::test]
async fn propagation_through_children_failure_timer_and_events() -> Result<()> {
    let mut tasks = TaskRegistry::default();
    receiver(&mut tasks)?;
    const CAPACITY: usize = 2;
    let (tx, mut observed) = mpsc::channel(CAPACITY);
    let success = tx.clone();
    tasks.add_activity(
        "Echo",
        "",
        Some(Box::new(move |_, v| {
            success.try_send(SpanContext::current().context("missing echo parent")?)?;
            Ok(v)
        })),
    )?;
    tasks.add_activity(
        "Fail",
        "",
        Some(Box::new(move |_, _| {
            tx.try_send(SpanContext::current().context("missing failure parent")?)?;
            bail!("dts activity exploded")
        })),
    )?;
    tasks.add_orchestrator(
        "GoodChild",
        "",
        &["Echo"],
        Some(Box::new(|o, _| o.call_activity("Echo", &"child", None))),
    )?;
    tasks.add_orchestrator(
        "BadChild",
        "",
        &["Fail"],
        Some(Box::new(|o, _| o.call_activity("Fail", &(), None))),
    )?;
    tasks.add_orchestrator(
        "Parent",
        "",
        &[],
        Some(Box::new(|o, v| {
            let prefix = o.context.instance_id.to_owned();
            let value = o.call_child("GoodChild", &child(&prefix, "ok"), None)?;
            let proceed = forward(o, &v)?;
            expect_failure(
                o.call_child("BadChild", &child(&prefix, "failed"), None),
                "dts activity exploded",
            )?;
            Ok(json!(format!(
                "{}+{}",
                value.as_str().context("child output")?,
                proceed
            )))
        })),
    )?;
    let log = Log::default();
    serve(tasks, Default::default(), None, async |s| {
        let recv = s.start("Receiver", Value::Null).await?;
        s.client.wait_started(&recv, WAIT).await?;
        let caller = log.caller();
        let context = caller.context().clone();
        let parent = context
            .clone()
            .scope_async(s.start("Parent", json!(recv)))
            .await?;
        drop(caller);
        let ok = format!("{parent}_ok");
        let bad = format!("{parent}_failed");
        s.owned.extend([ok.clone(), bad.clone()]);
        s.proceed(&parent, None).await?;
        let events = s.completed(&parent, json!("child+go")).await?;
        let receiver = s.completed(&recv, json!("pong")).await?;
        ensure!(count(&receiver, |e| matches!(e, Event::EventRaised(_))) == 1);
        ensure!(count(&events, |e| matches!(e, Event::TimerCreated(_))) == 1);
        ensure!(count(&events, |e| matches!(e, Event::TimerFired(_))) == 1);
        ensure!(count(&events, |e| matches!(e, Event::EventRaised(_))) == 1);
        ensure!(
            count(&events, |e| matches!(
                e,
                Event::SubOrchestrationInstanceCreated(_)
            )) == 2
        );
        let start = started(&events)?;
        same_start(start, &context)?;
        let mut ids = HashSet::from([context.span_id()]);
        for id in [&ok, &bad] {
            let wire = events
                .iter()
                .find_map(|r| match &r.event_type {
                    Some(Event::SubOrchestrationInstanceCreated(c)) if c.instance_id == *id => {
                        c.parent_trace_context.as_ref()
                    }
                    _ => None,
                })
                .context("missing child scheduling parent")?;
            let scheduled = action(wire, start, &context, &mut ids)?;
            let state = s.client.wait(id, WAIT).await?;
            if id == &bad {
                check(&state, id, Status::Failed)?;
                ensure!(
                    state
                        .failure_details
                        .as_ref()
                        .context("missing child failure")?
                        .error_message
                        .contains("dts activity exploded")
                );
            } else {
                check(&state, id, Status::Completed)?;
            }
            let history = pinned(&state).await?;
            let child = started(&history)?;
            same_start(child, &scheduled)?;
            let mut found = false;
            for record in &history {
                if let Some(Event::TaskScheduled(task)) = &record.event_type {
                    let scheduled = action(
                        task.parent_trace_context
                            .as_ref()
                            .context("activity parent missing")?,
                        child,
                        &context,
                        &mut ids,
                    )?;
                    ensure!(
                        observed.try_recv()?.to_string() == scheduled.to_string(),
                        "disabled worker introduced an extra activity span"
                    );
                    found = true;
                }
            }
            ensure!(found);
            consistent(&history, context.trace_id())?;
        }
        consistent(&events, context.trace_id())
    })
    .await?;
    log.only_caller()
}

#[tokio::test]
async fn rollover_keeps_caller_and_versioned_history() -> Result<()> {
    let mut tasks = TaskRegistry::default();
    tasks.add_activity(
        "VersionStep",
        "1.0",
        Some(Box::new(|_, _| Ok(json!("v1-activity")))),
    )?;
    tasks.add_orchestrator(
        "Migrate",
        "1.0",
        &["VersionStep"],
        Some(Box::new(|o, _| {
            let value = o.call_activity("VersionStep", &(), None)?;
            o.context.continue_as_new(ContinueAsNew {
                input: Some(value),
                new_version: Some("2.0".into()),
                ..Default::default()
            })?;
            Ok(Value::Null)
        })),
    )?;
    tasks.add_orchestrator(
        "Migrate",
        "2.0",
        &[],
        Some(Box::new(|_, v| {
            Ok(json!(format!(
                "{}+v2",
                v.as_str().context("missing v1 result")?
            )))
        })),
    )?;
    let log = Log::default();
    serve(
        tasks,
        VersionPolicy::new(VersionMatch::Any, "1.0", "1.0"),
        None,
        async |s| {
            let id = Uuid::new_v4().to_string();
            s.owned.push(id.clone());
            let mut req = start_request(&id, "Migrate", None, None)?;
            req.tags.insert("migration".into(), "preserved".into());
            let caller = log.caller();
            let context = caller.context().clone();
            context
                .clone()
                .scope_async(s.client.with_default_version("1.0").schedule(req))
                .await?;
            drop(caller);
            let state = s.client.wait(&id, WAIT).await?;
            check(&state, &id, Status::Completed)?;
            ensure!(
                state.version.as_deref() == Some("2.0")
                    && state.decode_output::<Value>()? == Some(json!("v1-activity+v2"))
            );
            ensure!(
                state
                    .tags
                    .get("migration")
                    .is_some_and(|v| v == "preserved")
            );
            let events = pinned(&state).await?;
            let start = started(&events)?;
            ensure!(start.version.as_deref() == Some("2.0"));
            same_start(start, &context)?;
            ensure!(count(&events, |e| matches!(e, Event::TaskScheduled(_))) == 0);
            consistent(&events, context.trace_id())
        },
    )
    .await?;
    log.only_caller()
}

#[tokio::test]
async fn schedule_target_has_independent_trace_and_version() -> Result<()> {
    let mut tasks = TaskRegistry::default();
    let target = format!("TraceTarget{}", Uuid::new_v4().simple());
    let (seen, mut deliveries) = mpsc::channel(1);
    tasks.add_activity(
        "ScheduledEcho",
        "1.0",
        Some(Box::new(|_, v| {
            Ok(json!(format!("{}-done", v.as_str().context("input")?)))
        })),
    )?;
    tasks.add_orchestrator(
        &target,
        "1.0",
        &["ScheduledEcho"],
        Some(Box::new(move |o, v| {
            if !o.context.is_replaying() {
                seen.try_send(o.identity().instance_id)?;
            }
            o.call_activity("ScheduledEcho", &v, None)
        })),
    )?;
    register_scheduled_tasks(&mut tasks, "1.0")?;
    let mut policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "1.0");
    policy.allow_orchestrations(&[ScheduleOperation::NAME, ScheduledTask::NAME])?;
    let log = Log::default();
    serve(tasks, policy, None, async |s| {
        let id = format!("rust-trace-{}", Uuid::new_v4());
        let tag = Uuid::new_v4().to_string();
        let mut creation = ScheduleCreationOptions::new(&id, &target, 2.0)?;
        creation.orchestration_input = Some(json!("scheduled"));
        creation.start_immediately_if_late = true;
        creation.tags.insert("source".into(), tag.clone());
        let mut admin = s.client.clone();
        let mut schedules = admin.scheduled_tasks();
        let caller = log.caller();
        let context = caller.context().clone();
        let mut handle = context
            .clone()
            .scope_async(schedules.create(creation))
            .await?;
        drop(caller);
        let outcome = async {
            let run = timeout(WAIT, deliveries.recv())
                .await?
                .context("target delivery missing")?;
            s.owned.push(run.clone());
            let state = s.client.wait(&run, WAIT).await?;
            check(&state, &run, Status::Completed)?;
            ensure!(state.name == target && state.tags.get("source") == Some(&tag));
            ensure!(state.decode_output::<Value>()? == Some(json!("scheduled-done")));
            let events = pinned(&state).await?;
            let start = started(&events)?;
            ensure!(start.version.as_deref() == Some("1.0"));
            ensure!(count(&events, |e| matches!(e, Event::TaskScheduled(_))) == 1);
            if let Some(tc) = start
                .parent_trace_context
                .as_ref()
                .filter(|tc| !tc.trace_parent.is_empty())
            {
                let parent = SpanContext::try_from(tc)?;
                ensure!(
                    parent.trace_id() != context.trace_id(),
                    "scheduled target inherited creator"
                );
                consistent(&events, parent.trace_id())?;
            }
            Ok(())
        }
        .await;
        finish_cleanup(outcome, handle.delete().await)
    })
    .await?;
    log.only_caller()
}

fn receiver(tasks: &mut TaskRegistry) -> Result<()> {
    tasks.add_orchestrator(
        "Receiver",
        "",
        &[],
        Some(Box::new(|o, _| o.wait_event("ping"))),
    )
}
fn child(parent: &str, suffix: &str) -> ChildOptions {
    ChildOptions {
        instance_id: Some(format!("{parent}_{suffix}")),
        ..Default::default()
    }
}
fn forward(
    o: &mut durabletask::task_registry::Orchestration<'_, '_>,
    receiver: &Value,
) -> Result<String> {
    o.context.timer(Duration::from_millis(10))?;
    let signal = o.wait_event("proceed")?;
    o.context.go_send_event(
        receiver.as_str().context("missing receiver")?,
        "ping",
        &"pong",
    )?;
    Ok(signal.as_str().context("missing signal")?.to_owned())
}
fn expect_failure(result: Result<Value>, reason: &str) -> Result<()> {
    match result {
        Err(error) if error.to_string().contains(reason) => Ok(()),
        Err(error) => Err(error),
        Ok(_) => bail!("expected {reason}"),
    }
}

#[tokio::test]
async fn enabled_tree_and_independent_entity_roots() -> Result<()> {
    let log = Log::default();
    let app = Tracer::new(log.sink());
    let mut tasks = TaskRegistry::default();
    receiver(&mut tasks)?;
    let entity = EntityId::new("TraceEntity", &Uuid::new_v4().to_string())?;
    tasks.add_entity(
        entity.name(),
        Some(Box::new(move |ctx| {
            match ctx.operation() {
                "get" => app.in_span(SpanOptions::new("app/entity-get"), |_| ()),
                "fail" => bail!("traced entity failure"),
                "signal" | "clientSignal" => (),
                other => bail!("unexpected operation {other}"),
            }
            Ok(Some(json!("entity")))
        })),
    )?;
    tasks.add_activity("Echo", "", Some(Box::new(|_, _| Ok(json!("echo")))))?;
    tasks.add_activity(
        "Fail",
        "",
        Some(Box::new(|_, _| bail!("traced activity failure"))),
    )?;
    tasks.add_orchestrator(
        "Child",
        "",
        &["Echo"],
        Some(Box::new(|o, _| o.call_activity("Echo", &(), None))),
    )?;
    tasks.add_orchestrator(
        "Loop",
        "",
        &[],
        Some(Box::new(|o, v| {
            if v == json!(0) {
                o.context.continue_as_new(ContinueAsNew {
                    input: Some(json!(1)),
                    ..Default::default()
                })?;
            }
            Ok(v)
        })),
    )?;
    let target = entity.clone();
    tasks.add_orchestrator(
        "Parent",
        "",
        &["Fail"],
        Some(Box::new(move |o, v| {
            let options = child(o.context.instance_id, "child");
            let echo = o.call_child("Child", &options, None)?;
            expect_failure(
                o.call_activity("Fail", &(), None),
                "traced activity failure",
            )?;
            let signal = forward(o, &v)?;
            o.signal_entity(&target, "signal", None)?;
            let result = o.context.call_entity(&target, "get", None)?;
            expect_failure(
                o.context.call_entity(&target, "fail", None),
                "traced entity failure",
            )?;
            Ok(json!(format!(
                "{}+{}+{}",
                echo.as_str().context("echo")?,
                signal,
                result.as_str().context("entity result")?
            )))
        })),
    )?;
    let (id, history) = serve(tasks, Default::default(), Some(&log), async |s| {
        let receiver = s.start("Receiver", Value::Null).await?;
        let caller = log.caller();
        let ctx = caller.context().clone();
        let parent = ctx
            .clone()
            .scope_async(s.start("Parent", json!(receiver)))
            .await?;
        s.owned.push(format!("{parent}_child"));
        let loop_id = ctx.clone().scope_async(s.start("Loop", json!(0))).await?;
        ctx.clone()
            .scope_async(
                s.client
                    .go_signal_entity(&entity, "clientSignal", Default::default()),
            )
            .await?;
        drop(caller);
        s.proceed(&parent, Some(ctx)).await?;
        let history = s.completed(&parent, json!("echo+go+entity")).await?;
        s.completed(&receiver, json!("pong")).await?;
        s.completed(&loop_id, json!(1)).await?;
        Ok((parent, history))
    })
    .await?;
    let spans = log.records()?;
    assert_tree(&spans, &id, &entity, &history)
}

fn assert_tree(
    spans: &[Span],
    id: &str,
    entity: &EntityId,
    history: &[wire::HistoryEvent],
) -> Result<()> {
    use SpanKind::{Client, Consumer, Internal, Producer, Server};
    ensure!(spans.len() == 25, "expected 25 spans, got {}", spans.len());
    let mut seen = HashSet::new();
    for span in spans {
        let app = matches!(span.name.as_str(), "caller/enabled" | "app/entity-get");
        ensure!(
            span.instrumentation_scope
                == if app {
                    "durabletask"
                } else {
                    "Microsoft.DurableTask"
                },
            "wrong scope for {}",
            span.name
        );
        ensure!(
            span.context.is_sampled()
                && span.start_unix_nanos > 0
                && span.end_unix_nanos >= span.start_unix_nanos,
            "invalid sampling or timestamps on {}",
            span.name
        );
        ensure!(
            seen.insert((span.context.trace_id(), span.context.span_id())),
            "duplicate {}",
            span.name
        );
    }
    let find = |name: &str, kind: SpanKind| -> Result<&Span> {
        let mut matches = spans.iter().filter(|s| s.kind == kind && s.name == name);
        let span = matches
            .next()
            .with_context(|| format!("missing {kind:?} {name}"))?;
        ensure!(matches.next().is_none(), "duplicate {kind:?} {name}");
        Ok(span)
    };
    let task = |s: &Span| -> Result<()> {
        ensure!(
            s.attributes
                .get(attribute::INSTANCE_ID)
                .is_some_and(|v| v == id)
        );
        let n = s
            .attributes
            .get(attribute::TASK_ID)
            .context("missing task ID")?
            .parse::<i64>()?;
        ensure!(n >= 0);
        Ok(())
    };
    let caller = find("caller/enabled", Internal)?;
    let create = find("create_orchestration:Parent", Producer)?;
    edge(create, caller)?;
    same_start(started(history)?, &create.context)?;
    consistent(history, caller.context.trace_id())?;
    let parent = find("orchestration:Parent", Server)?;
    edge(parent, create)?;
    ensure!(
        parent.attributes[attribute::STATUS] == "Completed" && parent.status == SpanStatus::Unset
    );
    let child = find("orchestration:Child", Client)?;
    task(child)?;
    edge(child, parent)?;
    let run = find("orchestration:Child", Server)?;
    edge(run, child)?;
    let echo = find("activity:Echo", Client)?;
    edge(echo, run)?;
    let executed = find("activity:Echo", Server)?;
    edge(executed, echo)?;
    ensure!(
        executed.attributes[attribute::STATUS] == "Completed"
            && executed.status == SpanStatus::Unset
    );
    let fail = find("activity:Fail", Client)?;
    let failed = find("activity:Fail", Server)?;
    task(fail)?;
    task(failed)?;
    edge(fail, parent)?;
    edge(failed, fail)?;
    ensure!(matches!(fail.status, SpanStatus::Error(_)));
    ensure!(
        failed.attributes[attribute::STATUS] == "Failed"
            && matches!(&failed.status,SpanStatus::Error(e) if e.contains("traced activity failure"))
    );
    edge(find("orchestration:Parent:timer", Internal)?, parent)?;
    edge(find("orchestration_event:proceed", Producer)?, caller)?;
    edge(find("orchestration_event:ping", Producer)?, parent)?;
    let recv = find("create_orchestration:Receiver", Producer)?;
    ensure!(recv.parent.is_none());
    edge(find("orchestration:Receiver", Server)?, recv)?;
    let start = find("create_orchestration:Loop", Producer)?;
    edge(start, caller)?;
    let mut states = HashSet::new();
    for s in spans
        .iter()
        .filter(|s| s.name == "orchestration:Loop" && s.kind == Server)
    {
        edge(s, start)?;
        ensure!(states.insert(s.attributes[attribute::STATUS].as_str()));
    }
    ensure!(states == HashSet::from(["ContinuedAsNew", "Completed"]));
    let mut roots = HashSet::from([caller.context.trace_id()]);
    for (op, kind, verb) in [
        ("clientSignal", Consumer, "signal_entity"),
        ("signal", Consumer, "signal_entity"),
        ("get", Server, "call_entity"),
        ("fail", Server, "call_entity"),
    ] {
        let name = format!("entity:{}:{op}", entity.name());
        let execution = find(&name, kind)?;
        ensure!(
            execution.parent.is_none() && roots.insert(execution.context.trace_id()),
            "entity execution was not an independent root"
        );
        ensure!(execution.attributes[attribute::INSTANCE_ID] == entity.to_string());
        let attributes = |s: &Span| -> Result<()> {
            ensure!(
                s.attributes["durabletask.task.operation"] == verb
                    && s.attributes["durabletask.entity.operation"] == op
            );
            ensure!(matches!(s.status, SpanStatus::Error(_)) == (op == "fail"));
            Ok(())
        };
        attributes(execution)?;
        if op == "clientSignal" {
            ensure!(!spans.iter().any(|s| s.name == name && s.kind == Producer));
        } else {
            let send = find(&name, if kind == Consumer { Producer } else { Client })?;
            edge(send, parent)?;
            task(send)?;
            attributes(send)?;
        }
        if op == "fail" {
            ensure!(
                matches!(&execution.status,SpanStatus::Error(e) if e.contains("traced entity failure"))
            );
        }
        if op == "get" {
            edge(find("app/entity-get", Internal)?, execution)?;
        }
    }
    Ok(())
}

fn edge(child: &Span, parent: &Span) -> Result<()> {
    let link = child
        .parent
        .as_ref()
        .with_context(|| format!("{} is unparented", child.name))?;
    ensure!(
        link.span_id() == parent.context.span_id()
            && link.trace_id() == parent.context.trace_id()
            && child.context.trace_id() == parent.context.trace_id(),
        "{} is not a child of {}",
        child.name,
        parent.name
    );
    Ok(())
}
fn count(events: &[wire::HistoryEvent], test: impl Fn(&Event) -> bool) -> usize {
    events
        .iter()
        .filter(|e| e.event_type.as_ref().is_some_and(&test))
        .count()
}
fn started(events: &[wire::HistoryEvent]) -> Result<&wire::ExecutionStartedEvent> {
    let mut starts = events.iter().filter_map(|e| match &e.event_type {
        Some(Event::ExecutionStarted(s)) => Some(s),
        _ => None,
    });
    let start = starts.next().context("no execution start")?;
    ensure!(starts.next().is_none(), "multiple execution starts");
    Ok(start)
}
fn same_start(start: &wire::ExecutionStartedEvent, expected: &SpanContext) -> Result<()> {
    ensure!(
        start
            .parent_trace_context
            .as_ref()
            .context("missing execution parent")?
            .trace_parent
            == expected.to_string(),
        "start parent changed"
    );
    Ok(())
}
fn action(
    wire: &wire::TraceContext,
    start: &wire::ExecutionStartedEvent,
    caller: &SpanContext,
    ids: &mut HashSet<u64>,
) -> Result<SpanContext> {
    let ctx = SpanContext::try_from(wire)?;
    ensure!(ctx.trace_id() == caller.trace_id() && ids.insert(ctx.span_id()));
    let id = format!("{:016x}", ctx.span_id());
    ensure!(start.orchestration_span_id.as_deref() != Some(id.as_str()));
    Ok(ctx)
}
fn consistent(events: &[wire::HistoryEvent], trace: u128) -> Result<()> {
    for row in events {
        let tc = match &row.event_type {
            Some(Event::ExecutionStarted(e)) => &e.parent_trace_context,
            Some(Event::TaskScheduled(e)) => &e.parent_trace_context,
            Some(Event::SubOrchestrationInstanceCreated(e)) => &e.parent_trace_context,
            _ => continue,
        };
        if let Some(tc) = tc.as_ref().filter(|tc| !tc.trace_parent.is_empty()) {
            ensure!(
                SpanContext::try_from(tc)?.trace_id() == trace,
                "trace changed at {}",
                row.event_id
            );
        }
    }
    Ok(())
}
async fn pinned(state: &wire::OrchestrationState) -> Result<Vec<wire::HistoryEvent>> {
    let pin = state
        .execution_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .context("missing execution ID")?;
    let events = raw_history(&state.instance_id, pin).await?;
    ensure!(super::execution(&events)? == pin);
    Ok(events)
}

#[derive(Default, Clone)]
struct Log(Arc<Mutex<Vec<Span>>>);
impl Log {
    fn sink(&self) -> impl Fn(&Span) + Send + Sync + 'static {
        let records = self.0.clone();
        move |span: &Span| {
            let mut log = records.lock().unwrap();
            // One extra entry is enough to detect overflow in the largest tree.
            if log.len() < 26 {
                log.push(span.clone());
            }
        }
    }
    fn caller(&self) -> durabletask::tracing::ActiveSpan {
        Tracer::new(self.sink())
            .start(SpanOptions::new("caller/enabled"))
            .unwrap()
    }
    fn records(&self) -> Result<Vec<Span>> {
        Ok(self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("sink poisoned"))?
            .clone())
    }
    fn only_caller(&self) -> Result<()> {
        let log = self.records()?;
        ensure!(
            log.len() == 1
                && log[0].name == "caller/enabled"
                && log[0].instrumentation_scope != "Microsoft.DurableTask"
        );
        Ok(())
    }
}

struct Session {
    client: Client,
    owned: Vec<String>,
    fired: mpsc::Receiver<String>,
}
impl Session {
    async fn start(&mut self, name: &str, input: Value) -> Result<String> {
        let id = Uuid::new_v4().to_string();
        self.owned.push(id.clone());
        ensure!(
            self.client
                .schedule(start_request(&id, name, None, Some(input))?)
                .await?
                == id
        );
        Ok(id)
    }
    async fn completed(&mut self, id: &str, output: Value) -> Result<Vec<wire::HistoryEvent>> {
        let state = self.client.wait(id, WAIT).await?;
        check(&state, id, Status::Completed)?;
        ensure!(
            state.decode_output::<Value>()? == Some(output),
            "unexpected output for {id}"
        );
        pinned(&state).await
    }
    async fn proceed(&mut self, id: &str, caller: Option<SpanContext>) -> Result<()> {
        self.client.wait_started(id, WAIT).await?;
        ensure!(
            timeout(WAIT, self.fired.recv()).await?.as_deref() == Some(id),
            "missing accepted timer receipt"
        );
        let send = self.client.raise_event(id, "proceed", Some(json!("go")));
        match caller {
            Some(ctx) => ctx.scope_async(send).await,
            None => send.await,
        }
    }
}

async fn serve<T>(
    mut registry: TaskRegistry,
    policy: VersionPolicy,
    log: Option<&Log>,
    case: impl AsyncFnOnce(&mut Session) -> Result<T>,
) -> Result<T> {
    let _exclusive = isolate().await;
    let mut io = timeout(WAIT, emulator()).await??;
    let mut client = timeout(WAIT, emulator()).await??;
    let trace = log.map(|log| GoTracer::new(log.sink())).unwrap_or_default();
    client.set_tracer(trace.client());
    let snapshot = registry.snapshot();
    fn key(r: &Registration) -> (&str, &str) {
        (&r.name, &r.version)
    }
    let orchestrations: Vec<_> = snapshot.orchestrators.iter().map(key).collect();
    let activities: Vec<_> = snapshot.activities.iter().map(key).collect();
    let entities: Vec<_> = snapshot.entities.iter().map(String::as_str).collect();
    let mut options = WorkerOptions {
        orchestrations: 1,
        activities: 1,
        entities: 1,
        selection: Selection::Automatic,
        policy: policy.clone(),
        ..Default::default()
    };
    if registry.has_orchestrator(ScheduleOperation::NAME, "") {
        options
            .capabilities
            .push(wire::WorkerCapability::ScheduledTasks.into());
    }
    let subscription = options.prepare(Registry {
        orchestrations: &orchestrations,
        activities: &activities,
        entities: &entities,
    })?;
    let entity = if entities.is_empty() {
        None
    } else {
        let worker = EntityWorker::new(std::mem::take(&mut registry.entities))?;
        Some(if let Some(log) = log {
            worker.with_tracing(EntityTracer::new(log.sink()))
        } else {
            worker
        })
    };
    let mut executor = registry.executor();
    executor.policy = policy;
    let observe_timer = registry.has_orchestrator("Parent", "");
    let (timer, fired) = mpsc::channel(1);
    let mut session = Session {
        client,
        owned: Vec::new(),
        fired,
    };
    let (run, handle) = worker_run();
    let limits = WorkerLimits::default();
    let worker_id = Uuid::new_v4().to_string();
    let worker = Box::pin(run.run(
        &mut io,
        async |io| {
            io.open(&worker_id, subscription.request(), Default::default())
                .await
        },
        async |stream| {
            Client::receive(stream, Default::default())
                .await?
                .context("worker stream closed")
        },
        async |io, item: wire::WorkItem| {
            let token = item.completion_token;
            match item.request.context("empty delivery")? {
                Request::HealthPing(_) => (),
                Request::OrchestratorRequest(req) => {
                    let req = WorkerIo::history(io, req, limits, Default::default()).await?;
                    let fired = req
                        .new_events
                        .iter()
                        .any(|row| matches!(row.event_type, Some(Event::TimerFired(_))))
                        .then(|| req.instance_id.clone());
                    let pending = trace.prepare_registered(
                        &executor,
                        req,
                        token,
                        limits.completion_bytes(),
                    )?;
                    io.settle(Settlement::Orchestration(pending.response().clone()))
                        .await?;
                    let _ = pending.accepted();
                    if observe_timer && let Some(id) = fired {
                        timer.try_send(id)?;
                    }
                }
                Request::ActivityRequest(req) => {
                    let response = trace.registered_activity(
                        &executor,
                        req,
                        token,
                        limits.completion_bytes(),
                    )?;
                    io.settle(Settlement::Activity(response)).await?;
                }
                Request::EntityRequestV2(req) => {
                    let (result, delivery) = entity
                        .as_ref()
                        .context("unexpected entity")?
                        .prepare_v2(req, &token, limits.completion_bytes())
                        .await?;
                    delivery
                        .submit(
                            result,
                            |r| async move { io.settle(Settlement::Entity(r)).await },
                        )
                        .await?;
                }
                Request::EntityRequest(_) => bail!("expected V2 entity routing"),
            }
            Ok(true)
        },
        async |io, item: wire::WorkItem| {
            if !matches!(item.request, Some(Request::HealthPing(_))) {
                io.settle(Settlement::Abandon(item)).await?;
            }
            Ok(())
        },
    ));
    let manage = async {
        let outcome = timeout(BUDGET, case(&mut session))
            .await
            .context("scenario deadline")
            .and_then(|r| r);
        let cleanup =
            cleanup_owned(&mut session.client, &session.owned, &[], WAIT, async || {}).await;
        handle.stop();
        finish_cleanup(outcome, cleanup)
    };
    let (drive, result) =
        timeout(BUDGET + WAIT + WAIT, async { tokio::join!(worker, manage) }).await?;
    drive?;
    ensure!(handle.wait().await == WorkerExit::Drained);
    result
}
