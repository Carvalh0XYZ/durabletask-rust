use super::*;
use durabletask::tracing::{Span, SpanContext, SpanKind, SpanStatus, attribute};
use std::sync::Mutex;

type Records = Vec<(Span, Vec<SpanContext>)>;

fn traced() -> (LocalHost, Arc<Mutex<Records>>) {
    let mut host = LocalHost::default();
    let records = Arc::new(Mutex::new(Vec::new()));
    let log = records.clone();
    host.set_tracing(move |span, links| log.lock().unwrap().push((span.clone(), links.to_vec())));
    (host, records)
}

fn server<'a>(log: &'a Records, name: &str, status: &str) -> &'a Span {
    let mut found = log.iter().map(|(s, _)| s).filter(|s| {
        s.name == name
            && s.kind == SpanKind::Server
            && s.attributes
                .get(attribute::STATUS)
                .is_some_and(|v| v == status)
    });
    let span = found
        .next()
        .unwrap_or_else(|| panic!("missing {name} {status}"));
    assert!(found.next().is_none());
    span
}

#[test]
fn caller_decision_reaches_registered_activity() -> Result<()> {
    for sampled in [false, true] {
        let (mut h, records) = traced();
        let mut r = TaskRegistry::default();
        let seen = Arc::new(Mutex::new(None));
        let actual = seen.clone();
        r.add_activity(
            "Step",
            "",
            Some(Box::new(move |_, _| {
                *actual.lock().unwrap() = SpanContext::current();
                Ok(json!(42))
            })),
        )?;
        r.add_orchestrator(
            "Work",
            "",
            &["Step"],
            Some(Box::new(|o, _| {
                o.context
                    .call_activity("Step", &ActivityCall::default(), None)
            })),
        )?;
        let caller = SpanContext::try_from(&TraceContext {
            trace_parent: format!(
                "00-0a010000000000000000000000000000-0b01000000000000-0{}",
                u8::from(sampled)
            ),
            trace_state: Some("vendor=value".into()),
            ..Default::default()
        })?;
        caller.scope(|| start(&mut h, "root", "Work", Value::Null));
        h.drive(&r.executor(), 6)?;
        assert_eq!(output(&h, "root"), json!(42));
        let context = seen.lock().unwrap().clone().unwrap();
        assert_eq!(context.trace_id(), caller.trace_id());
        assert_eq!(context.is_sampled(), sampled);
        assert_eq!(context.trace_state(), Some("vendor=value"));
        let spans = records.lock().unwrap();
        if sampled {
            let work = server(&spans, "orchestration:Work", "Completed");
            assert_eq!(work.parent.as_ref().unwrap().span_id(), caller.span_id());
            assert_eq!(work.context.trace_id(), caller.trace_id());
            assert_eq!(
                server(&spans, "activity:Step", "Completed")
                    .context
                    .span_id(),
                context.span_id()
            );
        } else {
            assert!(spans.is_empty());
        }
    }
    Ok(())
}

#[test]
fn retained_schedule_links_to_recovery_without_reparenting_work() -> Result<()> {
    for child in [false, true] {
        let (mut h, records) = traced();
        let mut r = TaskRegistry::default();
        let repaired = repairable_activity(&mut r)?;
        r.add_activity("Slow", "", Some(Box::new(|_, _| Ok(json!("kept")))))?;
        r.add_orchestrator(
            "SlowChild",
            "",
            &["Slow"],
            Some(Box::new(|o, _| {
                o.context
                    .call_activity("Slow", &ActivityCall::default(), None)
            })),
        )?;
        r.add_orchestrator(
            "Waiting",
            "",
            &["Flaky", "Slow"],
            Some(Box::new(move |o, _| {
                let mut tasks = o.concurrent_tasks()?;
                let pending = if child {
                    tasks.child(
                        "SlowChild",
                        &ChildOptions {
                            instance_id: Some("pending-child".into()),
                            ..Default::default()
                        },
                    )?
                } else {
                    tasks.activity("Slow", &ActivityCall::default())?
                };
                let flaky = tasks.activity("Flaky", &ActivityCall::default())?;
                tasks.wait(flaky)?;
                tasks.wait(pending)
            })),
        )?;
        let executor = r.executor();
        start(&mut h, "parent", "Waiting", Value::Null);
        h.drive(&executor, if child { 2 } else { 1 })?;
        let a = h.lease_activity(1).unwrap();
        let b = h.lease_activity(2).unwrap();
        let (slow, flaky) = if activity(&a).name == "Slow" {
            (a, b)
        } else {
            (b, a)
        };
        assert_eq!(activity(&slow).name, "Slow");
        let failed = h.run_activity(&executor, flaky)?;
        h.complete_activity(failed).unwrap();
        h.drive(&executor, 4)?;
        let old = h.instance("parent").unwrap();
        assert_eq!(old.status, S::Failed);
        let original = old.execution().to_owned();
        repaired.store(true, Ordering::SeqCst);
        h.rewind("parent", "dependency repaired").unwrap();
        h.drive(&executor, 8)?;
        let latest = h.instance("parent").unwrap();
        assert_ne!(latest.execution(), original);
        assert_eq!(latest.status, S::Running);
        let kept = h.run_activity(&executor, slow)?;
        h.complete_activity(kept).unwrap();
        h.drive(&executor, 8)?;
        assert_eq!(output(&h, "parent"), json!("kept"));
        let spans = records.lock().unwrap();
        let first = server(&spans, "orchestration:Waiting", "Failed");
        let recovery = server(&spans, "orchestration:Waiting", "Completed");
        assert_ne!(first.context.trace_id(), recovery.context.trace_id());
        let name = if child {
            "orchestration:SlowChild"
        } else {
            "activity:Slow"
        };
        let execution = server(&spans, name, "Completed");
        let mut calls = spans
            .iter()
            .filter(|(s, _)| s.name == name && s.kind == SpanKind::Client);
        let (call, links) = calls.next().unwrap();
        assert!(calls.next().is_none());
        assert_eq!(call.context.trace_id(), first.context.trace_id());
        assert_eq!(call.parent.as_ref(), Some(&first.context));
        let parent = execution.parent.as_ref().unwrap();
        assert_eq!(parent.trace_id(), call.context.trace_id());
        assert_eq!(parent.span_id(), call.context.span_id());
        assert_eq!(execution.context.trace_id(), call.context.trace_id());
        assert_eq!(links.as_slice(), std::slice::from_ref(&recovery.context));
        unique(&spans);
    }
    Ok(())
}

fn unique(records: &Records) {
    let mut ids = std::collections::HashSet::new();
    for (span, _) in records {
        assert!(
            ids.insert(span.context.span_id()),
            "duplicate {}",
            span.name
        );
    }
}

#[test]
fn recursive_repair_renews_only_the_failed_child_attempt() -> Result<()> {
    let (mut h, records) = traced();
    let mut r = TaskRegistry::default();
    let repaired = repairable_activity(&mut r)?;
    r.add_orchestrator(
        "Child",
        "",
        &["Flaky"],
        Some(Box::new(|o, _| {
            o.context
                .call_activity("Flaky", &ActivityCall::default(), None)
        })),
    )?;
    r.add_orchestrator(
        "Parent",
        "",
        &[],
        Some(Box::new(|o, _| {
            o.call_child(
                "Child",
                &ChildOptions {
                    instance_id: Some("traced-child".into()),
                    ..Default::default()
                },
                None,
            )
        })),
    )?;
    start(&mut h, "parent", "Parent", Value::Null);
    h.drive(&r.executor(), 10)?;
    assert_eq!(h.instance("parent").unwrap().status, S::Failed);
    repaired.store(true, Ordering::SeqCst);
    h.rewind("parent", "repair").unwrap();
    h.drive(&r.executor(), 14)?;
    assert_eq!(output(&h, "parent"), Value::Null);
    let spans = records.lock().unwrap();
    let parent = server(&spans, "orchestration:Parent", "Completed");
    let child = server(&spans, "orchestration:Child", "Completed");
    let calls: Vec<_> = spans
        .iter()
        .filter(|(s, _)| s.name == "orchestration:Child" && s.kind == SpanKind::Client)
        .collect();
    assert_eq!(calls.len(), 2);
    let (attempt, _) = calls[0];
    let (recovery, links) = calls[1];
    assert!(matches!(attempt.status, SpanStatus::Error(_)));
    assert_eq!(recovery.status, SpanStatus::Unset);
    assert_eq!(child.context.trace_id(), attempt.context.trace_id());
    assert_eq!(
        child.parent.as_ref().unwrap().span_id(),
        attempt.context.span_id()
    );
    assert_eq!(recovery.context.trace_id(), attempt.context.trace_id());
    assert_ne!(attempt.context.span_id(), recovery.context.span_id());
    assert_eq!(links.as_slice(), std::slice::from_ref(&parent.context));
    unique(&spans);
    Ok(())
}

#[test]
fn entity_server_reports_the_bounded_worker_failure() -> Result<()> {
    let (mut h, records) = traced();
    let mut r = TaskRegistry::default();
    r.add_entity(
        "large",
        Some(Box::new(|_| Ok(Some(json!("x".repeat(5 << 20)))))),
    )?;
    r.add_orchestrator(
        "CallLarge",
        "",
        &[],
        Some(Box::new(|o, _| {
            let mut tasks = o.concurrent_tasks()?;
            let task = tasks.entity(&EntityId::new("large", "a")?, "get", None)?;
            match tasks.wait(task) {
                Ok(_) => bail!("oversized response reached the workflow"),
                Err(err) => match entity_call_failure(&err) {
                    Some(f) => Ok(json!(f.error_type)),
                    None => Err(err),
                },
            }
        })),
    )?;
    start(&mut h, "root", "CallLarge", Value::Null);
    h.drive(&r.executor(), 5)?;
    assert_eq!(output(&h, "root"), json!("EntityResultTooLarge"));
    let spans = records.lock().unwrap();
    let mut calls = spans
        .iter()
        .filter(|(s, _)| s.name == "entity:large:get" && s.kind == SpanKind::Server);
    let (call, _) = calls.next().unwrap();
    assert!(calls.next().is_none());
    let SpanStatus::Error(message) = &call.status else {
        panic!("worker failure was lost")
    };
    assert!(message.contains("worker completion bound"));
    assert!(message.len() <= 1024);
    Ok(())
}
