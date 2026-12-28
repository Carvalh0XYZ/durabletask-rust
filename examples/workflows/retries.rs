//! Retry a simulated dependency outage. Only the activity owns mutable state.
use super::{output, start, take_state};
use anyhow::{Context as _, Result, ensure};
use durabletask::{
    local_host::LocalHost,
    retry_policy::RetryPolicy,
    task_registry::TaskRegistry,
    wire::{OrchestrationStatus, history_event::EventType},
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const UNAVAILABLE: &str = "inventory temporarily unavailable";
const INVALID: &str = "invalid inventory request";
const LIMIT: usize = 5;

pub(super) fn run(outages: usize, rejected: bool) -> Result<Value> {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let mut tasks = TaskRegistry::default();
    tasks.add_activity(
        "ReserveInventory",
        "",
        Some(Box::new(move |_, input| {
            let attempt = counter.fetch_add(1, Ordering::Relaxed) + 1;
            ensure!(
                input["quantity"].as_u64().is_some_and(|n| n > 0),
                "{INVALID}"
            );
            ensure!(attempt > outages, "{UNAVAILABLE}");
            Ok(json!({"sku":input["sku"],"attempt":attempt}))
        })),
    )?;
    tasks.add_orchestrator(
        "Reserve",
        "",
        &["ReserveInventory"],
        Some(Box::new(|workflow, input| {
            // The registry records ordinary activity errors as RustError. Only
            // the known temporary condition is eligible for another attempt.
            let policy = RetryPolicy {
                max_attempts: LIMIT as i64,
                initial_retry_interval_ns: 100_000_000,
                max_retry_interval_ns: 100_000_000,
                backoff_coefficient: 1.0,
                retry_timeout_ns: 10_000_000_000,
                handle: Some(Arc::new(|ctx| {
                    ctx.last_failure.is_error_type("RustError")
                        && ctx.last_failure.error_message == UNAVAILABLE
                })),
            };
            workflow.call_activity("ReserveInventory", &input, Some(&policy))
        })),
    )?;
    let mut host = LocalHost::default();
    let id = start(
        &mut host,
        "Reserve",
        json!({"sku":"sensor","quantity":if rejected {0} else {1}}),
    )?;
    host.drive_virtual(&tasks.executor(), 32)?;
    let history = &host.instance(&id).context("missing inventory run")?.history;
    let timers = history
        .iter()
        .filter(|e| matches!(e.event_type, Some(EventType::TimerCreated(_))))
        .count();
    let state = take_state(&mut host, &id)?;
    let attempts = attempts.load(Ordering::Relaxed);
    let expected = if rejected {
        1
    } else {
        outages.min(LIMIT - 1) + 1
    };
    ensure!(
        attempts == expected && timers + 1 == attempts,
        "unexpected attempts or retry timers"
    );
    let result = if rejected || outages >= LIMIT {
        ensure!(
            state.orchestration_status() == OrchestrationStatus::Failed,
            "expected durable failure"
        );
        let failure = state.failure_details.context("missing final failure")?;
        ensure!(
            failure
                .error_message
                .contains(if rejected { INVALID } else { UNAVAILABLE }),
            "unexpected failure: {failure}"
        );
        if rejected { "rejected" } else { "exhausted" }
    } else {
        let reservation = output(&state)?;
        ensure!(
            reservation["sku"] == "sensor" && reservation["attempt"] == attempts,
            "unexpected reservation"
        );
        "recovered"
    };
    Ok(json!({"attempts":attempts,"retryTimers":timers,"result":result}))
}

pub(super) fn demo() -> Result<Value> {
    Ok(json!({"temporary":run(2,false)?,"invalid":run(0,true)?,"persistent":run(8,false)?}))
}
