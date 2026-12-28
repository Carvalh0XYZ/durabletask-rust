//! Host-raised events, typed event channels, delivery between instances and a timeout.
use super::{local, output, start, take_state};
use anyhow::{Context as _, Result, ensure};
use durabletask::{
    local_host::LocalHost, task_cancel::Scopes, task_registry::TaskRegistry,
    wire::OrchestrationStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    index: usize,
    label: String,
}

#[derive(Serialize, Deserialize)]
struct Signal {
    from: String,
    message: String,
}

pub(super) fn checkpoints(items: &[(usize, &str)], stop: bool) -> Result<Value> {
    let mut tasks = TaskRegistry::default();
    tasks.add_orchestrator(
        "Checkpoints",
        "",
        &[],
        Some(Box::new(|workflow, input| {
            let count: usize = serde_json::from_value(input)?;
            let mut scope = Scopes::new(workflow.context)?;
            let root = scope.root();
            let channel = scope.channel::<Checkpoint>("Checkpoint")?;
            let stop = scope.listen(&root, "Stop")?;
            let mut seen = Vec::new();
            for expected in 1..=count {
                // Stop is observed between checkpoints. It never interrupts a receive.
                if scope.is_completed(&stop)? {
                    break;
                }
                let checkpoint = scope.receive(&root, &channel)?;
                ensure!(checkpoint.index == expected, "checkpoint out of order");
                seen.push(format!("{:02}:{}", checkpoint.index, checkpoint.label));
            }
            Ok(json!(seen))
        })),
    )?;
    let mut host = LocalHost::default();
    let id = start(&mut host, "Checkpoints", json!(items.len()))?;
    let executor = tasks.executor();
    host.drive(&executor, 1)?;
    if stop {
        local(host.raise(&id, "Stop", None))?;
        host.drive(&executor, 1)?;
        ensure!(
            local(host.metadata(&id))?.orchestration_status() == OrchestrationStatus::Running,
            "stop interrupted a checkpoint"
        );
    }
    for &(index, label) in items.iter().take(if stop { 1 } else { items.len() }) {
        local(host.raise(
            &id,
            "Checkpoint",
            Some(json!({"index":index,"label":label})),
        ))?;
    }
    host.drive(&executor, 8)?;
    output(&take_state(&mut host, &id)?)
}

pub(super) fn run(name: &str) -> Result<Value> {
    let mut tasks = TaskRegistry::default();
    tasks.add_orchestrator(
        "Greet",
        "",
        &[],
        Some(Box::new(|workflow, _| {
            let (_, value) = workflow
                .context
                .wait_any_event(&["Name"], Duration::from_secs(30))?
                .context("name timed out")?;
            let name = value.as_str().context("expected a name")?;
            ensure!(!name.trim().is_empty(), "empty name");
            Ok(json!(format!("Hello, {name}!")))
        })),
    )?;
    tasks.add_orchestrator(
        "Receive",
        "",
        &[],
        Some(Box::new(|workflow, _| {
            let mut scope = Scopes::new(workflow.context)?;
            let signal = scope.channel::<Signal>("Forwarded")?;
            let root = scope.root();
            Ok(serde_json::to_value(scope.receive(&root, &signal)?)?)
        })),
    )?;
    tasks.add_orchestrator(
        "Forward",
        "",
        &[],
        Some(Box::new(|workflow, input| {
            let target = input["target"].as_str().context("missing destination")?;
            let signal: Signal = serde_json::from_value(input["signal"].clone())?;
            workflow
                .context
                .go_send_event(target, "Forwarded", &signal)?;
            workflow.context.timer(Duration::from_millis(100))?;
            Ok(json!("sent"))
        })),
    )?;
    tasks.add_orchestrator(
        "Timeout",
        "",
        &[],
        Some(Box::new(|workflow, _| {
            let delivery = workflow
                .context
                .wait_any_event(&["Never"], Duration::from_secs(1))?;
            ensure!(delivery.is_none(), "unexpected delivery");
            Ok(json!("timeout-observed"))
        })),
    )?;
    let executor = tasks.executor();
    let mut host = LocalHost::default();
    let greet = start(&mut host, "Greet", Value::Null)?;
    let receiver = start(&mut host, "Receive", Value::Null)?;
    let timeout = start(&mut host, "Timeout", Value::Null)?;
    host.drive(&executor, 8)?;
    local(host.raise(&greet, "Name", Some(json!(name))))?;
    let signal = json!({"from":"sender","message":"approved"});
    let sender = start(
        &mut host,
        "Forward",
        json!({"target":receiver,"signal":signal}),
    )?;
    host.drive(&executor, 8)?;
    let greeting = output(&take_state(&mut host, &greet)?)?;
    let forwarded = output(&take_state(&mut host, &receiver)?)?;
    ensure!(
        greeting == format!("Hello, {name}!") && forwarded == signal,
        "unexpected event result"
    );
    // Advance the scheduler, not the wall clock. The sender completes at
    // 100 ms. The independent one-second timeout must still be pending.
    local(host.advance_to(prost_types::Timestamp {
        seconds: 0,
        nanos: 999_000_000,
    }))?;
    host.drive(&executor, 8)?;
    ensure!(
        output(&take_state(&mut host, &sender)?)? == "sent",
        "sender did not finish"
    );
    ensure!(
        local(host.metadata(&timeout))?.orchestration_status() == OrchestrationStatus::Running,
        "early timeout"
    );
    host.drive_virtual(&executor, 8)?;
    let timeout = output(&take_state(&mut host, &timeout)?)?;
    ensure!(timeout == "timeout-observed", "timeout missing");
    let items = [(1, "received"), (2, "validated"), (3, "approved")];
    let ordered = checkpoints(&items, false)?;
    let stopped = checkpoints(&items, true)?;
    ensure!(
        ordered == json!(["01:received", "02:validated", "03:approved"])
            && stopped == json!(["01:received"]),
        "checkpoint boundary mismatch"
    );
    Ok(
        json!({"greeting":greeting,"forwarded":forwarded,"checkpoints":ordered,"stopped":stopped,"timeout":timeout}),
    )
}
