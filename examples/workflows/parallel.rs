//! Race two timers, register all activities, then collect their outcomes in input order.
use super::{local, output, start, take_state};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    local_host::LocalHost, task_cancel::Scopes, task_registry::TaskRegistry,
    wire::work_item::Request,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};

#[derive(Serialize, Deserialize)]
struct Update {
    id: String,
    version: u32,
    blocked: bool,
}

pub(super) fn run(devices: &[(&str, bool)], version: u32) -> Result<Value> {
    let mut registry = TaskRegistry::default();
    registry.add_activity(
        "UpdateDevice",
        "",
        Some(Box::new(|_, input| {
            let update: Update = serde_json::from_value(input)?;
            // A policy refusal is an expected result. Other devices can still update.
            let (status, applied) = if update.blocked {
                ("blocked-by-policy", 0)
            } else {
                ("updated", update.version)
            };
            Ok(json!({"deviceId":update.id,"status":status,"appliedVersion":applied}))
        })),
    )?;
    registry.add_orchestrator(
        "UpdateDevices",
        "",
        &["UpdateDevice"],
        Some(Box::new(|workflow, input| {
            let updates: Vec<Update> = serde_json::from_value(input)?;
            let mut ids = BTreeSet::new();
            ensure!(!updates.is_empty(), "missing devices");
            for update in &updates {
                ensure!(ids.insert(&update.id), "duplicate device {}", update.id);
            }
            let mut scope = Scopes::new(workflow.context)?;
            let root = scope.root();
            let slow_branch = scope.child(&root)?;
            let fast = scope.timer(&root, Duration::from_secs(1))?;
            let slow = scope.timer(&slow_branch, Duration::from_secs(3))?;
            let winner = scope.when_any(&[fast, slow])?;
            if winner == 0 {
                scope.cancel(&slow_branch)?;
            }
            let pending = updates
                .iter()
                .map(|device| scope.start_typed_activity(&root, "UpdateDevice", device))
                .collect::<Result<Vec<_>>>()?;
            let mut results = Vec::with_capacity(pending.len());
            let mut updated = Vec::new();
            let mut failed = Vec::new();
            for task in pending {
                let result = scope.wait(&task)?;
                let id = result["deviceId"]
                    .as_str()
                    .context("missing device ID")?
                    .to_owned();
                match result["status"].as_str() {
                    Some("updated") => updated.push(id),
                    Some("blocked-by-policy") => failed.push(id),
                    _ => bail!("unknown device outcome"),
                }
                results.push(result);
            }
            let winner = if winner == 0 {
                "fast-timer"
            } else {
                "slow-timer"
            };
            Ok(json!({
                "raceWinner": winner,
                "total": results.len(),
                "updated": updated,
                "failed": failed,
                "results": results,
            }))
        })),
    )?;
    let mut host = LocalHost::default();
    let executor = registry.executor();
    let updates = devices
        .iter()
        .map(|&(id, blocked)| Update {
            id: id.into(),
            version,
            blocked,
        })
        .collect::<Vec<_>>();
    let id = start(&mut host, "UpdateDevices", serde_json::to_value(updates)?)?;
    host.drive(&executor, 1)?;
    let state = local(host.metadata(&id))?;
    if state.orchestration_status().is_complete() {
        output(&take_state(&mut host, &id)?)?;
        bail!("device batch finished before the timer race");
    }
    local(host.advance_to(prost_types::Timestamp {
        seconds: 1,
        nanos: 0,
    }))?;
    host.drive(&executor, 1)?;
    // Lease the full batch before running any handler. Finish in reverse to
    // prove that arrival order cannot change the public result order.
    let mut leases = Vec::new();
    while let Some(item) = host.lease_activity(1) {
        leases.push(item);
    }
    let count = leases.len();
    ensure!(
        count == devices.len(),
        "expected all devices in flight, got {count}"
    );
    for item in leases.into_iter().rev() {
        let Some(Request::ActivityRequest(request)) = item.request else {
            bail!("missing activity")
        };
        let mut reply = executor.activity(request)?;
        reply.completion_token = item.completion_token;
        local(host.complete_activity(reply))?;
    }
    host.drive(&executor, 2)?;
    let mut summary = output(&take_state(&mut host, &id)?)?;
    ensure!(
        summary["raceWinner"] == "fast-timer" && summary["total"] == count,
        "unexpected race or batch size"
    );
    for (index, &(device, blocked)) in devices.iter().enumerate() {
        let result = &summary["results"][index];
        ensure!(
            result["deviceId"] == device
                && result["appliedVersion"] == if blocked { 0 } else { version }
                && result["status"]
                    == if blocked {
                        "blocked-by-policy"
                    } else {
                        "updated"
                    },
            "wrong device outcome at index {index}"
        );
    }
    summary["inFlight"] = json!(count);
    Ok(summary)
}

pub(super) fn demo() -> Result<Value> {
    run(
        &[
            ("thermostat-01", false),
            ("door-lock-02", true),
            ("light-03", false),
            ("sensor-04", false),
        ],
        7,
    )
}
