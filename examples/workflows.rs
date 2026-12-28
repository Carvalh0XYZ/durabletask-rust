//! Run with `cargo run --offline --locked --example workflows -- all Taylor`.
//! Select retries, parallel or externalevents instead of all to run one scenario.
//! Each run owns its task registry and in-memory host. Timers use logical time.
//! Adapted from Microsoft durabletask-go samples (Apache-2.0, licenses/go.txt).

#[path = "workflows/events.rs"]
mod events;
#[path = "workflows/parallel.rs"]
mod parallel;
#[path = "workflows/retries.rs"]
mod retries;
#[cfg(test)]
#[path = "workflows/scenarios.rs"]
mod scenarios;

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    local_host::LocalHost,
    start_request,
    wire::OrchestrationState,
    worker_sessions::{require_completed, sample_instance_id},
};
use serde_json::{Value, json};

fn local<T>(result: Result<T, tonic::Code>) -> Result<T> {
    result.map_err(|code| anyhow::anyhow!("local host returned {code:?}"))
}

fn start(host: &mut LocalHost, name: &str, input: Value) -> Result<String> {
    let id = sample_instance_id(name);
    local(host.start(start_request(&id, name, None, Some(input))?))?;
    Ok(id)
}

fn take_state(host: &mut LocalHost, id: &str) -> Result<OrchestrationState> {
    let state = local(host.metadata(id))?;
    ensure!(
        state.orchestration_status().is_complete(),
        "workflow still pending"
    );
    local(host.purge(id))?;
    ensure!(host.instance(id).is_none(), "workflow was not purged");
    Ok(state)
}

fn output(state: &OrchestrationState) -> Result<Value> {
    if let Some(failure) = &state.failure_details {
        bail!("workflow failed: {failure}");
    }
    let raw = require_completed(Some(state))?
        .output
        .as_deref()
        .context("missing result")?;
    Ok(serde_json::from_str(raw)?)
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let selection = args.next().unwrap_or_else(|| "all".into());
    let name = args.next();
    ensure!(
        args.next().is_none()
            && (name.is_none() || matches!(selection.as_str(), "all" | "externalevents")),
        "usage: workflows [all|retries|parallel|externalevents] [name]"
    );
    let name = name.as_deref().unwrap_or("Taylor");
    let proof = match selection.as_str() {
        "retries" => retries::demo()?,
        "parallel" => parallel::demo()?,
        "externalevents" => events::run(name)?,
        "all" => json!({
            "retries": retries::demo()?,
            "externalevents": events::run(name)?,
            "parallel": parallel::demo()?,
        }),
        _ => bail!("choose all, retries, parallel or externalevents"),
    };
    println!(
        "{}",
        json!({"localWorkflowProof": proof, "scenario":selection})
    );
    Ok(())
}
