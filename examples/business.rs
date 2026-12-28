//! Prove one made-up order process with real worker processes.
//!
//! The controller starts, kills and drains separate worker processes and reads
//! the result back from the scheduler. It accepts the Microsoft emulator or one
//! empty test hub on the Azure service. Read managed-proof.md before a run on
//! the service.
//!
//! Failure modes that this proof must reject:
//!
//! 1. A killed worker loses its activity, or the next worker starts the order again.
//! 2. A failed last step leaves an earlier step in place, or the rollback runs
//!    in the wrong order or two times.
//! 3. The child workflow, the timer or the approval belongs to another order.
//! 4. Several workers on one hub run the same activity, or one worker takes all.
//! 5. A new version changes an order that waits on the old version.
//! 6. A timer that ends while no worker runs is lost, starts again or fires early.
//! 7. A drained worker leaves an activity behind, or another worker repeats it.
//! 8. A failed token refresh stops a worker that still has a valid token.
//! 9. Two programs on one hub take work from each other.
//! 10. A fixed ID stays blocked after its instance ended, or a running
//!     instance loses its ID to a new start.
//! 11. An event is lost when a workflow continues as new. A step that loses a
//!     race against a timer blocks the workflow or loses its result.
//! 12. A worker stops, or stays silent, after its stream broke.

#[path = "business/access.rs"]
mod access;
#[path = "business/fleet.rs"]
mod fleet;
#[path = "business/order.rs"]
mod order;
#[path = "business/phases.rs"]
mod phases;

use access::{Access, Target};
use anyhow::{Context as _, Result, bail, ensure};
use std::{env, path::PathBuf, time::Duration};

fn setting(name: &str) -> Result<String> {
    env::var(name)
        .ok()
        .with_context(|| format!("missing {name}"))
}

/// Every target and sign-in is explicit. There is no default.
fn target(args: &[String]) -> Result<(Target, PathBuf)> {
    Ok(match args {
        [mode, port, hub, out] if mode == "--emulator" => (
            Target {
                endpoint: port.parse::<u16>()?.to_string(),
                hub: hub.clone(),
                access: Access::Emulator,
            },
            out.into(),
        ),
        [mode, out] if mode == "--azure-cli" || mode == "--managed-identity" => {
            let target = Target {
                endpoint: setting("DTS_PROOF_ENDPOINT")?,
                hub: setting("DTS_PROOF_HUB")?,
                access: if mode == "--azure-cli" {
                    Access::AzureCli
                } else {
                    Access::ManagedIdentity
                },
            };
            target.confirm(&setting("DTS_PROOF_CONFIRM")?)?;
            (target, out.into())
        }
        _ => bail!(
            "expected --emulator PORT HUB OUT, --azure-cli OUT, --managed-identity OUT or --worker SPEC"
        ),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if let [mode, spec] = args.as_slice()
        && mode == "--worker"
    {
        return order::work(serde_json::from_str(spec)?).await;
    }
    let (target, out) = target(&args)?;
    let evidence = tokio::time::timeout(Duration::from_secs(1500), phases::run(target, out))
        .await
        .context("the proof passed its time limit")??;
    println!("{}", serde_json::to_string_pretty(&evidence)?);
    ensure!(evidence["passed"] == true, "the proof failed");
    Ok(())
}
