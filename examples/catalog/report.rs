use anyhow::{Context as _, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

#[derive(Deserialize)]
pub struct Inventory {
    pub listed: Vec<String>,
    pub packages: BTreeMap<String, Vec<String>>,
}

pub fn catalog(
    samples: &Path,
    inventory: Inventory,
    proof: &Value,
) -> Result<BTreeMap<String, Value>> {
    let mut rows = BTreeMap::new();
    for name in inventory.listed {
        ensure!(!rows.contains_key(&name), "duplicate sample {name}");
        ensure!(
            Path::new(&name).file_name() == Some(std::ffi::OsStr::new(&name)),
            "invalid sample directory {name}"
        );
        let readme = samples.join(&name).join("README.md");
        readme
            .metadata()
            .with_context(|| format!("missing instructions for {name}"))?;
        ensure!(
            inventory
                .packages
                .get(&name)
                .is_some_and(|packages| packages.iter().any(|p| p == "main")),
            "no runnable package for {name}"
        );
        rows.insert(name, json!({"instructions": readme}));
    }
    for (name, packages) in inventory.packages {
        ensure!(
            !packages.iter().any(|p| p == "main") || rows.contains_key(&name),
            "unlisted runnable sample {name}"
        );
    }

    ensure!(proof["scenario"] == "all", "run all local workflows");
    let local = &proof["localWorkflowProof"];
    let events = &local["externalevents"];
    ensure!(
        events["greeting"] == "Hello, Taylor!"
            && events["checkpoints"] == json!(["01:received", "02:validated", "03:approved"])
            && events["stopped"] == json!(["01:received"])
            && events["forwarded"] == json!({"from":"sender","message":"approved"})
            && events["timeout"] == "timeout-observed",
        "incomplete externalevents proof"
    );
    let batch = &local["parallel"];
    ensure!(
        batch["inFlight"] == 4
            && batch["raceWinner"] == "fast-timer"
            && batch["updated"] == json!(["thermostat-01", "light-03", "sensor-04"])
            && batch["failed"] == json!(["door-lock-02"]),
        "unexpected parallel outcomes"
    );
    for (case, attempts, outcome) in [
        ("temporary", 3, "recovered"),
        ("invalid", 1, "rejected"),
        ("persistent", 5, "exhausted"),
    ] {
        let receipt = &local["retries"][case];
        ensure!(
            receipt["attempts"] == attempts
                && receipt["retryTimers"] == attempts - 1
                && receipt["result"] == outcome,
            "unexpected retries outcome for {case}"
        );
    }
    for name in ["externalevents", "parallel", "retries"] {
        let row = rows
            .get_mut(name)
            .with_context(|| format!("missing counterpart for {name}"))?;
        row["local"] = local[name].clone();
    }
    Ok(rows)
}
