#[path = "../../examples/catalog/report.rs"]
mod report;

use anyhow::Result;
use report::{Inventory, catalog};
use serde_json::json;
use std::{fs, path::Path};

#[test]
fn go_catalog_matches_runnable_packages_and_local_workflow_outcomes() -> Result<()> {
    let samples = Path::new("target/upstream/go/samples");
    let inventory = serde_json::from_slice(&fs::read("target/parity/go-samples.json")?)?;
    let proof = serde_json::from_slice(&fs::read("target/parity/local-workflows.json")?)?;
    let rows = catalog(samples, inventory, &proof)?;
    assert_eq!(
        rows["externalevents"]["local"]["greeting"],
        "Hello, Taylor!"
    );
    assert_eq!(rows["parallel"]["local"]["failed"], json!(["door-lock-02"]));
    assert_eq!(rows["retries"]["local"]["temporary"]["attempts"], 3);
    assert!(rows["serviceoperations"].get("local").is_none());
    Ok(())
}

#[test]
fn catalog_rejects_drift_in_both_directions_and_incomplete_proof() -> Result<()> {
    let samples = Path::new("target/upstream/go/samples");
    let source = fs::read("target/parity/go-samples.json")?;
    let mut proof: serde_json::Value =
        serde_json::from_slice(&fs::read("target/parity/local-workflows.json")?)?;
    let read = || serde_json::from_slice::<Inventory>(&source);
    let mut duplicate = read()?;
    duplicate.listed.push("parallel".into());
    assert!(
        catalog(samples, duplicate, &proof)
            .unwrap_err()
            .to_string()
            .contains("duplicate")
    );
    let mut unlisted = read()?;
    unlisted.listed.retain(|name| name != "timers");
    assert!(
        catalog(samples, unlisted, &proof)
            .unwrap_err()
            .to_string()
            .contains("timers")
    );
    let mut stale = read()?;
    stale.packages.remove("entity");
    assert!(
        catalog(samples, stale, &proof)
            .unwrap_err()
            .to_string()
            .contains("entity")
    );
    proof["localWorkflowProof"]["retries"]["persistent"]["result"] = json!("recovered");
    assert!(
        catalog(samples, read()?, &proof)
            .unwrap_err()
            .to_string()
            .contains("retries")
    );
    Ok(())
}
