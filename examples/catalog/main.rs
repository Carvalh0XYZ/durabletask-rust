//! Join the pinned Go sample inventory with the SDK's local workflow results.
mod report;

use anyhow::Result;
use std::{fs, path::Path};

fn main() -> Result<()> {
    let inventory = serde_json::from_slice(&fs::read("target/parity/go-samples.json")?)?;
    let proof = serde_json::from_slice(&fs::read("target/parity/local-workflows.json")?)?;
    let rows = report::catalog(Path::new("target/upstream/go/samples"), inventory, &proof)?;
    println!("{}", serde_json::to_string_pretty(&rows)?);
    Ok(())
}
