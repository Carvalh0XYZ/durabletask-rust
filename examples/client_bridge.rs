// Loopback-only ABI for running the upstream Python tests with a Rust client.
use anyhow::{Context, Result, bail};
use durabletask::{Client, start_request};
use prost::Message;
use serde_json::Value;
use std::{
    io::{self, Write},
    time::Duration,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let input: Value = serde_json::from_reader(io::stdin())?;
    let text = |key: &str| input[key].as_str().context("missing string argument");
    let mut client = Client::emulator(text("port")?.parse()?, "rustclient").await?;
    let id = text("id")?;
    let data = input.get("data").cloned();
    let timeout = Duration::from_secs(input["timeout"].as_u64().unwrap_or(30));
    let recursive = input["recursive"].as_bool().unwrap_or(true);
    let state = match text("operation")? {
        "start" => {
            let req = start_request(id, text("name")?, input["version"].as_str(), data)?;
            print!("{}", client.schedule(req).await?);
            None
        }
        "get" => client.get(id, true).await?,
        "wait" => Some(client.wait(id, timeout).await?),
        "started" => Some(client.wait_started(id, timeout).await?),
        "event" => {
            client.raise_event(id, text("name")?, data).await?;
            None
        }
        "terminate" => {
            client.terminate(id, data, recursive).await?;
            None
        }
        "purge" => {
            client.purge(id, recursive).await?;
            None
        }
        "restart" => {
            print!(
                "{}",
                client
                    .restart(id, input["new_id"].as_bool().context("new_id required")?)
                    .await?
            );
            None
        }
        _ => bail!("unsupported client operation"),
    };
    if let Some(state) = state {
        io::stdout().write_all(&state.encode_to_vec())?;
    }
    Ok(())
}
