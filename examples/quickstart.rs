//! Run one timer and one word-count activity on a disposable local DTS emulator.

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{Client, Context, Progress, Retry, Workflow, wire::OrchestrationStatus};
use serde_json::{Value, json};
use std::{env, time::Duration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const SAMPLE: &str = "A durable timer survives a worker restart.";
const ACTIVITY: &str = "CountWords";

struct WordCount;

impl Workflow for WordCount {
    const NAME: &'static str = "WordCount";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[ACTIVITY];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        // Replay uses the recorded deadline. Propagate suspension with `?`.
        ctx.set_status(json!("waiting"));
        ctx.timer(Duration::from_secs(1))?;
        let count = ctx.activity(
            ACTIVITY,
            input,
            Retry {
                attempts: 1,
                delay: Duration::ZERO,
            },
        )?;
        ctx.set_status(json!("counted"));
        Ok(count)
    }

    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        ensure!(name == ACTIVITY, "unknown activity");
        let text = input.as_str().context("expected a string")?;
        let words = text.split_whitespace().count();
        ensure!(words > 0, "text contains no words");
        Ok(json!(words))
    }
}

async fn ready_client(port: u16, hub: &str, id: &str) -> Result<Client> {
    // Docker can publish the port before the emulator serves the hub.
    let probe = || async {
        let mut client = Client::emulator(port, hub).await?;
        let exists = client.get(id, false).await?.is_some();
        Ok::<_, anyhow::Error>((client, exists))
    };
    let mut retries = 40;
    loop {
        match probe().await {
            Ok((client, exists)) => {
                ensure!(!exists, "instance already exists");
                return Ok(client);
            }
            Err(error) if retries == 0 => {
                return Err(error).context("loopback emulator did not become ready");
            }
            Err(_) => {
                retries -= 1;
                sleep(Duration::from_millis(250)).await;
            }
        }
    }
}

async fn run(port: u16, hub: &str, text: &str) -> Result<()> {
    let id = Uuid::new_v4().simple().to_string();
    let mut client = ready_client(port, hub, &id).await?;
    let started = client
        .start(&id, WordCount::NAME, WordCount::VERSION, json!(text))
        .await
        .context("could not start the workflow")?;
    ensure!(started == id, "unexpected instance ID at start");

    let mut saw_timer = false;
    let mut saw_activity = false;
    let (run, handle) = durabletask::worker_drain::worker_run();
    client
        .work_with_control(
            &id,
            &WordCount,
            Default::default(),
            Some(Default::default()),
            run,
            |progress| {
                saw_timer |= progress == Progress::Timer;
                saw_activity |= progress == Progress::Activity;
                !matches!(progress, Progress::Completed)
            },
        )
        .await
        .context("worker stopped before terminal acknowledgement")?;

    ensure!(
        handle.wait().await == durabletask::worker_drain::WorkerExit::Drained,
        "worker did not drain"
    );
    // A failed workflow also produces Progress::Completed.
    let state = client
        .wait(&id, Duration::from_secs(10))
        .await
        .context("could not read the terminal state")?;
    ensure!(
        state.instance_id == id && state.name == WordCount::NAME,
        "unexpected workflow in terminal state"
    );
    ensure!(
        saw_timer && saw_activity,
        "missing timer or activity acknowledgement"
    );
    if state.orchestration_status == i32::from(OrchestrationStatus::Failed) {
        let failure = state
            .failure_details
            .context("workflow ended without a result")?;
        bail!("workflow failed ({})", failure.error_message);
    }
    ensure!(
        state.orchestration_status == i32::from(OrchestrationStatus::Completed),
        "unexpected terminal status {}",
        state.orchestration_status
    );
    ensure!(text == SAMPLE, "blank input unexpectedly succeeded");
    ensure!(
        state.decode_custom_status::<String>()?.as_deref() == Some("counted"),
        "unexpected custom status"
    );
    let words = state
        .decode_output::<u64>()?
        .context("missing word count")?;
    ensure!(words == 7, "expected 7 words, got {words}");
    println!("WordCount completed with {words} words");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [port, hub, options @ ..] = args.as_slice() else {
        bail!("usage: quickstart PORT HUB [--fail-activity]");
    };
    let port = port.to_str().context("invalid port")?.parse::<u16>()?;
    ensure!(port != 0, "port must be positive");
    let hub = hub.to_str().context("invalid hub")?;
    ensure!(
        hub.strip_prefix("quick").is_some_and(|suffix| {
            suffix.len() == 16 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        }),
        "expected quick followed by 16 hexadecimal digits"
    );
    let text = match options {
        [] => SAMPLE,
        [flag] if flag == "--fail-activity" => " ",
        _ => bail!("usage: quickstart PORT HUB [--fail-activity]"),
    };
    timeout(Duration::from_secs(45), run(port, hub, text))
        .await
        .context("quickstart timed out after 45 seconds")?
}
