//! Check an isolated UAT target offline or run a separately authorized proof.
//! Read managed-proof.md before enabling this example.

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Context, Progress, Retry, Workflow,
    wire::{OrchestrationState, OrchestrationStatus as Status},
};
use serde_json::{Value, json};
use std::{ffi::OsString, fs, io::ErrorKind, path::Path, time::Duration};

#[cfg(not(test))]
use {
    azure_core::credentials::TokenCredential,
    azure_identity::ManagedIdentityCredential,
    durabletask::{
        Client,
        resilience::WorkerPolicy,
        resource_id::{AsyncCredential, Clock, Options, Prepared, Role, Token},
        start_request,
        worker_drain::{WorkerExit, worker_run},
    },
    std::{
        env,
        io::{self, Write},
        process::ExitCode,
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    },
    uuid::Uuid,
};

#[cfg(not(test))]
const SCOPE: &str = "https://durabletask.io/.default";
const RECORD: &str = "RecordReceipt";
const CONFIRM: &str = "ConfirmReceipt";

/// Validated syntax for an independently approved target.
pub struct Target {
    /// Full scheduler origin.
    pub endpoint: String,
    /// Reserved proof hub.
    pub hub: String,
}

/// The offline branch carries no target to execute.
pub enum Plan {
    /// Local evidence with managed qualification still pending.
    Offline(Value),
    /// A separately confirmed UAT invocation.
    Managed(Target),
}

/// Select a mode without accessing a provider, environment or filesystem.
///
/// # Errors
/// Rejects a missing or extra argument, malformed target or mismatched confirmation.
pub fn parse(
    args: &[OsString],
    endpoint: Option<&str>,
    hub: Option<&str>,
    confirmation: Option<&str>,
) -> Result<Plan> {
    let [mode] = args else {
        bail!("expected one mode")
    };
    let endpoint = endpoint.context("missing endpoint")?;
    let hub = hub.context("missing hub")?;
    let host = endpoint
        .strip_prefix("https://")
        .and_then(|value| value.strip_suffix(".durabletask.io"))
        .context("expected the normal Azure DTS origin")?;
    let (scheduler, region) = host.split_once('.').context("missing scheduler region")?;
    ensure!(
        is_dns_label(scheduler) && is_dns_label(region) && region != "privatelink",
        "invalid regional origin"
    );
    let suffix = hub.strip_prefix("dtsproof").context("test hub required")?;
    ensure!(
        suffix.len() == 12
            && suffix
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "invalid test hub"
    );
    let confirmation = confirmation.context("missing confirmation")?;
    match mode.to_str() {
        Some("--check-uat") if confirmation == format!("check-uat:{endpoint}/{hub}") => {
            Ok(Plan::Offline(json!({
                "mode": "offline",
                "managed_qualification": "pending",
                "managed_calls": 0,
                "target_syntax_valid": true,
                "isolation_verified": false
            })))
        }
        Some("--run-uat") if confirmation == format!("isolated-private-uat:{endpoint}/{hub}") => {
            Ok(Plan::Managed(Target {
                endpoint: endpoint.into(),
                hub: hub.into(),
            }))
        }
        _ => bail!("expected confirmation bound to this mode and target"),
    }
}

/// A bounded sequence of acknowledgements for one worker connection.
pub struct Sequence {
    remaining: &'static [Progress],
    valid: bool,
}

impl Sequence {
    /// Select the required sequence for this worker.
    ///
    /// # Errors
    /// Rejects an intermediate acknowledgement as a stopping point.
    pub fn new(stop: Progress) -> Result<Self> {
        use Progress::{Activity, Completed, Scheduled, Timer, Waiting};
        let remaining: &'static [Progress] = match stop {
            Timer => &[Scheduled, Activity, Timer],
            Waiting => &[Scheduled, Activity, Waiting],
            Completed => &[Completed],
            Scheduled | Activity => bail!("invalid checkpoint"),
        };
        Ok(Self {
            remaining,
            valid: true,
        })
    }

    /// Continue intake only while the observed prefix matches and needs more items.
    #[must_use]
    pub fn observe(&mut self, progress: Progress) -> bool {
        let Some((&expected, rest)) = self.remaining.split_first() else {
            self.valid = false;
            return false;
        };
        self.valid &= expected == progress;
        self.remaining = rest;
        self.valid && !rest.is_empty()
    }

    /// Whether every required acknowledgement arrived in order.
    #[must_use]
    pub fn finished(&self) -> bool {
        self.valid && self.remaining.is_empty()
    }
}

/// Require evidence for one single-instance deletion.
///
/// # Errors
/// Rejects any other count, an incomplete purge or a nonempty readback.
pub fn verify_purge(count: i32, complete: Option<bool>, absent: bool) -> Result<()> {
    ensure!(
        count == 1 && complete != Some(false) && absent,
        "purge unconfirmed"
    );
    Ok(())
}

#[cfg(not(test))]
impl Target {
    fn prepare(&self) -> Result<Prepared<AsyncCredential>> {
        let identity = ManagedIdentityCredential::new(None)?;
        let credential: AsyncCredential = Arc::new(move |scope| {
            let identity = Arc::clone(&identity);
            Box::pin(async move {
                ensure!(scope == SCOPE, "unexpected token scope");
                let access = identity.get_token(&[scope.as_str()], None).await?;
                Ok(Token {
                    expires_on: u64::try_from(access.expires_on.unix_timestamp())?,
                    value: access.token.secret().to_owned(),
                })
            })
        });
        Options::with_credential(&self.endpoint, &self.hub, None, credential)
            .prepare(None, |_| bail!("credential fallback disabled"))
    }
}

fn is_dns_label(label: &str) -> bool {
    (1..=63).contains(&label.len())
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[cfg(not(test))]
fn clock() -> Clock {
    // Fail closed on an invalid local clock. No token can outlive u64::MAX.
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(u64::MAX, |d| d.as_secs())
    })
}

/// One synthetic receipt workflow.
pub struct Proof {
    /// Generated locally for this run.
    pub id: String,
}

impl Workflow for Proof {
    const NAME: &'static str = "ManagedReceiptProof";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[RECORD];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        ensure!(
            ctx.instance_id == self.id && input == self.input(),
            "unexpected run"
        );
        let task = ctx.activity(
            RECORD,
            input,
            Retry {
                attempts: 2,
                delay: Duration::from_secs(3),
            },
        )?;
        ctx.set_status(json!("awaiting-confirmation"));
        let event = ctx.wait_event(CONFIRM)?;
        ensure!(event == self.confirmation(), "invalid confirmation");
        Ok(json!({"receipt_task": task, "confirmation": event}))
    }

    fn activity(&self, instance: &str, task: i32, name: &str, input: Value) -> Result<Value> {
        ensure!(
            instance == self.id && name == RECORD && input == self.input(),
            "unexpected activity"
        );
        // The empty directory is the entire effect. Redelivery of task 0 must
        // still fail, even when its first acknowledgement was lost.
        if task == 0 {
            ensure!(
                fs::symlink_metadata(&self.id).is_ok_and(|meta| meta.is_dir()),
                "invalid proof directory"
            );
            match fs::create_dir(Path::new(&self.id).join("receipt")) {
                Ok(()) => (),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => self.verify_receipt()?,
                Err(_) => bail!("receipt creation failed"),
            }
            bail!("synthetic failure after commit");
        }
        ensure!(task == 2, "unexpected retry task");
        self.verify_receipt()?;
        Ok(json!(task))
    }
}

impl Proof {
    fn input(&self) -> Value {
        json!({"run": self.id, "operation": "receipt"})
    }

    fn confirmation(&self) -> Value {
        json!({"run": self.id, "confirmed": true})
    }

    fn verify_receipt(&self) -> Result<()> {
        ensure!(
            fs::symlink_metadata(&self.id)?.is_dir(),
            "invalid proof directory"
        );
        let mut entries = fs::read_dir(&self.id)?;
        let entry = entries.next().context("receipt missing")??;
        ensure!(
            entry.file_name() == "receipt"
                && entry.file_type()?.is_dir()
                && entries.next().is_none()
                && fs::read_dir(entry.path())?.next().is_none(),
            "expected one empty receipt directory"
        );
        Ok(())
    }

    fn execution<'a>(&self, state: &'a OrchestrationState, status: Status) -> Result<&'a str> {
        ensure!(
            state.instance_id == self.id
                && state.name == Self::NAME
                && state.version.as_deref() == Some(Self::VERSION)
                && state.decode_input::<Value>()? == Some(self.input())
                && state.orchestration_status == i32::from(status),
            "unexpected orchestration state"
        );
        state
            .execution_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .context("missing execution")
    }

    /// Confirm ownership and the terminal result before cleanup.
    ///
    /// # Errors
    /// Rejects a different execution, missing or malformed data and unexpected outcomes.
    pub fn check_completed(&self, state: &OrchestrationState, execution: &str) -> Result<()> {
        ensure!(
            self.execution(state, Status::Completed)? == execution
                && state.failure_details.is_none()
                && state.decode_output::<Value>()?
                    == Some(json!({"receipt_task": 2, "confirmation": self.confirmation()})),
            "unexpected terminal state"
        );
        Ok(())
    }
}

#[cfg(not(test))]
impl Proof {
    async fn work_until(&self, prepared: &Prepared<AsyncCredential>, stop: Progress) -> Result<()> {
        let worker = format!("proof-{}", Uuid::new_v4());
        let scheduler = prepared.rpc(Role::Worker(worker.clone()), clock())?;
        let mut connection = Client::scheduler(scheduler).await?;
        let mut sequence = Sequence::new(stop)?;
        let (run, handle) = worker_run();
        connection
            .work_with_control(
                &worker,
                self,
                WorkerPolicy::default(),
                None,
                run,
                |progress| sequence.observe(progress),
            )
            .await?;
        ensure!(
            handle.wait().await == WorkerExit::Drained && sequence.finished(),
            "unexpected worker checkpoint"
        );
        Ok(())
    }

    async fn exercise(&self, target: &Target) -> Result<()> {
        let prepared = target.prepare()?;
        let mut client = Client::scheduler(prepared.rpc(Role::Client, clock())?).await?;
        ensure!(
            client.get(&self.id, false).await?.is_none(),
            "instance already exists"
        );
        let mut request = start_request(
            &self.id,
            Self::NAME,
            Some(Self::VERSION),
            Some(self.input()),
        )?;
        // An explicit empty replaceable-status list forbids replacing any instance.
        request.orchestration_id_reuse_policy = Some(Default::default());
        ensure!(
            client.schedule(request).await? == self.id,
            "unexpected start response"
        );
        writeln!(io::stdout(), "{}", json!({"checkpoint":"started"}))?;

        self.work_until(&prepared, Progress::Timer).await?;
        self.verify_receipt()?;
        let first = client
            .get(&self.id, true)
            .await?
            .context("missing retry state")?;
        let execution = self.execution(&first, Status::Running)?;
        writeln!(
            io::stdout(),
            "{}",
            json!({"checkpoint":"retry-timer","effects":1})
        )?;

        self.work_until(&prepared, Progress::Waiting).await?;
        let waiting = client
            .get(&self.id, true)
            .await?
            .context("missing wait state")?;
        ensure!(
            self.execution(&waiting, Status::Running)? == execution
                && waiting.decode_custom_status::<Value>()? == Some(json!("awaiting-confirmation")),
            "unexpected event wait"
        );
        writeln!(io::stdout(), "{}", json!({"checkpoint":"event-wait"}))?;
        client
            .raise_event(&self.id, CONFIRM, Some(self.confirmation()))
            .await?;
        writeln!(io::stdout(), "{}", json!({"checkpoint":"event-sent"}))?;

        self.work_until(&prepared, Progress::Completed).await?;
        let done = client.wait(&self.id, Duration::from_secs(20)).await?;
        self.check_completed(&done, execution)?;
        self.verify_receipt()?;
        writeln!(
            io::stdout(),
            "{}",
            json!({"checkpoint":"completed","retry_task":2,"effects":1,"workers_drained":3})
        )?;

        // Purge accepts an instance ID only. The hub must stay exclusive.
        let current = client
            .get(&self.id, true)
            .await?
            .context("missing cleanup state")?;
        self.check_completed(&current, execution)?;
        self.verify_receipt()?;
        let purge = client.purge(&self.id, false).await?;
        let absent = client.get(&self.id, false).await?.is_none();
        verify_purge(purge.deleted_instance_count, purge.is_complete, absent)
    }
}

#[cfg(not(test))]
fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).take(2).collect();
    let plan = parse(
        &args,
        env::var("DTS_PROOF_ENDPOINT").ok().as_deref(),
        env::var("DTS_PROOF_HUB").ok().as_deref(),
        env::var("DTS_PROOF_CONFIRM").ok().as_deref(),
    );
    match plan {
        Ok(Plan::Offline(report)) => {
            if writeln!(io::stdout(), "{report}").is_err() {
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Ok(Plan::Managed(target)) => run_managed(target),
        Err(_) => {
            eprintln!("refused: expected one mode and a matching isolated UAT target confirmation");
            ExitCode::from(2)
        }
    }
}

#[cfg(not(test))]
#[tokio::main(flavor = "current_thread")]
async fn run_managed(target: Target) -> ExitCode {
    let proof = Proof {
        id: format!("dts-proof-{}", Uuid::new_v4()),
    };
    if writeln!(io::stdout(), "{}", json!({"instance": proof.id})).is_err()
        || fs::create_dir(&proof.id).is_err()
    {
        eprintln!("could not reserve a fresh local proof directory");
        return ExitCode::FAILURE;
    }
    // Never print provider errors, service payloads, headers or error chains.
    let result = tokio::time::timeout(Duration::from_secs(120), proof.exercise(&target)).await;
    if !matches!(result, Ok(Ok(()))) {
        eprintln!("proof incomplete: reconcile the synthetic instance and local directory");
        return ExitCode::FAILURE;
    }
    if proof.verify_receipt().is_err()
        || fs::remove_dir(Path::new(&proof.id).join("receipt")).is_err()
        || fs::remove_dir(&proof.id).is_err()
    {
        eprintln!("instance purged, local cleanup incomplete");
        return ExitCode::FAILURE;
    }
    let evidence = json!({"instance":proof.id,"purged":true,"local_cleanup":true,"passed":true});
    if writeln!(io::stdout(), "{evidence}").is_err() {
        eprintln!("cleanup complete, final evidence unavailable");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
