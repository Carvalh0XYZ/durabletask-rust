//! Start, kill and drain worker processes and keep every fact they report.

use crate::{
    access::{Access, Target},
    order::WorkerSpec,
};
use anyhow::{Context as _, Result, ensure};
use serde_json::Value;
use std::{
    collections::HashMap,
    env,
    fs::{self, File},
    io::{BufRead as _, BufReader, Write as _},
    os::unix::process::ExitStatusExt as _,
    path::PathBuf,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{Arc, Mutex},
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// A Linux container that holds the same program and nothing else of this host.
struct SecondHost {
    image: String,
    binary: PathBuf,
}

struct Running {
    child: Child,
    stdin: Option<ChildStdin>,
    reader: JoinHandle<()>,
}

/// Dropping the fleet kills every process and deletes the lent token.
pub struct Fleet {
    target: Target,
    out: PathBuf,
    token: PathBuf,
    second: Option<SecondHost>,
    facts: Arc<Mutex<Vec<Value>>>,
    running: HashMap<String, Running>,
}

impl Fleet {
    pub fn new(target: Target, out: PathBuf) -> Result<Self> {
        // A new folder only. Old logs must never join this evidence.
        fs::create_dir(&out).context("the evidence folder must be new")?;
        let out = out.canonicalize()?;
        let second = env::var("DTS_PROOF_CONTAINER_IMAGE")
            .ok()
            .map(|image| {
                anyhow::Ok(SecondHost {
                    image,
                    binary: PathBuf::from(
                        env::var("DTS_PROOF_CONTAINER_BINARY")
                            .context("missing DTS_PROOF_CONTAINER_BINARY")?,
                    )
                    .canonicalize()?,
                })
            })
            .transpose()?;
        ensure!(
            second.is_none() || !target.is_emulator(),
            "the emulator accepts loopback workers only"
        );
        Ok(Self {
            token: out.join("lent-token"),
            target,
            out,
            second,
            facts: Arc::default(),
            running: HashMap::new(),
        })
    }

    pub fn start(&mut self, name: &str, versions: &[&str]) -> Result<()> {
        self.launch(name, versions, None, false)
    }

    pub fn start_stalled(&mut self, name: &str, activity: &str) -> Result<()> {
        self.launch(name, &["1"], Some(activity), false)
    }

    /// The emulator needs no token, so only a run on the service can fail one.
    pub fn start_with_token_failure(&mut self, name: &str) -> Result<()> {
        let fail = !self.target.is_emulator();
        self.launch(name, &["1"], None, fail)
    }

    pub fn start_review(&mut self, name: &str) -> Result<()> {
        let mut spec = self.spec(name, &["1"], None, false);
        spec.review = true;
        self.launch_spec(&spec)
    }

    /// Stop the process without its knowledge, as a paused host does.
    pub fn freeze(&self, name: &str, frozen: bool) -> Result<()> {
        let worker = self.running.get(name).context("no such worker")?;
        let signal = if frozen { "-STOP" } else { "-CONT" };
        ensure!(
            Command::new("kill")
                .args([signal, &worker.child.id().to_string()])
                .status()?
                .success(),
            "no signal"
        );
        Ok(())
    }

    fn spec(
        &self,
        name: &str,
        versions: &[&str],
        stall: Option<&str>,
        fail_refresh: bool,
    ) -> WorkerSpec {
        WorkerSpec {
            name: name.into(),
            review: false,
            versions: versions.iter().map(|v| (*v).into()).collect(),
            stall: stall.map(Into::into),
            fail_refresh,
            target: self.target.clone(),
        }
    }

    fn launch(
        &mut self,
        name: &str,
        versions: &[&str],
        stall: Option<&str>,
        fail_refresh: bool,
    ) -> Result<()> {
        let spec = self.spec(name, versions, stall, fail_refresh);
        self.launch_spec(&spec)
    }

    fn launch_spec(&mut self, spec: &WorkerSpec) -> Result<()> {
        let mut command = Command::new(env::current_exe()?);
        command.args(["--worker", &serde_json::to_string(spec)?]);
        self.watch(&spec.name, command)
    }

    /// Start a worker in the container if there is one. Return the place.
    pub async fn start_elsewhere(&mut self, name: &str) -> Result<&'static str> {
        let mut spec = self.spec(name, &["1"], None, false);
        let Some(host) = &self.second else {
            self.start(name, &["1"])?;
            return Ok("new process on the same host");
        };
        self.target.lend_token(&self.token).await?;
        spec.target.access = Access::TokenFile("/run/lent-token".into());
        let mount = |from: &std::path::Path, to: &str| format!("{}:{to}:ro", from.display());
        let mut command = Command::new("docker");
        command
            .args(["run", "--rm", "--interactive", "--name", name])
            .args(["--volume", &mount(&host.binary, "/business")])
            .args(["--volume", &mount(&self.token, "/run/lent-token")])
            .args([&host.image, "/business", "--worker"])
            .arg(serde_json::to_string(&spec)?);
        self.watch(name, command)?;
        Ok("new process in a Linux container")
    }

    fn watch(&mut self, name: &str, mut command: Command) -> Result<()> {
        // Each worker starts in its own empty folder.
        let home = self.out.join(name);
        fs::create_dir(&home)?;
        let mut child = command
            .current_dir(&home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(File::create(self.out.join(format!("{name}.stderr")))?)
            .spawn()?;
        let mut log = File::create(self.out.join(format!("{name}.jsonl")))?;
        let lines = BufReader::new(child.stdout.take().context("no worker output")?).lines();
        let facts = Arc::clone(&self.facts);
        let reader = std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                let _ = writeln!(log, "{line}");
                if let Ok(fact) = serde_json::from_str(&line) {
                    facts.lock().expect("facts").push(fact);
                }
            }
        });
        let stdin = child.stdin.take();
        self.running.insert(
            name.into(),
            Running {
                child,
                stdin,
                reader,
            },
        );
        Ok(())
    }

    /// SIGKILL: no drain, no release of the activity.
    pub fn kill(&mut self, name: &str) -> Result<()> {
        let mut worker = self.running.remove(name).context("no such worker")?;
        worker.child.kill()?;
        ensure!(
            worker.child.wait()?.signal() == Some(9),
            "the worker ended before the kill"
        );
        worker.reader.join().ok().context("reader failed")?;
        Ok(())
    }

    /// Ask for a graceful stop and require that the worker confirms it.
    pub async fn drain(&mut self, name: &str) -> Result<Duration> {
        let mut worker = self.running.remove(name).context("no such worker")?;
        let began = Instant::now();
        drop(worker.stdin.take());
        let status = loop {
            if let Some(status) = worker.child.try_wait()? {
                break status;
            }
            if began.elapsed() > Duration::from_secs(60) {
                worker.child.kill()?;
                anyhow::bail!("{name} did not drain in 60 s");
            }
            sleep(Duration::from_millis(50)).await;
        };
        worker.reader.join().ok().context("reader failed")?;
        ensure!(
            status.success() && self.count(name, "drained") == 1,
            "{name} did not confirm the drain"
        );
        Ok(began.elapsed())
    }

    pub async fn drain_all(&mut self) -> Result<()> {
        let names: Vec<String> = self.running.keys().cloned().collect();
        for name in names {
            self.drain(&name).await?;
        }
        Ok(())
    }

    /// A worker that stops by itself is a failure of the proof.
    pub fn check_alive(&mut self) -> Result<()> {
        for (name, worker) in &mut self.running {
            ensure!(
                worker.child.try_wait()?.is_none(),
                "{name} stopped by itself"
            );
        }
        Ok(())
    }

    pub fn facts(&self) -> Vec<Value> {
        self.facts.lock().expect("facts").clone()
    }

    pub fn count(&self, worker: &str, fact: &str) -> usize {
        self.facts()
            .iter()
            .filter(|f| f["worker"] == worker && f["fact"] == fact)
            .count()
    }
}

impl Drop for Fleet {
    fn drop(&mut self) {
        for worker in self.running.values_mut() {
            // A container ends when its standard input closes.
            drop(worker.stdin.take());
            let _ = worker.child.kill();
            let _ = worker.child.wait();
        }
        if self.token.exists() && fs::remove_file(&self.token).is_err() {
            eprintln!("DELETE THE TOKEN FILE BY HAND: {}", self.token.display());
        }
    }
}
