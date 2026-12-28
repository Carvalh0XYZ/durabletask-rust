//! The scenarios. Each one reads its result from the scheduler and compares it
//! with the activity runs that the worker processes reported.

use crate::{
    access::Target,
    fleet::Fleet,
    order::{APPROVE, CHARGE, HOLDING, LEDGER, NOTE, ORDER, Order, REVIEW, ROUNDS, WAITING},
};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, EntityId, HistoryQuery, OrchestrationQuery,
    entity_query::EntityQuery,
    start_request,
    wire::{HistoryEvent, OrchestrationStatus as Status, history_event::EventType as Event},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const FINISH: Duration = Duration::from_secs(240);
const PHASE: Duration = Duration::from_secs(600);
/// Enough for a sign-in through the Azure CLI.
const FIRST_READ: Duration = Duration::from_secs(20);

struct Proof {
    client: Client,
    fleet: Fleet,
    prefix: String,
    /// The version and input of every order.
    orders: BTreeMap<String, (String, Order)>,
    /// Times are longer on the service, where nobody waits for a CI job.
    managed: bool,
}

pub async fn run(target: Target, out: PathBuf) -> Result<Value> {
    let managed = !target.is_emulator();
    let mut client = connect(&target).await?;
    ensure!(
        client
            .get_all_orchestration_states(&OrchestrationQuery::default())
            .await?
            .is_empty()
            && client
                .get_all_entities(&EntityQuery::default())
                .await?
                .is_empty(),
        "the hub is not empty"
    );
    let mut proof = Proof {
        client,
        fleet: Fleet::new(target, out)?,
        prefix: format!("proof-{}", Uuid::new_v4().simple()),
        orders: BTreeMap::new(),
        managed,
    };
    let began = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let mut failed = Vec::new();
    let mut evidence = json!({
        "target": if managed { "Azure Durable Task Scheduler" } else { "emulator" },
        "began_unix": began,
        "recovery": within("recovery", &mut failed, proof.recovery()).await,
        "many_workers": within("many workers", &mut failed, proof.many_workers()).await,
        "version_change": within("version change", &mut failed, proof.version_change()).await,
        "long_wait": within("long wait", &mut failed, proof.long_wait()).await,
        "two_programs": within("two programs", &mut failed, proof.two_programs()).await,
        "broken_stream": within("broken stream", &mut failed, proof.broken_stream()).await,
        "drain": within("drain", &mut failed, proof.drain()).await,
        "cleanup": within("cleanup", &mut failed, proof.cleanup()).await,
    });
    evidence["passed"] = json!(failed.is_empty());
    evidence["failed"] = json!(failed);
    Ok(evidence)
}

/// Record a failed scenario and go on, so that one run finds every failure.
async fn within(
    name: &'static str,
    failed: &mut Vec<&'static str>,
    phase: impl Future<Output = Result<Value>>,
) -> Value {
    let outcome = timeout(PHASE, phase).await.context("no answer in time");
    outcome.flatten().unwrap_or_else(|error| {
        failed.push(name);
        eprintln!("{name}: {error:#}");
        json!({"error": format!("{error:#}")})
    })
}

async fn connect(target: &Target) -> Result<Client> {
    // A new emulator opens its port before it serves the hub. A container
    // runtime can also accept the connection and never answer.
    let began = Instant::now();
    loop {
        let attempt = async {
            let mut client = target.connect(None, false, |_| ()).await?;
            client.get("absent", false).await?;
            anyhow::Ok(client)
        };
        let attempt = timeout(FIRST_READ, attempt).await;
        match attempt.context("no answer").flatten() {
            Ok(client) => return Ok(client),
            Err(error) if !target.is_emulator() || began.elapsed().as_secs() > 60 => {
                return Err(error.context("the scheduler refused the first read"));
            }
            Err(_) => sleep(Duration::from_millis(250)).await,
        }
    }
}

fn seconds(time: Option<&prost_types::Timestamp>) -> Result<f64> {
    let time = time.context("missing time")?;
    Ok(time.seconds as f64 + f64::from(time.nanos) / 1e9)
}

impl Proof {
    async fn place(&mut self, label: &str, version: &str, order: Order) -> Result<String> {
        let id = format!("{}-{label}", self.prefix);
        let input = serde_json::to_value(&order)?;
        ensure!(self.client.start(&id, ORDER, version, input).await? == id);
        self.orders.insert(id.clone(), (version.into(), order));
        Ok(id)
    }

    async fn place_many(
        &mut self,
        label: &str,
        version: &str,
        count: usize,
        work_ms: u64,
    ) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for index in 0..count {
            let order = Order {
                fail: index % 2 == 1,
                hold_ms: 1000,
                work_ms,
            };
            ids.push(
                self.place(&format!("{label}{index}"), version, order)
                    .await?,
            );
        }
        Ok(ids)
    }

    async fn reach(&mut self, id: &str, status: &str) -> Result<()> {
        let began = Instant::now();
        let wanted = json!(status).to_string();
        loop {
            self.fleet.check_alive()?;
            let row = self.client.get(id, true).await?.context("lost order")?;
            if row.custom_status.as_deref() == Some(&wanted) {
                return Ok(());
            }
            ensure!(
                began.elapsed() < FINISH
                    && [Status::Running, Status::Pending]
                        .iter()
                        .any(|s| i32::from(*s) == row.orchestration_status),
                "{id} did not reach {status}: status {}, {:?}",
                row.orchestration_status,
                row.failure_details
            );
            sleep(Duration::from_millis(200)).await;
        }
    }

    async fn approve(&mut self, ids: &[String]) -> Result<()> {
        for id in ids {
            self.reach(id, WAITING).await?;
            self.client
                .raise_event(id, APPROVE, Some(json!({"order": id})))
                .await?;
        }
        Ok(())
    }

    async fn events(&mut self, id: &str) -> Result<Vec<HistoryEvent>> {
        let query = HistoryQuery::new("", 0, 0)?;
        Ok(self.client.history(id, &query).await?.events)
    }

    /// Check the terminal state, the ledger and both histories. Return the
    /// activity runs that the histories allow: (instance, task ID).
    async fn finished(&mut self, id: &str) -> Result<HashSet<(String, i64)>> {
        let (version, order) = self.orders.get(id).context("unknown order")?.clone();
        let row = self.client.wait(id, FINISH).await?;
        ensure!(
            row.orchestration_status == i32::from(Status::Completed),
            "{id} ended with status {}: {:?}",
            row.orchestration_status,
            row.failure_details
        );
        let (result, ledger) = if order.fail {
            (
                "rolled-back",
                json!(["apply stock", "apply payment", "undo payment", "undo stock"]),
            )
        } else {
            (
                "shipped",
                json!(["apply stock", "apply payment", "apply shipment"]),
            )
        };
        let wanted = json!({"version": version, "result": result, "ledger": ledger});
        let output: Option<Value> = row.decode_output()?;
        ensure!(output.as_ref() == Some(&wanted), "{id} returned {output:?}");
        let entity = self
            .client
            .get_entity(&EntityId::new(LEDGER, id)?, true)
            .await?
            .context("missing ledger")?;
        ensure!(
            entity.serialized_state.as_deref() == Some(&ledger.to_string()),
            "the stored ledger differs"
        );
        let mut allowed = HashSet::new();
        let activities = [
            (
                id.to_owned(),
                3 + usize::from(order.fail) * 3 - 1 + usize::from(version == "2"),
            ),
            (format!("{id}-payment"), 1),
        ];
        for (instance, wanted) in activities {
            let tasks = settled_once(&self.events(&instance).await?)
                .with_context(|| format!("history of {instance}"))?;
            ensure!(
                tasks.len() == wanted,
                "{instance} scheduled {} activities, expected {wanted}",
                tasks.len()
            );
            allowed.extend(tasks.into_iter().map(|t| (instance.clone(), t.into())));
        }
        Ok(allowed)
    }

    /// Finish these orders and compare their histories with the reported runs.
    /// `repeated` names the one activity that a killed worker left behind.
    async fn settle(
        &mut self,
        ids: &[String],
        repeated: Option<&(String, i64)>,
    ) -> Result<BTreeMap<String, usize>> {
        let mut allowed = HashSet::new();
        for id in ids {
            allowed.extend(self.finished(id).await?);
        }
        let mut runs: HashMap<(String, i64), (usize, usize)> = HashMap::new();
        let mut shares = BTreeMap::new();
        for fact in self.fleet.facts() {
            let (Some(instance), Some(task)) = (fact["instance"].as_str(), fact["task"].as_i64())
            else {
                continue;
            };
            let order = instance.strip_suffix("-payment").unwrap_or(instance);
            if !ids.iter().any(|id| id == order) {
                continue;
            }
            let run = runs.entry((instance.into(), task)).or_default();
            if fact["fact"] == "start" {
                run.0 += 1;
            } else {
                run.1 += 1;
                let worker = fact["worker"].as_str().unwrap_or_default();
                *shares.entry(worker.into()).or_default() += 1;
            }
        }
        ensure!(
            runs.keys().cloned().collect::<HashSet<_>>() == allowed,
            "the reported activities differ from the histories"
        );
        for (key, run) in &runs {
            let wanted = if Some(key) == repeated {
                (2, 1)
            } else {
                (1, 1)
            };
            ensure!(*run == wanted, "{key:?} started and ended {run:?} times");
        }
        Ok(shares)
    }

    /// Wait for a started activity of this worker that did not end.
    async fn busy(&mut self, worker: &str) -> Result<(String, i64)> {
        let began = Instant::now();
        loop {
            self.fleet.check_alive()?;
            let mut open = Vec::new();
            for fact in self.fleet.facts() {
                if fact["worker"] != worker {
                    continue;
                }
                let key = || {
                    Some((
                        fact["instance"].as_str()?.to_owned(),
                        fact["task"].as_i64()?,
                    ))
                };
                match (fact["fact"].as_str(), key()) {
                    (Some("start"), Some(key)) => open.push(key),
                    (Some("end"), Some(key)) => open.retain(|k| *k != key),
                    _ => (),
                }
            }
            if let Some(key) = open.pop() {
                return Ok(key);
            }
            ensure!(began.elapsed() < FINISH, "{worker} received no activity");
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn recovery(&mut self) -> Result<Value> {
        self.fleet.start_stalled("proof-first", CHARGE)?;
        let order = Order {
            fail: true,
            hold_ms: 2000,
            work_ms: 0,
        };
        let id = self.place("recovery", "1", order).await?;
        // Reserve ends on this worker, then the payment activity of the child stalls.
        let began = Instant::now();
        while !self
            .fleet
            .facts()
            .iter()
            .any(|f| f["fact"] == "start" && f["activity"] == CHARGE)
        {
            self.fleet.check_alive()?;
            ensure!(began.elapsed() < FINISH, "the payment did not start");
            sleep(Duration::from_millis(50)).await;
        }
        let lost = self.busy("proof-first").await?;
        ensure!(lost.0 == format!("{id}-payment"), "wrong activity");
        let execution = self
            .client
            .get(&id, false)
            .await?
            .and_then(|row| row.execution_id)
            .context("missing execution")?;
        self.fleet.kill("proof-first")?;
        let killed = Instant::now();
        let place = self.fleet.start_elsewhere("proof-second").await?;
        self.approve(std::slice::from_ref(&id)).await?;
        let back = killed.elapsed();
        let shares = self.settle(std::slice::from_ref(&id), Some(&lost)).await?;
        let row = self.client.get(&id, false).await?.context("lost order")?;
        ensure!(
            row.execution_id.as_deref() == Some(&execution),
            "the order started again"
        );
        ensure!(self.fleet.count("proof-first", "drained") == 0);
        Ok(json!({
            "first_worker": "killed with SIGKILL inside an activity of the child workflow",
            "second_worker": place,
            "second_worker_state": "empty folder, new name",
            "same_execution": true,
            "result": "rolled-back",
            "seconds_from_kill_to_approval": back.as_secs_f64(),
            "activity_ends": shares,
        }))
    }

    async fn many_workers(&mut self) -> Result<Value> {
        self.fleet.start("proof-third", &["1"])?;
        self.fleet.start_with_token_failure("proof-fourth")?;
        let count = if self.managed { 40 } else { 16 };
        let ids = self.place_many("many", "1", count, 150).await?;
        self.approve(&ids).await?;
        let shares = self.settle(&ids, None).await?;
        ensure!(shares.len() == 3, "not every worker had work: {shares:?}");
        let mut token = json!("not possible: the emulator takes no token");
        if self.managed {
            // A failed refresh runs again at a later call, so keep calls coming.
            let began = Instant::now();
            let mut round = 0;
            while self.fleet.count("proof-fourth", "token") < 2 {
                ensure!(began.elapsed() < FINISH, "the token did not recover");
                let ids = self
                    .place_many(&format!("refresh{round}-"), "1", 4, 0)
                    .await?;
                self.approve(&ids).await?;
                self.settle(&ids, None).await?;
                round += 1;
            }
            let failures = self.fleet.count("proof-fourth", "token-failure");
            ensure!(failures == 3, "{failures} refreshes failed, not 3");
            // The worker must also do work with the new token.
            let ids = self.place_many("refreshed", "1", 16, 150).await?;
            self.approve(&ids).await?;
            let after = self.settle(&ids, None).await?;
            let work = after.get("proof-fourth").copied().unwrap_or_default();
            ensure!(work > 0, "no work after the new token: {after:?}");
            token = json!({"failed_refreshes": failures, "activity_ends_after": work});
        }
        Ok(json!({"orders": count, "activity_ends": shares, "token_refresh": token}))
    }

    async fn version_change(&mut self) -> Result<Value> {
        self.fleet.drain_all().await?;
        self.fleet.start("proof-old", &["1"])?;
        let old = self.place_many("old", "1", 4, 0).await?;
        for id in &old {
            self.reach(id, WAITING).await?;
        }
        self.fleet.start("proof-new", &["1", "2"])?;
        let new = self.place_many("new", "2", 4, 0).await?;
        for id in &new {
            self.reach(id, WAITING).await?;
        }
        self.fleet.drain("proof-old").await?;
        self.approve(&old).await?;
        self.approve(&new).await?;
        let mut shares = self.settle(&old, None).await?;
        ensure!(
            shares.get("proof-new").is_some_and(|n| *n > 0),
            "the new worker did not finish the old orders"
        );
        let added = self.settle(&new, None).await?;
        ensure!(
            added.keys().eq(["proof-new"]),
            "an old worker ran version 2: {added:?}"
        );
        *shares.entry("proof-new".into()).or_default() += added["proof-new"];
        Ok(json!({
            "waiting_on_version_1": old.len(),
            "started_on_version_2": new.len(),
            "activity_ends": shares,
        }))
    }

    async fn long_wait(&mut self) -> Result<Value> {
        // One timer ends while no worker runs, the other one after the restart.
        let (short, long) = if self.managed { (60, 300) } else { (5, 15) };
        let mut ids = Vec::new();
        for (label, hold) in [("short", short), ("long", long)] {
            let order = Order {
                fail: false,
                hold_ms: hold * 1000,
                work_ms: 0,
            };
            ids.push(self.place(label, "1", order).await?);
        }
        for id in &ids {
            self.reach(id, HOLDING).await?;
        }
        self.fleet.drain_all().await?;
        let stopped = Instant::now();
        sleep(Duration::from_secs(short + 3)).await;
        for id in &ids {
            let row = self.client.get(id, true).await?.context("lost order")?;
            ensure!(
                row.custom_status.as_deref() == Some(&json!(HOLDING).to_string()),
                "an order moved without a worker"
            );
        }
        let away = stopped.elapsed();
        let restarted = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        self.fleet.start("proof-later", &["1"])?;
        self.approve(&ids).await?;
        self.settle(&ids, None).await?;
        let mut timers = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            let events = self.events(id).await?;
            let mut created = Vec::new();
            let mut fired = Vec::new();
            // The firing keeps the time of its creation. The turn that
            // delivers it has the real time.
            let mut turn = 0.0;
            for event in &events {
                match &event.event_type {
                    Some(Event::OrchestratorStarted(_)) => {
                        turn = seconds(event.timestamp.as_ref())?;
                    }
                    Some(Event::TimerCreated(t)) => {
                        created.push((event.event_id, seconds(t.fire_at.as_ref())?));
                    }
                    Some(Event::TimerFired(t)) => {
                        fired.push((t.timer_id, turn));
                    }
                    _ => (),
                }
            }
            let ([(made, due)], [(ended, at)]) = (created.as_slice(), fired.as_slice()) else {
                bail!("expected one timer, found {created:?} and {fired:?}");
            };
            ensure!(
                made == ended && at + 0.05 >= *due,
                "timer {made} was due at {due} and timer {ended} fired at {at}, {} s early",
                due - at
            );
            ensure!(
                (*due < restarted) == (index == 0),
                "the timer ended on the wrong side of the restart"
            );
            timers.push(json!({"late_seconds": at - due, "due_before_restart": index == 0}));
        }
        Ok(json!({
            "seconds_without_a_worker": away.as_secs_f64(),
            "hold_seconds": [short, long],
            "timers": timers,
        }))
    }

    /// Start under a fixed ID that only an instance at rest gives up.
    async fn review(&mut self, id: &str, input: Value) -> Result<()> {
        let mut request = start_request(id, REVIEW, Some("1"), Some(input))?;
        request.set_dedupe_statuses(Some(&[
            Status::Running.into(),
            Status::Pending.into(),
            Status::Suspended.into(),
        ]))?;
        ensure!(self.client.schedule(request).await? == id);
        Ok(())
    }

    /// Read a new execution of this ID after it reached the status.
    async fn reviewed(&mut self, id: &str, status: Status, used: &mut Vec<String>) -> Result<()> {
        let row = self.client.wait(id, FINISH).await?;
        ensure!(
            row.orchestration_status == i32::from(status),
            "status {}: {:?}",
            row.orchestration_status,
            row.failure_details
        );
        let execution = row.execution_id.clone().context("missing execution")?;
        ensure!(!used.contains(&execution), "the ID kept its old execution");
        used.push(execution);
        if status == Status::Completed {
            let mut output: Value = row.decode_output()?.context("no review")?;
            // Each note comes once. The scheduler can put a note that arrives during
            // a turn before the ones that the turn carries over.
            if let Some(notes) = output["notes"].as_array_mut() {
                notes.sort_by_key(Value::as_u64);
            }
            let wanted = json!({"notes": [0, 1, 2], "winner": "timer", "late": "done"});
            ensure!(output == wanted, "wrong review {output:?}");
        }
        Ok(())
    }

    /// Two programs share the hub. The second one uses one fixed ID again and
    /// again, and keeps its events when it continues as new.
    async fn two_programs(&mut self) -> Result<Value> {
        self.fleet.start_review("proof-review")?;
        let ids = self.place_many("beside", "1", 4, 100).await?;
        let id = format!("{}-review", self.prefix);
        let mut used = Vec::new();
        for _ in 0..2 {
            // The second time, the ID belongs to a completed instance.
            self.review(&id, json!([])).await?;
            for note in 0..ROUNDS {
                self.client
                    .raise_event(&id, NOTE, Some(json!(note)))
                    .await?;
            }
            self.reviewed(&id, Status::Completed, &mut used).await?;
        }
        self.review(&id, json!("fail")).await?;
        self.reviewed(&id, Status::Failed, &mut used).await?;
        self.review(&id, json!([])).await?;
        self.client.wait_started(&id, FINISH).await?;
        ensure!(
            self.review(&id, json!([])).await.is_err(),
            "a running instance lost its ID"
        );
        self.client.terminate(&id, None, false).await?;
        self.reviewed(&id, Status::Terminated, &mut used).await?;
        self.review(&id, json!([])).await?;
        for note in 0..ROUNDS {
            self.client
                .raise_event(&id, NOTE, Some(json!(note)))
                .await?;
        }
        self.reviewed(&id, Status::Completed, &mut used).await?;
        self.approve(&ids).await?;
        let shares = self.settle(&ids, None).await?;
        ensure!(
            !shares.contains_key("proof-review")
                && self.fleet.count("proof-review", "review") == 3
                && self
                    .fleet
                    .facts()
                    .iter()
                    .filter(|f| f["fact"] == "review")
                    .count()
                    == 3,
            "a worker took the work of the other program"
        );
        self.fleet.drain("proof-review").await?;
        self.client.purge_orchestration_state(&id, None).await?;
        Ok(json!({
            "executions_of_one_id": used.len(),
            "id_used_again_after": ["completed", "failed", "terminated"],
            "id_refused_while": "running",
            "events_kept_over_generations": ROUNDS,
            "late_step_after_timer": "delivered",
            "activity_ends": shares,
        }))
    }

    /// Freeze the only worker until its stream is dead. The same process must
    /// connect again by itself.
    async fn broken_stream(&mut self) -> Result<Value> {
        if !self.managed {
            return Ok(json!("not run: the wait of 150 s is for the service only"));
        }
        self.fleet.drain_all().await?;
        self.fleet.start("proof-frozen", &["1"])?;
        let order = |fail| Order {
            fail,
            hold_ms: 1000,
            work_ms: 0,
        };
        let before = self.place("before-freeze", "1", order(false)).await?;
        self.reach(&before, WAITING).await?;
        self.fleet.freeze("proof-frozen", true)?;
        sleep(Duration::from_secs(150)).await;
        let during = self.place("in-freeze", "1", order(true)).await?;
        self.fleet.freeze("proof-frozen", false)?;
        let resumed = Instant::now();
        let ids = [before, during];
        self.approve(&ids).await?;
        let back = resumed.elapsed();
        let shares = self.settle(&ids, None).await?;
        let reconnects = self.fleet.count("proof-frozen", "reconnect");
        ensure!(reconnects > 0, "the stream did not break");
        Ok(json!({
            "frozen_seconds": 150,
            "reconnects": reconnects,
            "seconds_to_work_again": back.as_secs_f64(),
            "activity_ends": shares,
        }))
    }

    async fn drain(&mut self) -> Result<Value> {
        self.fleet.drain_all().await?;
        self.fleet.start("proof-staying", &["1"])?;
        self.fleet.start("proof-leaving", &["1"])?;
        let count = if self.managed { 30 } else { 12 };
        let ids = self.place_many("drain", "1", count, 700).await?;
        let inside = self.busy("proof-leaving").await?;
        let took = self.fleet.drain("proof-leaving").await?;
        let ended = self.fleet.facts().iter().any(|f| {
            f["fact"] == "end"
                && f["worker"] == "proof-leaving"
                && f["instance"] == inside.0
                && f["task"] == inside.1
        });
        ensure!(ended, "the drained worker left its activity behind");
        self.approve(&ids).await?;
        let shares = self.settle(&ids, None).await?;
        ensure!(shares.len() == 2, "only one worker had work: {shares:?}");
        Ok(json!({
            "orders": count,
            "seconds_to_drain": took.as_secs_f64(),
            "activity_ends": shares,
        }))
    }

    async fn cleanup(&mut self) -> Result<Value> {
        self.fleet.drain_all().await?;
        let facts = self.fleet.facts();
        let count = |name: &str| facts.iter().filter(|f| f["fact"] == name).count();
        let (unconfirmed, errors) = (count("unconfirmed"), count("executor-error"));
        ensure!(
            unconfirmed == 0 && errors == 0,
            "{unconfirmed} unconfirmed settlements and {errors} executor errors"
        );
        let ids: Vec<String> = self.orders.keys().cloned().collect();
        for id in &ids {
            for instance in [format!("{id}-payment"), id.clone()] {
                self.client
                    .purge_orchestration_state(&instance, None)
                    .await?;
            }
        }
        ensure!(
            self.client
                .get_all_orchestration_states(&OrchestrationQuery::default())
                .await?
                .is_empty(),
            "an instance of another program is in the hub"
        );
        Ok(json!({
            "purged_instances": ids.len() * 2,
            "remaining_instances": 0,
            "remaining_entities": self.client.get_all_entities(&EntityQuery::default()).await?.len(),
            "unconfirmed_settlements": unconfirmed,
            "executor_errors": errors,
        }))
    }
}

/// Require one start, one result for each activity, child and timer, and no
/// result without a task. Return the scheduled activity IDs.
fn settled_once(events: &[HistoryEvent]) -> Result<HashSet<i32>> {
    let (mut starts, mut tasks) = (0, HashSet::new());
    let (mut open, mut done) = (HashSet::new(), HashSet::new());
    for event in events {
        let id = event.event_id;
        let ended = match event.event_type.as_ref().context("empty event")? {
            Event::ExecutionStarted(_) => {
                starts += 1;
                continue;
            }
            Event::TaskScheduled(_) => {
                ensure!(open.insert(id) && tasks.insert(id), "task ID used twice");
                continue;
            }
            Event::SubOrchestrationInstanceCreated(_) | Event::TimerCreated(_) => {
                ensure!(open.insert(id), "task ID used twice");
                continue;
            }
            Event::TaskCompleted(e) => e.task_scheduled_id,
            Event::TaskFailed(e) => e.task_scheduled_id,
            Event::SubOrchestrationInstanceCompleted(e) => e.task_scheduled_id,
            Event::SubOrchestrationInstanceFailed(e) => e.task_scheduled_id,
            Event::TimerFired(e) => e.timer_id,
            _ => continue,
        };
        ensure!(
            open.contains(&ended) && done.insert(ended),
            "result {ended} has no task or came twice"
        );
    }
    ensure!(starts == 1 && open == done, "a task has no result");
    Ok(tasks)
}
