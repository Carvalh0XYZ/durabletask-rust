//! Real DTS entity and lock contracts from Microsoft durabletask-go (Apache-2.0).
//! Use only inside the scheduler_emulator target's exclusive CI job.
use super::{
    BUDGET, Client, Duration, Event, Status, Uuid, WAIT, WorkerExit, check, emulator, isolate,
    mpsc, timeout, wire, worker_run,
};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    EntityId, HistoryQuery, SignalEntityOptions,
    entity_locks::LockPhase,
    entity_query::EntityQuery,
    python_workflows::signal_deadline,
    start_request,
    task_cancel::{Canceled, Scopes},
    task_registry::{ChildOptions, TaskRegistry},
    worker_filters::Outcome,
    worker_options::{Selection, WorkerOptions},
    worker_sessions::{cleanup_owned, finish_cleanup},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::SystemTime,
};

#[tokio::test]
async fn durable_counter_defers_signal_then_commits_unlocked_and_locked_calls() -> Result<()> {
    isolated(async |s| {
        let id = s.members[0].clone();
        s.cleanup_entities.push(id.clone());
        s.client
            .signal_entity(&id, "add", &Uuid::new_v4().to_string(), Some(json!(5)))
            .await?;
        s.ack().await?;
        s.counter(&id, "5").await?;
        let scheduled_time = signal_deadline(SystemTime::now().into(), Duration::from_millis(750))?;
        s.client
            .signal_entity_with_options(
                &id,
                "add",
                SignalEntityOptions {
                    scheduled_time: Some(scheduled_time),
                    ..Default::default()
                }
                .with_input(Some(5))?,
            )
            .await?;
        ensure!(
            timeout(Duration::from_millis(300), s.ack()).await.is_err(),
            "entity ran before the delivery window"
        );
        s.counter(&id, "5").await?;
        s.ack().await?;
        s.counter(&id, "10").await?;
        let ordinary = s.start(ADD, json!(2)).await?;
        s.output(&ordinary, json!(12)).await?;
        let locked = s.start(LOCKED_ADD, json!(1)).await?;
        s.output(&locked, json!(13)).await?;
        let events = s.history(&locked).await?;
        ensure!(
            lock_counts(&events) == [1, 1, 1],
            "missing counter critical section"
        );
        let rows = s.client.query_entities(&query(&id, false)).await?.entities;
        let [row] = rows.as_slice() else {
            bail!("expected exactly one counter")
        };
        ensure!(
            row.instance_id == id.to_string() && row.serialized_state.as_deref() == Some("13"),
            "query did not return the committed counter"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn staged_cancellation_survives_child_and_timer_replay_without_lock_markers() -> Result<()> {
    isolated(async |s| {
        let child = s.own();
        let parent = s.start(STAGED, json!(child)).await?;
        s.output(&parent, json!("child")).await?;
        let history = s.history(&parent).await?;
        ensure!(
            lock_counts(&history) == [0, 0, 0],
            "staged lock escaped cancellation"
        );
        let mut created = 0;
        let mut completed = 0;
        let mut resumed = false;
        for event in history {
            match event.event_type {
                Some(Event::SubOrchestrationInstanceCreated(c)) => {
                    ensure!(c.instance_id == child);
                    created += 1;
                }
                Some(Event::SubOrchestrationInstanceCompleted(_)) => completed += 1,
                Some(Event::TimerFired(_)) if completed == 1 => resumed = true,
                _ => {}
            }
        }
        ensure!(
            created == 1 && completed == 1 && resumed,
            "child or parent replay missing"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn late_grant_releases_both_members_before_canceled_parent_finishes() -> Result<()> {
    isolated(async |s| {
        let (holder, waiter) = s.partial(CANCEL).await?;
        s.client.raise_event(&waiter, "cancel", None).await?;
        s.status(&waiter, "canceled").await?;
        ensure!(
            lock_counts(&s.history(&waiter).await?) == [1, 0, 0],
            "canceled before the grant but already released"
        );
        s.release(&holder).await?;
        s.after_commit(async |client| {
            let events = client
                .history(&waiter, &HistoryQuery::new("", 0, 0)?)
                .await?
                .events;
            Ok(lock_counts(&events) == [1, 1, 2])
        })
        .await?;
        s.probe(0).await?;
        let current = s
            .client
            .get(&waiter, false)
            .await?
            .context("missing canceled waiter")?;
        check(&current, &waiter, Status::Running)?;
        s.client.raise_event(&waiter, "finish", None).await?;
        s.output(&waiter, json!(true)).await?;
        ensure!(
            lock_counts(&s.history(&waiter).await?) == [1, 1, 2],
            "late grant replay duplicated a release"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn oversized_held_decision_synthesizes_negative_unlocks_and_allows_probe() -> Result<()> {
    isolated(async |s| {
        let id = s.start(OVERSIZED, Value::Null).await?;
        s.too_large(&id).await?;
        let history = s.history(&id).await?;
        ensure!(
            lock_counts(&history) == [1, 1, 2],
            "expected full release of the granted section"
        );
        for event in history {
            if matches!(event.event_type, Some(Event::EntityUnlockSent(_))) {
                ensure!(
                    event.event_id < 0,
                    "rewind requires a negative synthesized unlock ID"
                );
            }
        }
        s.probe(1).await
    })
    .await
}

#[tokio::test]
async fn oversized_sibling_while_second_member_is_blocked_does_not_strand_first() -> Result<()> {
    isolated(async |s| {
        let (holder, acquirer) = s.partial(PENDING).await?;
        s.client.raise_event(&acquirer, "fail", None).await?;
        s.too_large(&acquirer).await?;
        let history = s.history(&acquirer).await?;
        let [requests, grants, _] = lock_counts(&history);
        ensure!(
            requests == 1 && grants == 0,
            "oversized response did not occur during acquisition"
        );
        s.release(&holder).await?;
        timeout(Duration::from_secs(20), s.probe(0)).await?
    })
    .await
}

const ENTITY: &str = "rustlockcounter";
const ADD: &str = "RustLockAdd";
const LOCKED_ADD: &str = "RustLockAddInSection";
const STAGED: &str = "RustLockBeforeDispatch";
const CHILD: &str = "RustLockChild";
const HOLDER: &str = "RustLockHolder";
const CANCEL: &str = "RustLockCanceled";
const PROBE: &str = "RustLockProbe";
const OVERSIZED: &str = "RustLockOversized";
const PENDING: &str = "RustLockPending";
const LARGE: &str = "RustLockMustNotRun";

fn registry(members: &[EntityId; 2], calls: Arc<AtomicUsize>) -> Result<TaskRegistry> {
    let mut tasks = TaskRegistry::default();
    tasks.add_entity(
        ENTITY,
        Some(Box::new(|ctx| match ctx.operation() {
            "add" => {
                let value = ctx.state::<i64>()?.unwrap_or_default() + ctx.input::<i64>()?;
                ctx.set_state(&value)?;
                Ok(Some(json!(value)))
            }
            "get" => Ok(Some(json!("available"))),
            "delete" => {
                ctx.delete_state();
                Ok(None)
            }
            op => bail!("unexpected operation {op}"),
        })),
    )?;
    tasks.add_activity(
        LARGE,
        "",
        Some(Box::new(move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            bail!("oversized activity was dispatched")
        })),
    )?;
    for (name, locked) in [(ADD, false), (LOCKED_ADD, true)] {
        let target = members[0].clone();
        tasks.add_orchestrator(
            name,
            "",
            &[],
            Some(Box::new(move |o, input| {
                if locked {
                    let mut scopes = Scopes::new(o.context)?;
                    scopes.lock_entities(&scopes.root(), std::slice::from_ref(&target), None)?;
                }
                // The replay engine releases held sections on terminal decisions.
                o.context.call_entity(&target, "add", Some(&input))
            })),
        )?;
    }
    tasks.add_orchestrator(
        CHILD,
        "",
        &[],
        Some(Box::new(|o, _| {
            o.context.timer(Duration::from_millis(100))?;
            Ok(json!("child"))
        })),
    )?;
    let target = members[0].clone();
    tasks.add_orchestrator(
        STAGED,
        "",
        &[],
        Some(Box::new(move |o, input| {
            {
                let mut scopes = Scopes::new(o.context)?;
                let root = scopes.root();
                let child = scopes.child(&root)?;
                let cancel = child.clone();
                scopes.enqueue(&root, move |s| s.cancel(&cancel))?;
                let attempt = scopes.lock_entities(&child, std::slice::from_ref(&target), None);
                match attempt {
                    Err(e) if e.is::<Canceled>() => {}
                    Err(e) => return Err(e),
                    Ok(_) => bail!("acquired a canceled section"),
                }
            }
            ensure!(
                o.context.lock_phase().is_none(),
                "staged acquisition retained a section"
            );
            let result = o.call_child(
                CHILD,
                &ChildOptions {
                    instance_id: Some(serde_json::from_value(input)?),
                    ..Default::default()
                },
                None,
            )?;
            o.context.timer(Duration::from_millis(100))?;
            Ok(result)
        })),
    )?;
    let second = members[1].clone();
    tasks.add_orchestrator(
        HOLDER,
        "",
        &[],
        Some(Box::new(move |o, _| {
            {
                let mut scopes = Scopes::new(o.context)?;
                scopes.lock_entities(&scopes.root(), std::slice::from_ref(&second), None)?;
            }
            o.context.set_status(json!("holding"));
            o.context.wait_event("release")
        })),
    )?;
    let both = (*members).clone();
    tasks.add_orchestrator(
        CANCEL,
        "",
        &[],
        Some(Box::new(move |o, _| {
            {
                let mut scopes = Scopes::new(o.context)?;
                let child = scopes.child(&scopes.root())?;
                match scopes.lock_entities(&child, &both, Some("cancel")) {
                    Err(e) if e.is::<Canceled>() => {}
                    Err(e) => return Err(e),
                    Ok(_) => bail!("grant arrived before the cancel event"),
                }
            }
            ensure!(
                o.context.lock_phase() == Some(LockPhase::Draining),
                "canceled section was lost before grant"
            );
            o.context.set_status(json!("canceled"));
            o.context.wait_event("finish")?;
            Ok(json!(o.context.lock_phase().is_none()))
        })),
    )?;
    let both = (*members).clone();
    tasks.add_orchestrator(
        PROBE,
        "",
        &[],
        Some(Box::new(move |o, input| {
            let index: usize = serde_json::from_value(input)?;
            let target = both.get(index).context("invalid probe target")?;
            {
                let mut scopes = Scopes::new(o.context)?;
                scopes.lock_entities(&scopes.root(), &both, None)?;
            }
            o.context.call_entity(target, "get", None)
        })),
    )?;
    let both = (*members).clone();
    tasks.add_orchestrator(
        OVERSIZED,
        "",
        &[LARGE],
        Some(Box::new(move |o, _| {
            {
                let mut scopes = Scopes::new(o.context)?;
                scopes.lock_entities(&scopes.root(), &both, None)?;
            }
            o.call_activity(LARGE, &"x".repeat(5 << 20), None)
        })),
    )?;
    let both = (*members).clone();
    tasks.add_orchestrator(
        PENDING,
        "",
        &[LARGE],
        Some(Box::new(move |o, _| {
            let mut scopes = Scopes::new(o.context)?;
            let root = scopes.root();
            let lock = scopes.child(&root)?;
            // lock_entities stages its request before running ready siblings.
            // The fail event resumes this branch without canceling the acquisition.
            scopes.enqueue(&root, move |branch| {
                let root = branch.root();
                let fail = branch.listen(&root, "fail")?;
                branch.wait(&fail)?;
                branch.activity(&root, LARGE, json!("x".repeat(5 << 20)))?;
                bail!("oversized activity unexpectedly returned")
            })?;
            scopes.lock_entities(&lock, &both, None)?;
            bail!("pending acquisition completed before oversized failure")
        })),
    )?;
    Ok(tasks)
}

fn query(id: &EntityId, include_transient: bool) -> EntityQuery {
    EntityQuery {
        instance_id_starts_with: Some(id.to_string()),
        include_transient,
        ..Default::default()
    }
}

fn lock_counts(history: &[wire::HistoryEvent]) -> [usize; 3] {
    let mut counts = [0; 3];
    for record in history {
        match &record.event_type {
            Some(Event::EntityLockRequested(_)) => counts[0] += 1,
            Some(Event::EntityLockGranted(_)) => counts[1] += 1,
            Some(Event::EntityUnlockSent(_)) => counts[2] += 1,
            _ => {}
        }
    }
    counts
}

struct Case {
    client: Client,
    members: [EntityId; 2],
    owned: Vec<String>,
    cleanup_entities: Vec<EntityId>,
    commits: mpsc::UnboundedReceiver<Outcome>,
}
impl Case {
    fn own(&mut self) -> String {
        let id = format!("rust-lock-{}", Uuid::new_v4());
        self.owned.push(id.clone());
        id
    }
    async fn start(&mut self, name: &str, input: Value) -> Result<String> {
        let id = self.own();
        let accepted = self
            .client
            .schedule(start_request(&id, name, None, Some(input))?)
            .await?;
        ensure!(accepted == id, "scheduler returned a different ID");
        Ok(id)
    }
    async fn ack(&mut self) -> Result<()> {
        let outcome = timeout(WAIT, self.commits.recv())
            .await?
            .context("registry worker stopped")?;
        ensure!(
            outcome == Outcome::Executed,
            "unexpected settlement {outcome:?}"
        );
        Ok(())
    }
    // Re-read state only when a registry settlement completes. No retry of
    // failed RPCs and no assumed duration for a scheduler turn.
    async fn after_commit(
        &mut self,
        mut observe: impl AsyncFnMut(&mut Client) -> Result<bool>,
    ) -> Result<()> {
        timeout(WAIT, async {
            loop {
                self.ack().await?;
                if observe(&mut self.client).await? {
                    return Ok(());
                }
            }
        })
        .await
        .context("expected state was not committed")?
    }
    async fn history(&mut self, id: &str) -> Result<Vec<wire::HistoryEvent>> {
        Ok(self
            .client
            .history(id, &HistoryQuery::new("", 0, 0)?)
            .await?
            .events)
    }
    async fn output(&mut self, id: &str, value: Value) -> Result<()> {
        let row = self.client.wait(id, WAIT).await?;
        check(&row, id, Status::Completed)?;
        ensure!(
            row.decode_output::<Value>()? == Some(value),
            "unexpected workflow output for {id}"
        );
        Ok(())
    }
    async fn counter(&mut self, id: &EntityId, expected: &str) -> Result<()> {
        let row = self
            .client
            .get_entity(id, true)
            .await?
            .context("counter not found")?;
        ensure!(
            row.instance_id == id.to_string() && row.serialized_state.as_deref() == Some(expected),
            "expected counter {expected}, got {:?}",
            row.serialized_state
        );
        Ok(())
    }
    async fn status(&mut self, id: &str, want: &str) -> Result<()> {
        let serialized = serde_json::to_string(want)?;
        self.after_commit(async |client| {
            let row = client.get(id, true).await?.context("missing lock owner")?;
            check(&row, id, Status::Running)?;
            Ok(row.custom_status.as_deref() == Some(serialized.as_str()))
        })
        .await
    }
    async fn partial(&mut self, name: &str) -> Result<(String, String)> {
        let holder = self.start(HOLDER, Value::Null).await?;
        self.status(&holder, "holding").await?;
        let waiter = self.start(name, Value::Null).await?;
        self.ack().await?;
        let first = &self.members[0];
        let filter = query(first, true);
        // Ownership of a transient row is internal to DTS and does not
        // produce a worker turn. Observe only this exact key until visible.
        let mut cadence = tokio::time::interval(Duration::from_millis(100));
        cadence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        timeout(Duration::from_secs(20), async {
            loop {
                cadence.tick().await;
                let rows = self.client.query_entities(&filter).await?.entities;
                if rows.iter().any(|row| {
                    row.instance_id == first.to_string()
                        && row.locked_by.as_deref() == Some(waiter.as_str())
                }) {
                    return Ok::<_, anyhow::Error>(());
                }
            }
        })
        .await
        .context("first entity never acquired by the waiter")??;
        ensure!(
            lock_counts(&self.history(&waiter).await?) == [1, 0, 0],
            "expected a partially acquired lock set"
        );
        Ok((holder, waiter))
    }
    async fn release(&mut self, id: &str) -> Result<()> {
        self.client.raise_event(id, "release", None).await?;
        check(&self.client.wait(id, WAIT).await?, id, Status::Completed)
    }
    async fn probe(&mut self, index: usize) -> Result<()> {
        let id = self.start(PROBE, json!(index)).await?;
        self.output(&id, json!("available")).await?;
        ensure!(
            lock_counts(&self.history(&id).await?) == [1, 1, 2],
            "probe did not take and release the full set"
        );
        Ok(())
    }
    async fn too_large(&mut self, id: &str) -> Result<()> {
        let state = self.client.wait(id, WAIT).await?;
        check(&state, id, Status::Failed)?;
        let failure = state.failure_details.context("missing size failure")?;
        ensure!(
            failure.error_type == "OrchestratorResponseTooLarge" && failure.is_non_retriable,
            "unexpected failure {failure}"
        );
        Ok(())
    }
}

async fn isolated(scenario: impl AsyncFnOnce(&mut Case) -> Result<()>) -> Result<()> {
    let _guard = isolate().await;
    let client = timeout(WAIT, emulator()).await??;
    let mut connection = timeout(WAIT, emulator()).await??;
    let key = Uuid::new_v4();
    let members = [
        EntityId::new(ENTITY, &format!("{key}-a"))?,
        EntityId::new(ENTITY, &format!("{key}-b"))?,
    ];
    let calls = Arc::new(AtomicUsize::new(0));
    let tasks = registry(&members, Arc::clone(&calls))?;
    let (tx, commits) = mpsc::unbounded_channel();
    let mut case = Case {
        client,
        members,
        owned: Vec::new(),
        cleanup_entities: Vec::new(),
        commits,
    };
    let options = WorkerOptions {
        selection: Selection::Automatic,
        activities: 1,
        orchestrations: 1,
        entities: 1,
        ..Default::default()
    };
    let (owner, handle) = worker_run();
    let worker_id = Uuid::new_v4().to_string();
    let drive = Box::pin(tasks.run_worker(
        &mut connection,
        &worker_id,
        options,
        owner,
        move |outcome| {
            if outcome != Outcome::Heartbeat {
                let _ = tx.send(outcome);
            }
            true
        },
    ));
    let manage = async {
        let result = timeout(BUDGET, scenario(&mut case))
            .await
            .context("lock scenario exceeded its deadline")
            .and_then(|r| r);
        // Cleanup needs the registry worker to finish termination and process delete signals.
        let cleanup = cleanup_owned(
            &mut case.client,
            &case.owned,
            &case.cleanup_entities,
            WAIT,
            async || {
                if case.commits.recv().await.is_none() {
                    std::future::pending::<()>().await;
                }
            },
        )
        .await;
        handle.stop();
        finish_cleanup(result, cleanup)
    };
    let (worker, result) =
        timeout(BUDGET + WAIT + WAIT, async { tokio::join!(drive, manage) }).await?;
    worker?;
    ensure!(
        handle.wait().await == WorkerExit::Drained,
        "worker did not drain"
    );
    ensure!(
        calls.load(Ordering::SeqCst) == 0,
        "oversized activity reached execution"
    );
    result
}
