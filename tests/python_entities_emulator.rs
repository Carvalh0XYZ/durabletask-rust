//! Emulator cases adapted from Microsoft's durabletask-python DTS suites (MIT).
#![cfg(feature = "emulator-tests")]

use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, ClientError, Context, EntityId, OrchestrationQuery, Purge, PurgeFilter,
    SignalEntityOptions, Workflow,
    activity_context::ActivityHost,
    entity_dispatch::{EntityContext, EntityRegistry},
    entity_query::{CleanEntityStorageOptions, CleanupMode, EntityQuery},
    entity_turns::{Parameter, PythonEntity, PythonEntityExecutor},
    executor_turns::{EntityTurn, EntityWorkflow},
    python_workflows::{replay_dts_entities, replay_dts_workflow, signal_deadline},
    start_request,
    wire::{
        OrchestrationStatus::{Completed, Failed},
        history_event::EventType as E,
        orchestrator_action::OrchestratorActionType as A,
        work_item::Request,
        *,
    },
    worker_filters::{Settlement, WorkerIntake, WorkerIo},
    worker_options::{Registry, Selection, WorkerOptions},
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    cell::Cell,
    time::{Duration, SystemTime},
};
use uuid::Uuid;

const LIMIT: Duration = Duration::from_secs(30);
static HUB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const FUNCTION: &str = "pyledger";
const CLASS: &str = "pybalance";
const ROOT: &str = "py_ledger_flow";
const REPAIR: &str = "py_repair";
const FIRST: &str = "py_first";
const SECOND: &str = "py_second";
fn unique() -> String {
    Uuid::new_v4().simple().to_string()
}
fn now() -> Timestamp {
    SystemTime::now().into()
}
fn shifted(t: Timestamp, seconds: i64) -> Timestamp {
    Timestamp {
        seconds: t.seconds + seconds,
        ..t
    }
}

fn instant(t: Timestamp) -> (i64, i32) {
    (t.seconds, t.nanos)
}

fn completed_at(state: &OrchestrationState) -> Result<Timestamp> {
    state
        .completed_timestamp
        .or(state.last_updated_timestamp)
        .context("missing scheduler completion time")
}

#[tokio::test]
async fn client_delayed_signal_is_deferred() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    let target = EntityId::python(CLASS, &format!("client-delay-{}", unique()))?;
    assert!(s.client.get_entity(&target, true).await?.is_none());
    let clock = unique();
    s.schedule(&clock, REPAIR, None).await?;
    let origin = completed_at(&s.finish(&clock, REPAIR, Completed, None).await?)?;
    s.deferred = Some(target.to_string());
    s.client
        .signal_entity_with_options(
            &target,
            "ping",
            SignalEntityOptions {
                scheduled_time: Some(signal_deadline(origin, Duration::from_secs(4))?),
                ..Default::default()
            },
        )
        .await?;
    s.observe_delay(&target, origin, None).await?;
    s.remove(&clock).await
}

#[tokio::test]
async fn orchestration_delayed_signal_is_deferred() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    let target = EntityId::python(CLASS, &format!("orch-delay-{}", unique()))?;
    assert!(s.client.get_entity(&target, true).await?.is_none());
    s.deferred = Some(target.to_string());
    let sender = format!("delayed-{}", unique());
    s.schedule(&sender, ROOT, Some(json!(target.key()))).await?;
    let state = s.finish(&sender, ROOT, Completed, None).await?;
    let (seconds, nanos) = state
        .decode_output::<(i64, i32)>()?
        .context("missing sender clock")?;
    s.observe_delay(
        &target,
        Timestamp { seconds, nanos },
        Some(completed_at(&state)?),
    )
    .await?;
    s.remove(&sender).await
}

#[tokio::test]
async fn entity_signals_persist_class_and_function_state_and_query_metadata() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    for name in [CLASS, FUNCTION] {
        let id = EntityId::python(name, &unique())?;
        assert!(s.client.get_entity(&id, true).await?.is_none());
        s.signal(&id, "increment", None).await?;
        let row = s.read(&id).await?;
        assert!(row.locked_by.is_none());
        let modified = row.last_modified_time.context("missing entity timestamp")?;
        let observed = now();
        assert!((modified.seconds, modified.nanos) < (observed.seconds, observed.nanos));
        assert_eq!(row.serialized_state.as_deref(), Some("1"));
    }
    let prefix = unique();
    let a = EntityId::python(FUNCTION, &format!("{prefix}a"))?;
    let b = EntityId::python(FUNCTION, &format!("{prefix}b"))?;
    s.signal(&a, "set", Some(json!(5))).await?;
    s.signal(&b, "set", Some(json!(20))).await?;
    let mut q = EntityQuery {
        exclude_state: true,
        page_size: Some(1),
        instance_id_starts_with: Some(format!("@{FUNCTION}@{prefix}")),
        ..Default::default()
    };
    let hidden = s.client.get_all_entities(&q).await?;
    assert_eq!(hidden.len(), 2);
    assert!(hidden.iter().all(|r| r.serialized_state.is_none()));
    q.exclude_state = false;
    for (id, value) in [(&a, "5"), (&b, "20")] {
        q.instance_id_starts_with = Some(id.to_string());
        let rows = s.client.get_all_entities(&q).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].instance_id, id.to_string());
        assert_eq!(rows[0].serialized_state.as_deref(), Some(value));
    }
    let stamp = s
        .read(&a)
        .await?
        .last_modified_time
        .context("missing modified time")?;
    q.instance_id_starts_with = Some(a.to_string());
    q.last_modified_from = Some(shifted(stamp, -1));
    q.last_modified_to = Some(shifted(stamp, 1));
    assert_eq!(s.client.get_all_entities(&q).await?.len(), 1);
    q.last_modified_from = Some(shifted(stamp, 1));
    q.last_modified_to = Some(shifted(stamp, 3601));
    assert!(s.client.get_all_entities(&q).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn workflow_calls_signals_and_entity_effects_cross_the_scheduler() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    for mode in ["classsignal", "signal", "classcall", "call", "relay"] {
        let id = format!("{mode}-{}", unique());
        let target = EntityId::python(
            if mode.starts_with("class") {
                CLASS
            } else {
                FUNCTION
            },
            &id,
        )?;
        let expected = if mode == "relay" {
            EntityId::python(FUNCTION, &format!("to-{id}"))?
        } else {
            target
        };
        s.schedule(&id, ROOT, None).await?;
        let state = s.finish(&id, ROOT, Completed, Some(&expected)).await?;
        assert!(state.input.is_none() && state.output.is_none() && state.custom_status.is_none());
        assert_eq!(
            s.read(&expected).await?.serialized_state.as_deref(),
            Some("1")
        );
        s.remove(&id).await?;
    }
    let id = unique();
    let source = EntityId::python(FUNCTION, &id)?;
    s.client
        .signal_entity(&source, "start", &Uuid::new_v4().to_string(), None)
        .await?;
    let state = s.finish(&id, REPAIR, Completed, Some(&source)).await?;
    assert_eq!(state.output.as_deref(), Some(r#""Complete""#));
    s.remove(&id).await?;
    Ok(())
}

#[tokio::test]
async fn operation_failures_are_catchable_and_lock_release_restores_access() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    for mode in [
        "classhandled",
        "handled",
        "classunhandled",
        "unhandled",
        "classrecover",
        "recover",
    ] {
        let id = format!("{mode}-{}", unique());
        let target = EntityId::python(
            if mode.starts_with("class") {
                CLASS
            } else {
                FUNCTION
            },
            &id,
        )?;
        let expected = format!(
            "Operation 'fail' on entity '{target}' failed with error: Something went wrong!"
        );
        s.schedule(&id, ROOT, None).await?;
        let status = if mode.ends_with("unhandled") {
            Failed
        } else {
            Completed
        };
        let state = s.finish(&id, ROOT, status, Some(&target)).await?;
        if status == Failed {
            let details = state.failure_details.context("missing task failure")?;
            assert_eq!(details.error_type, "durabletask.task.TaskFailedError");
            assert_eq!(details.error_message, expected);
        } else if mode.ends_with("recover") {
            assert_eq!(state.output.as_deref(), Some("2"));
        } else {
            assert_eq!(state.decode_output::<String>()?, Some(expected));
        }
        s.remove(&id).await?;
    }
    Ok(())
}

#[tokio::test]
async fn locked_calls_exclude_competitors_and_release_after_user_exit() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    for mode in ["lock", "throw", "forgot"] {
        let key = unique();
        let target = EntityId::python(FUNCTION, &key)?;
        for round in 1..=2 {
            let id = format!("{mode}-{key}-{round}");
            s.schedule(&id, ROOT, None).await?;
            let status = if mode == "throw" { Failed } else { Completed };
            let state = s.finish(&id, ROOT, status, Some(&target)).await?;
            assert!(
                state.input.is_none() && state.output.is_none() && state.custom_status.is_none()
            );
            if mode == "throw" {
                assert!(
                    state
                        .failure_details
                        .unwrap()
                        .error_message
                        .contains("user exit")
                );
            }
            assert_eq!(
                s.read(&target).await?.serialized_state,
                Some(round.to_string())
            );
            s.remove(&id).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn terminal_queries_page_payloads_and_purge_verified_windows() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    let prefix = unique();
    let mut states = Vec::new();
    for (n, input) in ["Hello", "fail", "later"].into_iter().enumerate() {
        let id = format!("{prefix}-{n}");
        s.schedule(&id, REPAIR, Some(json!(input))).await?;
        states.push(
            s.finish(&id, REPAIR, if n == 1 { Failed } else { Completed }, None)
                .await?,
        );
    }
    let mut q = OrchestrationQuery::python(None, None, None, Some(2), false);
    q.instance_id_prefix = Some(prefix);
    let page = s.client.query_instances(&q).await?;
    assert!(
        page.continuation_token
            .as_deref()
            .is_some_and(|t| !t.is_empty() && t != "0")
    );
    let rows = s.client.get_all_orchestration_states(&q).await?;
    assert_eq!(rows.len(), 3);
    for state in &states {
        let selected: Vec<_> = rows
            .iter()
            .filter(|r| r.instance_id == state.instance_id)
            .collect();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].orchestration_status, state.orchestration_status);
        assert!(selected[0].input.is_none() && selected[0].output.is_none());
        if state.orchestration_status == i32::from(Completed) {
            assert!(selected[0].failure_details.is_none());
        }
    }
    q.fetch_inputs_and_outputs = true;
    q.runtime_status = vec![Completed];
    let rows = s.client.get_all_orchestration_states(&q).await?;
    assert_eq!(rows.len(), 2);
    let first = rows
        .iter()
        .find(|r| r.instance_id == states[0].instance_id)
        .context("missing first")?;
    assert_eq!(first.input.as_deref(), Some(r#""Hello""#));
    assert_eq!(first.output.as_deref(), Some(r#""Complete""#));
    assert!(first.failure_details.is_none());
    q.runtime_status = vec![Failed];
    let rows = s.client.get_all_orchestration_states(&q).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].instance_id, states[1].instance_id);
    assert!(rows[0].failure_details.is_some());
    let at = states[0]
        .created_timestamp
        .context("missing creation time")?;
    q.runtime_status.clear();
    q.created_time_from = Some(shifted(at, -1));
    q.created_time_to = Some(shifted(at, 1));
    assert!(
        s.client
            .get_all_orchestration_states(&q)
            .await?
            .iter()
            .any(|r| r.instance_id == states[0].instance_id)
    );
    q.created_time_from = Some(shifted(at, 1));
    q.created_time_to = Some(shifted(at, 3601));
    assert!(
        !s.client
            .get_all_orchestration_states(&q)
            .await?
            .iter()
            .any(|r| r.instance_id == states[0].instance_id)
    );
    s.remove(&states[0].instance_id).await?;
    for (state, status) in [(&states[1], Failed), (&states[2], Completed)] {
        let at = state.created_timestamp.context("missing timestamp")?;
        let filter = OrchestrationQuery {
            runtime_status: vec![status],
            created_time_from: Some(shifted(at, -1)),
            created_time_to: Some(shifted(at, 1)),
            ..Default::default()
        };
        let owned = s.client.get_all_orchestration_states(&filter).await?;
        ensure!(
            owned.len() == 1 && owned[0].instance_id == state.instance_id,
            "refusing purge outside test ownership"
        );
        let before = s
            .client
            .get(&state.instance_id, true)
            .await?
            .context("purge target absent")?;
        assert_eq!(before.orchestration_status, i32::from(status));
        let purge = PurgeFilter {
            runtime_status: filter.runtime_status,
            created_time_from: filter.created_time_from,
            created_time_to: filter.created_time_to,
        };
        let result = s
            .client
            .purge_instances(Purge::filtered(purge, true, None))
            .await?;
        assert_eq!(result.deleted_instance_count, 1);
        assert!(s.client.get(&state.instance_id, true).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn rewind_retries_only_failed_attempts_and_rejects_invalid_roots() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    let missing = s.client.rewind(&unique(), None).await.unwrap_err();
    assert_eq!(
        missing.downcast_ref::<ClientError>(),
        Some(&ClientError::InstanceNotFound)
    );
    for (mode, reason, attempts, output) in [
        ("hello", Some("fixed"), 2, json!("Hello, World!")),
        ("without", None, 2, json!("ok")),
        (
            "saved",
            Some("retry"),
            2,
            json!(["first:test", "second:test"]),
        ),
        ("twice", Some("again"), 3, json!("Hello, World!")),
    ] {
        let id = unique();
        s.flow.reset(attempts);
        s.schedule(&id, REPAIR, Some(json!(mode))).await?;
        let mut previous = None;
        for attempt in 1..=attempts {
            let status = if attempt == attempts {
                Completed
            } else {
                Failed
            };
            let state = s.finish(&id, REPAIR, status, None).await?;
            let current = state.execution_id.context("missing execution ID")?;
            assert_ne!(previous.as_ref(), Some(&current));
            previous = Some(current);
            assert_eq!(s.flow.second.get(), attempt);
            assert_eq!(s.flow.first.get(), usize::from(mode == "saved"));
            if status == Failed {
                assert!(
                    state
                        .failure_details
                        .unwrap()
                        .error_message
                        .contains("offline")
                );
                s.client.rewind(&id, reason.map(str::to_owned)).await?;
            } else {
                assert_eq!(
                    serde_json::from_str::<Value>(state.output.as_deref().unwrap())?,
                    output
                );
            }
        }
        let error = s.client.rewind(&id, None).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClientError>(),
            Some(&ClientError::InvalidState)
        );
        s.remove(&id).await?;
    }
    Ok(())
}

#[tokio::test]
async fn rewind_recovers_retained_and_purged_children_on_dts() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    for purge in [false, true] {
        let id = unique();
        let child = format!("child-{id}");
        s.flow.reset(2);
        s.schedule(&id, REPAIR, Some(json!("parent"))).await?;
        s.finish(&id, REPAIR, Failed, None).await?;
        assert_eq!(s.flow.second.get(), 1);
        let failed = s.client.get(&child, true).await?.context("child absent")?;
        assert_eq!(failed.orchestration_status, i32::from(Failed));
        if purge {
            s.remove(&child).await?;
        }
        s.client.rewind(&id, Some("child repaired".into())).await?;
        let state = s.finish(&id, REPAIR, Completed, None).await?;
        assert_eq!(
            state.decode_output::<String>()?.as_deref(),
            Some("parent:child:data")
        );
        assert_eq!(s.flow.second.get(), 2);
        s.remove(&id).await?;
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_of_deleted_class_state_reports_scheduler_owned_cleanup() -> Result<()> {
    let _guard = HUB.lock().await;
    let mut s = Session::open().await?;
    let id = EntityId::python(CLASS, &unique())?;
    s.signal(&id, "increment", None).await?;
    assert_eq!(s.read(&id).await?.serialized_state.as_deref(), Some("1"));
    s.signal(&id, "delete", None).await?;
    assert!(
        s.client
            .get_entity(&id, true)
            .await?
            .is_none_or(|row| row.serialized_state.is_none())
    );
    let result = s
        .client
        .clean_entity_storage(&CleanEntityStorageOptions {
            mode: CleanupMode::Python,
            ..Default::default()
        })
        .await?;
    assert_eq!(result.empty_entities_removed, 0);
    assert_eq!(result.orphaned_locks_released, 0);
    Ok(())
}

fn ledger(ctx: &mut EntityContext<'_>) -> Result<Option<Value>> {
    match ctx.operation() {
        "ping" => {
            ensure!(ctx.state::<Value>()?.is_none(), "duplicate ping");
            ctx.set_state(&"pong")?;
        }
        "increment" => {
            let n = ctx.state::<i64>()?.unwrap_or_default();
            ctx.set_state(&(n + 1))?;
        }
        "set" => {
            let n = ctx.input::<i64>()?;
            ctx.set_state(&n)?;
        }
        "fail" => bail!("Something went wrong!"),
        "delete" => ctx.delete_state(),
        "relay" => {
            let other = EntityId::python(FUNCTION, &format!("to-{}", ctx.id().key()))?;
            ctx.signal(&other, "increment", None, None)?;
        }
        "start" => {
            let instance_id = ctx.id().key().to_owned();
            ctx.start_orchestration(StartNewOrchestrationAction {
                name: REPAIR.into(),
                instance_id,
                ..Default::default()
            })?;
        }
        _ => bail!("unexpected ledger operation"),
    }
    Ok(None)
}
struct Balance;
impl PythonEntity for Balance {
    fn signature(&self, name: &str) -> Option<&[Parameter]> {
        match name {
            "increment" | "ping" | "fail" | "delete" => Some(&[]),
            _ => None,
        }
    }
    fn invoke(&self, ctx: &mut EntityContext<'_>, args: &[Value]) -> Result<Option<Value>> {
        ensure!(args.is_empty(), "unexpected arguments");
        ledger(ctx)
    }
}
struct Owner;
impl EntityWorkflow for Owner {
    const NAME: &'static str = ROOT;
    fn run(&self, ctx: &mut Context<'_>, turn: &mut EntityTurn, input: Value) -> Result<Value> {
        let instance = ctx.instance_id;
        let (mode, suffix) = instance.split_once('-').context("missing mode")?;
        if mode == "delayed" {
            let target = EntityId::python(CLASS, input.as_str().context("missing target key")?)?;
            let origin = ctx.current_utc_datetime()?;
            let due = signal_deadline(origin, Duration::from_secs(4))?;
            ctx.signal_entity_at(&target, "ping", None, Some(due))?;
            return Ok(json!([origin.seconds, origin.nanos]));
        }
        let locked = matches!(mode, "lock" | "throw" | "forgot");
        let key = if locked {
            suffix.split_once('-').context("missing attempt")?.0
        } else {
            instance
        };
        let id = EntityId::python(
            if mode.starts_with("class") {
                CLASS
            } else {
                FUNCTION
            },
            key,
        )?;
        if mode.ends_with("signal") {
            ctx.signal_entity(&id, "increment", None)?;
            return Ok(Value::Null);
        }
        if locked || mode.ends_with("recover") {
            let grant = turn.acquire(ctx, std::slice::from_ref(&id))?;
            ctx.await_event(&grant)?;
        }
        if mode.ends_with("recover") || mode.ends_with("handled") {
            let recover = mode.ends_with("recover");
            let mut caught = 0;
            for index in 0..if recover { 2 } else { 1 } {
                let answer = turn.call(ctx, &id, "fail", None)?.wait::<Value>(ctx);
                let error = match answer {
                    Err(error) => error,
                    Ok(_) => bail!("expected entity failure"),
                };
                let Some(cause) = Context::python_task_failure(&error) else {
                    return Err(error);
                };
                if mode.ends_with("unhandled") {
                    return Err(error);
                }
                if !recover {
                    return Ok(json!(cause.error_message));
                }
                ensure!(
                    cause.error_message.contains("Something went wrong!"),
                    "wrong failure"
                );
                caught += 1;
                if index == 0 {
                    turn.release(ctx)?;
                }
            }
            return Ok(json!(caught));
        }
        if locked {
            ensure!(
                ctx.signal_entity(&id, "delete", None).is_err(),
                "signal allowed while locked"
            );
        }
        let call = turn.call(
            ctx,
            &id,
            if mode == "relay" {
                "relay"
            } else {
                "increment"
            },
            None,
        )?;
        if locked {
            ensure!(
                turn.call(ctx, &id, "increment", None).is_err(),
                "double call allowed"
            );
        }
        call.wait::<Value>(ctx)?;
        if mode == "throw" {
            bail!("user exit");
        }
        if mode == "lock" {
            turn.release(ctx)?;
        }
        Ok(Value::Null)
    }
}

#[derive(Default)]
struct Repair {
    first: Cell<usize>,
    second: Cell<usize>,
    succeeds: Cell<usize>,
}
impl Repair {
    fn reset(&self, attempts: usize) {
        self.first.set(0);
        self.second.set(0);
        self.succeeds.set(attempts);
    }
}
impl Workflow for Repair {
    const NAME: &'static str = REPAIR;
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[FIRST, SECOND];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        if input == "delay-checkpoint" {
            ctx.timer(Duration::from_secs(1))?;
            return Ok(Value::Null);
        }
        if input == "fail" {
            bail!("Orchestration failed")
        }
        if input == "parent" {
            let action = A::CreateSubOrchestration(CreateSubOrchestrationAction {
                instance_id: format!("child-{}", ctx.instance_id),
                name: REPAIR.into(),
                input: Some(json!("data").to_string()),
                ..Default::default()
            });
            let child = ctx
                .python_call::<String>(action, None, None, None)?
                .context("missing child output")?;
            return Ok(json!(format!("parent:{child}")));
        }
        let mut invoke = |name: &str, data: Value| -> Result<Value> {
            let action = A::ScheduleTask(ScheduleTaskAction {
                name: name.into(),
                input: Some(data.to_string()),
                ..Default::default()
            });
            ctx.python_call(action, None, None, None)?
                .context("missing result")
        };
        match input.as_str() {
            Some("saved") => Ok(json!([
                invoke(FIRST, json!("test"))?,
                invoke(SECOND, json!("test"))?
            ])),
            Some("data") => invoke(SECOND, input),
            Some("hello" | "twice") => invoke(SECOND, json!("World")),
            Some("without") => invoke(SECOND, Value::Null),
            _ => Ok(json!("Complete")),
        }
    }
    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        if name == FIRST {
            self.first.set(self.first.get() + 1);
            return Ok(json!(format!(
                "first:{}",
                input.as_str().context("missing input")?
            )));
        }
        ensure!(name == SECOND, "unknown activity");
        self.second.set(self.second.get() + 1);
        ensure!(self.second.get() >= self.succeeds.get(), "offline");
        Ok(match input.as_str() {
            Some("test") => json!("second:test"),
            Some("data") => json!("child:data"),
            Some(other) => json!(format!("Hello, {other}!")),
            None => json!("ok"),
        })
    }
}

struct Session {
    deferred: Option<String>,
    client: Client,
    stream: tonic::Streaming<WorkItem>,
    flow: Repair,
    functions: EntityRegistry,
    class: PythonEntityExecutor,
}

impl Session {
    async fn open() -> Result<Self> {
        ensure!(
            std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
            "emulator tests require isolated CI"
        );
        let mut client = Client::emulator(8080, "default").await?;
        let subscription = WorkerOptions {
            selection: Selection::Automatic,
            orchestrations: 1,
            activities: 1,
            entities: 1,
            ..Default::default()
        }
        .prepare(Registry {
            orchestrations: &[(ROOT, ""), (REPAIR, "")],
            activities: &[(FIRST, ""), (SECOND, "")],
            entities: &[FUNCTION, CLASS],
        })?;
        let request = subscription.request();
        ensure!(
            request
                .work_item_filters
                .as_ref()
                .is_some_and(|f| f.orchestrations.len() == 2
                    && f.activities.len() == 2
                    && f.entities.len() == 2),
            "expected scoped work filters"
        );
        let stream = client.open(&unique(), request, Default::default()).await?;
        let mut functions = EntityRegistry::default();
        functions.register(FUNCTION, ledger)?;
        Ok(Self {
            client,
            stream,
            deferred: None,
            flow: Repair::default(),
            functions,
            class: PythonEntityExecutor::new(CLASS, Balance)?,
        })
    }
    async fn observe_delay(
        &mut self,
        target: &EntityId,
        origin: Timestamp,
        sender_completed: Option<Timestamp>,
    ) -> Result<()> {
        // Keep serving entity work while the scheduler runs the one-second timer.
        let checkpoint = unique();
        self.schedule(&checkpoint, REPAIR, Some(json!("delay-checkpoint")))
            .await?;
        let state = self.finish(&checkpoint, REPAIR, Completed, None).await?;
        let accepted = state
            .created_timestamp
            .context("missing checkpoint creation time")?;
        let observed = completed_at(&state)?;
        ensure!(
            instant(accepted) >= instant(origin),
            "scheduler clocks out of order"
        );
        ensure!(
            instant(observed) >= instant(shifted(accepted, 1)),
            "short checkpoint"
        );
        ensure!(
            instant(observed) < instant(shifted(origin, 4)),
            "missed negative observation window"
        );
        let early = self.client.get_entity(target, true).await?;
        assert!(
            early.is_none_or(|row| row.serialized_state.is_none()),
            "ping persisted too early"
        );
        self.deferred = None;
        self.drive(None, Some(target)).await?;
        let row = self.read(target).await?;
        assert_eq!(row.serialized_state.as_deref(), Some(r#""pong""#));
        let delivered = row
            .last_modified_time
            .context("missing persisted delivery time")?;
        // For the client, checkpoint creation bounds submission from above.
        // For the sender, replay supplied the exact clock used for scheduling.
        let sent = if let Some(done) = sender_completed {
            ensure!(
                instant(done) <= instant(accepted),
                "checkpoint preceded sender completion"
            );
            origin
        } else {
            accepted
        };
        assert!(
            instant(delivered) >= instant(shifted(sent, 3)),
            "ping delivered too early"
        );
        self.remove(&checkpoint).await
    }

    async fn schedule(&mut self, id: &str, name: &str, input: Option<Value>) -> Result<()> {
        let request = start_request(id, name, None, input)?;
        assert_eq!(self.client.schedule(request).await?, id);
        Ok(())
    }
    async fn remove(&mut self, id: &str) -> Result<()> {
        ensure!(
            self.client.get(id, true).await?.is_some(),
            "missing purge target"
        );
        assert!(self.client.purge(id, true).await?.deleted_instance_count >= 1);
        assert!(self.client.get(id, true).await?.is_none());
        Ok(())
    }
    async fn signal(&mut self, id: &EntityId, operation: &str, input: Option<Value>) -> Result<()> {
        self.client
            .signal_entity(id, operation, &Uuid::new_v4().to_string(), input)
            .await?;
        self.drive(None, Some(id)).await
    }
    async fn read(&mut self, id: &EntityId) -> Result<EntityMetadata> {
        let row = self
            .client
            .get_entity(id, true)
            .await?
            .context("entity not found")?;
        ensure!(row.instance_id == id.to_string(), "unexpected entity");
        Ok(row)
    }
    async fn finish(
        &mut self,
        id: &str,
        name: &str,
        status: OrchestrationStatus,
        entity: Option<&EntityId>,
    ) -> Result<OrchestrationState> {
        self.drive(Some(id), entity).await?;
        let state = self.client.wait(id, LIMIT).await?;
        assert_eq!(state.instance_id, id);
        assert_eq!(state.name, name);
        assert_eq!(
            state.orchestration_status,
            i32::from(status),
            "{:?}",
            state.failure_details
        );
        assert_eq!(state.failure_details.is_some(), status == Failed);
        Ok(state)
    }
    // Every iteration awaits a real work item. Stop only after the required
    // terminal and entity acknowledgements, regardless of arrival order.
    async fn drive(&mut self, mut owner: Option<&str>, entity: Option<&EntityId>) -> Result<()> {
        let mut target = entity.map(ToString::to_string);
        tokio::time::timeout(LIMIT, async {
            while owner.is_some() || target.is_some() {
                let item = Client::receive(&mut self.stream, Default::default())
                    .await?
                    .context("closed scheduler stream")?;
                if matches!(item.request, Some(Request::HealthPing(_))) {
                    continue;
                }
                let token = item.completion_token;
                ensure!(!token.is_empty(), "missing completion token");
                let settlement = match item.request.context("missing scheduler request")? {
                    Request::OrchestratorRequest(body) => {
                        let body = self
                            .client
                            .prepare_orchestrator_request(
                                body,
                                Default::default(),
                                Default::default(),
                            )
                            .await?;
                        let start = body
                            .past_events
                            .iter()
                            .chain(&body.new_events)
                            .find_map(|e| match &e.event_type {
                                Some(E::ExecutionStarted(s)) => Some(s.name.as_str()),
                                _ => None,
                            })
                            .context("missing execution start")?;
                        let mut reply = match start {
                            ROOT => replay_dts_entities(&Owner, body)?,
                            REPAIR => replay_dts_workflow(&self.flow, body)?,
                            _ => bail!("unregistered workflow"),
                        };
                        if owner == Some(reply.instance_id.as_str())
                            && reply.actions.iter().any(|a| {
                                matches!(
                                    &a.orchestrator_action_type,
                                    Some(A::CompleteOrchestration(_))
                                )
                            })
                        {
                            owner = None;
                        }
                        reply.completion_token = token;
                        Settlement::Orchestration(reply)
                    }
                    Request::ActivityRequest(body) => {
                        let mut reply = ActivityHost::default().execute(body, |ctx, input| {
                            self.flow.activity(
                                ctx.activity.instance_id,
                                ctx.activity.task_id,
                                ctx.activity.name,
                                input,
                            )
                        })?;
                        reply.completion_token = token;
                        Settlement::Activity(reply)
                    }
                    delivery @ (Request::EntityRequest(_) | Request::EntityRequestV2(_)) => {
                        let instance = match &delivery {
                            Request::EntityRequest(legacy) => &legacy.instance_id,
                            Request::EntityRequestV2(native) => &native.instance_id,
                            _ => unreachable!(),
                        };
                        ensure!(
                            self.deferred.as_ref() != Some(instance),
                            "entity delivered before checkpoint"
                        );
                        let id = EntityId::parse_python(instance)?;
                        if target.as_ref() == Some(instance) {
                            target = None;
                        }
                        let reply = match (id.name(), delivery) {
                            (CLASS, Request::EntityRequest(batch)) => {
                                self.class.execute(batch, token)?
                            }
                            (CLASS, Request::EntityRequestV2(native)) => {
                                self.class.execute_v2(native, token)?
                            }
                            (FUNCTION, Request::EntityRequest(batch)) => {
                                self.functions.execute(batch, token)?
                            }
                            (FUNCTION, Request::EntityRequestV2(native)) => {
                                self.functions.execute_v2(native, token)?
                            }
                            _ => bail!("unregistered entity"),
                        };
                        ensure!(reply.failure_details.is_none(), "entity batch failed");

                        Settlement::Entity(reply)
                    }
                    Request::HealthPing(_) => unreachable!(),
                };
                self.client.settle(settlement).await?;
            }
            Ok(())
        })
        .await?
    }
}
