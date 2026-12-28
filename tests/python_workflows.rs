//! Local Python workflow behaviors from Microsoft durabletask-python (MIT).
use anyhow::{Result, bail, ensure};
use durabletask::{
    Context, EntityId, InstanceIdQuery, OrchestrationQuery, Purge, PurgeFilter, PythonRetryPolicy,
    SignalEntityOptions, Workflow,
    entity_dispatch::{EntityContext, EntityRegistry},
    entity_query::EntityQuery,
    entity_turns::{Parameter, PythonEntity},
    executor_turns::Activities,
    python_workflows::LocalHub,
    wire::{
        OrchestrationStatus::{Completed, Failed, Running},
        history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
        *,
    },
};
use prost_types::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn at(offset: i64) -> Timestamp {
    Timestamp {
        seconds: 1_767_225_600 + offset,
        nanos: 0,
    }
}
fn hub() -> LocalHub {
    LocalHub::new(at(0), 128).unwrap()
}
fn output(h: &LocalHub, id: &str) -> Result<Value> {
    let s = h.state(id).unwrap();
    assert_eq!(
        s.orchestration_status,
        i32::from(Completed),
        "{:?}",
        s.failure_details
    );
    Ok(serde_json::from_str(s.output.as_deref().unwrap())?)
}
fn call(ctx: &mut Context<'_>, name: &str, input: Value) -> Result<Value> {
    let action = Action::ScheduleTask(ScheduleTaskAction {
        name: name.into(),
        input: Some(input.to_string()),
        ..Default::default()
    });
    Ok(
        durabletask::python_task_site!(ctx.python_call::<Value>(action, None, None, None))?
            .unwrap(),
    )
}

#[derive(Serialize, Deserialize)]
struct Order {
    customer: String,
    items: Vec<Item>,
}
#[derive(Serialize, Deserialize)]
struct Item {
    name: String,
    quantity: i64,
    unit_price: f64,
}
fn order(customer: &str, items: &[(&str, i64, f64)]) -> Value {
    json!(Order {
        customer: customer.into(),
        items: items
            .iter()
            .map(|&(name, quantity, unit_price)| Item {
                name: name.into(),
                quantity,
                unit_price
            })
            .collect()
    })
}
#[derive(Default)]
struct Process(Arc<Mutex<Vec<String>>>);
fn order_activity(name: &str, input: Value) -> Result<Value> {
    match name {
        "validate_order" => {
            let order: Order = serde_json::from_value(input)?;
            ensure!(
                !order.items.is_empty(),
                "Order must contain at least one item"
            );
            for item in order.items {
                ensure!(
                    item.quantity > 0,
                    "Invalid quantity for '{}': {}",
                    item.name,
                    item.quantity
                );
                ensure!(item.unit_price >= 0.0, "Invalid price for '{}'", item.name);
            }
            Ok(Value::Null)
        }
        "calculate_total" => {
            let items: Vec<Item> = serde_json::from_value(input)?;
            Ok(json!(
                items
                    .iter()
                    .map(|item| item.quantity as f64 * item.unit_price)
                    .sum::<f64>()
            ))
        }
        "process_payment" => {
            let amount = input.as_f64().unwrap();
            ensure!(amount > 0.0, "Payment amount must be positive");
            Ok(json!(format!("PAY-{}", (amount * 100.0) as i64)))
        }
        "ship_item" => Ok(json!(format!(
            "TRACK-{}",
            input.as_str().unwrap().to_uppercase()
        ))),
        _ => bail!("unexpected order activity"),
    }
}
impl Workflow for Process {
    const NAME: &'static str = "process_order";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[
        "validate_order",
        "calculate_total",
        "process_payment",
        "ship_item",
        "send_confirmation",
    ];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let order: Order = serde_json::from_value(input.clone())?;
        call(ctx, "validate_order", input)?;
        let total = call(ctx, "calculate_total", json!(order.items))?;
        let paid = call(ctx, "process_payment", total.clone())?;
        let mut fan = Activities::new();
        let shipments: Vec<_> = order
            .items
            .iter()
            .map(|i| fan.schedule("ship_item", json!(i.name), None))
            .collect();
        let all = fan.when_all(&shipments)?;
        let tracking: Vec<String> = serde_json::from_value(fan.wait(ctx, &all)?)?;
        let text = format!(
            "Order for {} confirmed. Payment: {}. Tracking: {}",
            order.customer,
            paid.as_str().unwrap(),
            tracking.join(", ")
        );
        call(ctx, "send_confirmation", json!(text))?;
        Ok(
            json!({"order_id":paid,"total":total,"items_processed":tracking.len(),"status":"completed"}),
        )
    }
    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        if name == "send_confirmation" {
            self.0.lock().unwrap().push(serde_json::from_value(input)?);
            Ok(Value::Null)
        } else {
            order_activity(name, input)
        }
    }
}

struct Approval;
impl Workflow for Approval {
    const NAME: &'static str = "order_with_approval";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["calculate_total"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let total = call(ctx, "calculate_total", input["items"].clone())?;
        if total.as_f64().unwrap() >= 500.0 {
            let decision = ctx.wait_any_event(&["approval"], Duration::from_secs(30))?;
            let status = match decision {
                None => Some("cancelled-timeout"),
                Some((_, Value::Bool(false))) => Some("rejected"),
                Some((_, Value::Bool(true))) => None,
                _ => bail!("invalid decision"),
            };
            if let Some(status) = status {
                return Ok(
                    json!({"order_id":"N/A","total":total,"items_processed":0,"status":status}),
                );
            }
        }
        let child = Action::CreateSubOrchestration(CreateSubOrchestrationAction {
            instance_id: format!("{}-order", ctx.instance_id),
            name: Process::NAME.into(),
            input: Some(input.to_string()),
            ..Default::default()
        });
        Ok(ctx.python_call(child, None, None, None)?.unwrap())
    }
    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        order_activity(name, input)
    }
}

#[test]
fn shipping_runs_once_per_item_before_one_confirmation() -> Result<()> {
    let mut h = hub();
    let process = Process::default();
    let sent = Arc::clone(&process.0);
    h.register(process)?;
    h.start(
        Process::NAME,
        "single",
        order("Alice", &[("Widget", 2, 10.0)]),
    )?;
    h.start(
        Process::NAME,
        "multi",
        order(
            "Bob",
            &[
                ("Widget", 3, 25.0),
                ("Gadget", 1, 99.99),
                ("Doohickey", 5, 4.5),
            ],
        ),
    )?;
    for (id, total, count) in [("single", 20.0, 1), ("multi", 197.49, 3)] {
        let result = output(&h, id)?;
        assert_eq!(result["total"], total);
        assert_eq!(result["items_processed"], count);
        assert_eq!(result["status"], "completed");
    }
    let log = sent.lock().unwrap();
    assert_eq!(log.len(), 2);
    assert!(log[1].ends_with("Tracking: TRACK-WIDGET, TRACK-GADGET, TRACK-DOOHICKEY"));
    let events = h.history("multi").unwrap();
    assert!(
        events.windows(3).any(|w| w
            .iter()
            .all(|e| matches!(&e.event_type,Some(Event::TaskScheduled(s)) if s.name=="ship_item")))
    );
    Ok(())
}

#[test]
fn invalid_orders_fail_before_payment() -> Result<()> {
    let mut h = hub();
    h.register(Process::default())?;
    for (id, input, message) in [
        ("empty", order("Eve", &[]), "at least one item"),
        (
            "zero",
            order("Mallory", &[("Widget", 0, 10.0)]),
            "Invalid quantity",
        ),
    ] {
        h.start(Process::NAME, id, input)?;
        let s = h.state(id).unwrap();
        assert_eq!(s.orchestration_status, i32::from(Failed));
        let details = s.failure_details.as_ref().unwrap();
        assert!(details.error_message.contains(message));
        assert!(
            details
                .inner_failure
                .as_ref()
                .unwrap()
                .error_message
                .contains(message)
        );
        assert_eq!(
            h.history(id)
                .unwrap()
                .iter()
                .filter(|e| matches!(e.event_type, Some(Event::TaskScheduled(_))))
                .count(),
            1
        );
    }
    Ok(())
}

#[test]
fn approval_races_use_a_real_child_and_ignore_late_timeouts() -> Result<()> {
    let mut h = hub();
    h.register(Process::default())?;
    h.register(Approval)?;
    for (id, input) in [
        ("auto", order("Alice", &[("Pen", 10, 2.0)])),
        ("yes", order("Bob", &[("Server", 1, 1500.0)])),
        ("no", order("Charlie", &[("Server", 2, 1500.0)])),
        ("timeout", order("Diana", &[("Server", 1, 750.0)])),
    ] {
        h.start(Approval::NAME, id, input)?;
    }
    assert_eq!(output(&h, "auto")?["total"], 20.0);
    assert!(
        !h.history("auto")
            .unwrap()
            .iter()
            .any(|e| matches!(e.event_type, Some(Event::TimerCreated(_))))
    );
    h.raise("yes", "approval", json!(true))?;
    h.raise("no", "approval", json!(false))?;
    h.advance_to(at(29))?;
    assert_eq!(
        h.state("timeout").unwrap().orchestration_status,
        i32::from(Running)
    );
    h.advance_to(at(30))?;
    for (id, status) in [
        ("auto", "completed"),
        ("yes", "completed"),
        ("no", "rejected"),
        ("timeout", "cancelled-timeout"),
    ] {
        let result = output(&h, id)?;
        assert_eq!(result["status"], status);
        if status == "completed" {
            let child = format!("{id}-order");
            assert_eq!(output(&h, &child)?, result);
            assert_eq!(
                h.state(&child).unwrap().parent_instance_id.as_deref(),
                Some(id)
            );
        } else {
            assert_eq!(result["items_processed"], 0);
            assert!(h.state(&format!("{id}-order")).is_none());
        }
    }
    assert_eq!(output(&h, "yes")?["total"], 1500.0);
    assert!(h.raise("timeout", "approval", json!(true)).is_err());
    assert!(h.advance_to(at(10)).is_err());
    Ok(())
}

struct Shared;
impl Workflow for Shared {
    const NAME: &'static str = "shared";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["read"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let mut group = Activities::new();
        let task = group.schedule(
            "read",
            Value::Null,
            Some(PythonRetryPolicy {
                max_attempts: 2,
                first_interval: Duration::from_secs(1),
                ..Default::default()
            }),
        );
        let left = group.when_all(&[task.clone(), task.clone()])?;
        let right = group.when_all(&[task])?;
        let root = group.when_all(&[left, right])?;
        group.wait(ctx, &root)
    }
    fn activity(&self, id: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        if id == "exhausted" {
            bail!("exhausted")
        }
        Ok(json!("retried"))
    }
}
struct RetryFirst(Mutex<std::collections::HashSet<String>>);
impl Workflow for RetryFirst {
    const NAME: &'static str = Shared::NAME;
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = Shared::ACTIVITIES;
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        Shared.run(ctx, input)
    }
    fn activity(&self, id: &str, task: i32, name: &str, input: Value) -> Result<Value> {
        if self.0.lock().unwrap().insert(id.into()) {
            bail!("retry")
        }
        Shared.activity(id, task, name, input)
    }
}
#[test]
fn shared_logical_task_only_resolves_after_its_last_attempt() -> Result<()> {
    let mut h = hub();
    h.register(RetryFirst(Mutex::default()))?;
    for id in ["ok", "exhausted"] {
        h.start(Shared::NAME, id, Value::Null)?;
        assert_eq!(
            h.state(id).unwrap().orchestration_status,
            i32::from(Running)
        );
    }
    h.advance_to(at(1))?;
    assert_eq!(
        output(&h, "ok")?,
        json!([["retried", "retried"], ["retried"]])
    );
    let details = h
        .state("exhausted")
        .unwrap()
        .failure_details
        .as_ref()
        .unwrap();
    assert_eq!(
        details.inner_failure.as_ref().unwrap().error_message,
        "exhausted"
    );
    for id in ["ok", "exhausted"] {
        let sequence: Vec<_> = h
            .history(id)
            .unwrap()
            .iter()
            .filter_map(|e| match &e.event_type {
                Some(Event::TaskScheduled(_) | Event::TimerCreated(_)) => Some(e.event_id),
                _ => None,
            })
            .collect();
        assert_eq!(sequence, [1, 2, 1]);
    }
    Ok(())
}

struct Simple;
impl Workflow for Simple {
    const NAME: &'static str = "simple";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        if input == "fail" {
            bail!("Orchestration failed")
        }
        if input == "pending" {
            return ctx.wait_event("ready");
        }
        Ok(json!("Complete"))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

#[tokio::test]
async fn query_pages_project_payloads_and_purge_only_matching_terminal_rows() -> Result<()> {
    let mut h = hub();
    h.register(Simple)?;
    h.start("simple", "a-1", json!("Hello"))?;
    h.start("simple", "b-2", json!("fail"))?;
    let mut ids = InstanceIdQuery {
        page_size: 1,
        completed_time_from: Some(at(-1)),
        runtime_status: vec![Completed, Failed],
        ..Default::default()
    };
    let first = h.list_ids(&ids).await?;
    assert_eq!(first.instance_ids, ["a-1"]);
    assert!(first.last_instance_key.as_ref().unwrap().contains("a-1"));
    ids.continuation_token = first.last_instance_key;
    let second = h.list_ids(&ids).await?;
    assert_eq!(second.instance_ids, ["b-2"]);
    assert!(second.last_instance_key.is_none());
    h.advance_to(at(5))?;
    h.start("simple", "c-3", json!("later"))?;
    h.start("simple", "active", json!("pending"))?;
    let mut query = OrchestrationQuery {
        page_size: 2,
        ..Default::default()
    };
    let mut cursors = Vec::new();
    let all = h
        .query_with(&query, |token| cursors.push(token.to_owned()))
        .await?;
    assert_eq!(all.len(), 4);
    assert_eq!(cursors.len(), 1);
    assert!(!cursors[0].is_empty());
    assert!(
        all.iter()
            .all(|row| row.input.is_none() && row.output.is_none())
    );
    assert_eq!(all[0].instance_id, "a-1");
    assert_eq!(all[0].orchestration_status, i32::from(Completed));
    assert!(all[0].failure_details.is_none());
    query.fetch_inputs_and_outputs = true;
    query.runtime_status = vec![Completed];
    query.instance_id_prefix = Some("a-".into());
    let selected = h.query(&query).await?;
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].instance_id, "a-1");
    assert_eq!(selected[0].input.as_deref(), Some(r#""Hello""#));
    assert_eq!(selected[0].output.as_deref(), Some(r#""Complete""#));
    query.instance_id_prefix = None;
    query.runtime_status = vec![Failed];
    let failed = h.query(&query).await?;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].instance_id, "b-2");
    assert!(failed[0].failure_details.is_some());
    query.runtime_status.clear();
    query.created_time_from = Some(at(-1));
    query.created_time_to = Some(at(5));
    assert_eq!(h.query(&query).await?.len(), 2);
    query.created_time_from = Some(at(6));
    query.created_time_to = Some(at(20));
    assert!(h.query(&query).await?.is_empty());
    assert_eq!(
        h.purge(Purge::instance("a-1", Some(true)))?
            .deleted_instance_count,
        1
    );
    assert!(h.state("a-1").is_none());
    let filter = PurgeFilter {
        runtime_status: vec![Failed],
        ..Default::default()
    };
    assert_eq!(
        h.purge(Purge::filtered(filter, false, None))?
            .deleted_instance_count,
        1
    );
    assert!(h.state("b-2").is_none() && h.state("c-3").is_some());
    let filter = PurgeFilter {
        created_time_from: Some(at(5)),
        created_time_to: Some(at(6)),
        ..Default::default()
    };
    assert_eq!(
        h.purge(Purge::filtered(filter, false, None))?
            .deleted_instance_count,
        1
    );
    assert!(h.state("c-3").is_none());
    h.raise("active", "ready", json!(42))?;
    assert_eq!(output(&h, "active")?, 42);
    Ok(())
}

fn counter_failure(ctx: &mut EntityContext<'_>) -> Result<Option<Value>> {
    ctx.set_state(&999)?;
    bail!("Something went wrong!")
}
fn counter(ctx: &mut EntityContext<'_>) -> Result<Option<Value>> {
    match ctx.operation() {
        "set" => {
            let value = ctx.input::<Value>()?;
            ctx.set_state(&value)?;
        }
        "add" => {
            let value = ctx.state::<i64>()?.unwrap_or_default() + ctx.input::<i64>()?;
            ctx.set_state(&value)?;
        }
        "delete" => ctx.delete_state(),
        "do_nothing" => ctx.set_state(&1)?,
        "fail" => return counter_failure(ctx),
        "properties" => {
            return durabletask::python_workflows::with_failure_properties(
                counter_failure(ctx),
                |cause| Ok(json!({"message":cause.to_string(),"retryable":false})),
                |_| panic!("invalid failure properties"),
            );
        }
        "relay" => ctx.signal(
            &EntityId::python("custom", "other")?,
            "do_nothing",
            None,
            None,
        )?,
        "start" => ctx.start_orchestration(StartNewOrchestrationAction {
            name: "simple".into(),
            instance_id: "from-entity".into(),
            ..Default::default()
        })?,
        _ => bail!("unexpected operation"),
    }
    Ok(None)
}

struct Counter;
impl PythonEntity for Counter {
    fn signature(&self, name: &str) -> Option<&[Parameter]> {
        match name {
            "do_nothing" | "fail" | "delete" => Some(&[]),
            _ => None,
        }
    }
    fn invoke(&self, ctx: &mut EntityContext<'_>, args: &[Value]) -> Result<Option<Value>> {
        ensure!(args.is_empty(), "unexpected args");
        counter(ctx)
    }
}

fn registered() -> Result<LocalHub> {
    let mut h = hub();
    let mut registry = EntityRegistry::default();
    registry.register("Custom", counter)?;
    h.entities(registry)?;
    h.class("CustomClass", Counter)?;
    h.register(Simple)?;
    h.register(Caller)?;
    Ok(h)
}

fn signal(id: &EntityId, operation: &str, input: Option<Value>) -> Result<SignalEntityRequest> {
    SignalEntityOptions::default()
        .with_input(input)?
        .into_request(id, operation)
}

#[tokio::test]
async fn entity_pages_distinguish_absence_zero_hidden_state_and_deletion() -> Result<()> {
    let mut h = registered()?;
    let a = EntityId::python("custom", "prefix1_counter")?;
    let b = EntityId::python("custom", "prefix2_counter")?;
    assert!(h.entity(&a).is_none());
    h.signal(signal(&a, "add", Some(json!(5)))?)?;
    let mut query = EntityQuery {
        exclude_state: true,
        page_size: Some(1),
        ..Default::default()
    };
    let limited = h.query_entities(&query).await?;
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].instance_id, a.to_string());
    assert!(limited[0].serialized_state.is_none());
    query.exclude_state = false;
    assert_eq!(
        h.query_entities(&query).await?[0]
            .serialized_state
            .as_deref(),
        Some("5")
    );
    h.signal(signal(&a, "set", Some(json!(0)))?)?;
    h.advance_to(at(5))?;
    h.signal(signal(&b, "set", Some(json!(20)))?)?;
    assert_eq!(h.query_entities(&query).await?.len(), 2);
    for (prefix, id, state) in [("prefix1", &a, "0"), ("prefix2", &b, "20")] {
        query.instance_id_starts_with = Some(format!("@custom@{prefix}"));
        let rows = h.query_entities(&query).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].instance_id, id.to_string());
        assert_eq!(rows[0].serialized_state.as_deref(), Some(state));
    }
    query.instance_id_starts_with = None;
    query.last_modified_from = Some(at(4));
    query.last_modified_to = Some(at(6));
    let rows = h.query_entities(&query).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].instance_id, b.to_string());
    query.last_modified_from = Some(at(7));
    query.last_modified_to = Some(at(9));
    assert!(h.query_entities(&query).await?.is_empty());
    let empty = EntityId::python("CustomClass", "empty")?;
    h.signal(signal(&empty, "delete", None)?)?;
    let removed = h.clean_empty()?;
    assert_eq!(removed.empty_entities_removed, 1);
    assert_eq!(removed.orphaned_locks_released, 0);
    assert!(h.entity(&empty).is_none());
    assert_eq!(h.entity(&a).unwrap().serialized_state.as_deref(), Some("0"));
    Ok(())
}

struct Caller;
impl Workflow for Caller {
    const NAME: &'static str = "caller";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let (name, mode) = ctx.instance_id.split_once('-').unwrap();
        let target = EntityId::python(name, mode)?;
        match mode {
            "signal" => ctx.signal_entity(&target, "do_nothing", None)?,
            "call" => {
                ctx.call_entity(&target, "do_nothing", None)?;
            }
            "delayed" => {
                let now = ctx.current_utc_datetime()?;
                let when = chrono::DateTime::from_timestamp(now.seconds + 2, 0).unwrap();
                ctx.signal_entity_at(
                    &target,
                    "add",
                    Some(&json!(7)),
                    Some(durabletask::scheduled_models::ScheduleTime::Naive(
                        when.naive_utc(),
                    )),
                )?;
            }
            "properties" => {
                let result = ctx.call_entity(&target, "properties", None);
                if let Err(error) = &result
                    && let Some(cause) = Context::python_task_failure(error)
                {
                    return Ok(cause.to_json_properties().unwrap());
                }
                result?;
            }
            "relay" => {
                ctx.call_entity(&target, "relay", None)?;
            }
            "handled" | "unhandled" => {
                let result = ctx.call_entity(&target, "fail", None);
                if let Err(error) = &result
                    && mode == "handled"
                    && let Some(cause) = Context::python_task_failure(error)
                {
                    return Ok(json!(cause.error_message));
                }
                result?;
            }
            _ => bail!("unexpected mode"),
        }
        Ok(Value::Null)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

#[test]
fn class_and_function_operations_commit_only_successful_state() -> Result<()> {
    let mut h = registered()?;
    for name in ["Custom", "CustomClass"] {
        let client = EntityId::python(name, "client")?;
        h.signal(signal(&client, "do_nothing", None)?)?;
        let state = h.entity(&client).unwrap();
        assert_eq!(state.instance_id, client.to_string());
        assert_eq!(state.serialized_state.as_deref(), Some("1"));
        for mode in ["call", "signal", "handled", "unhandled"] {
            let target = EntityId::python(name, mode)?;
            let id = format!("{name}-{mode}");
            h.start("caller", &id, Value::Null)?;
            let state = h.state(&id).unwrap();
            assert_eq!(state.name, "caller");
            assert_eq!(state.instance_id, id);
            assert!(state.input.is_none() && state.custom_status.is_none());
            if mode == "unhandled" {
                assert_eq!(state.orchestration_status, i32::from(Failed));
                let failure = state.failure_details.as_ref().unwrap();
                assert_eq!(failure.error_type, "durabletask.task.TaskFailedError");
                assert!(failure.error_message.contains("Something went wrong!"));
            } else {
                assert_eq!(state.orchestration_status, i32::from(Completed));
                assert!(state.failure_details.is_none());
                if mode == "handled" {
                    assert_eq!(output(&h, &id)?, "Something went wrong!");
                } else {
                    assert!(state.output.is_none());
                }
            }
            assert_eq!(
                h.entity(&target).unwrap().serialized_state.as_deref(),
                matches!(mode, "call" | "signal").then_some("1")
            );
        }
    }
    Ok(())
}

#[test]
fn entity_actions_route_to_other_entities_and_registered_workflows() -> Result<()> {
    let mut h = registered()?;
    h.start("caller", "Custom-relay", Value::Null)?;
    let state = h.state("Custom-relay").unwrap();
    assert_eq!(state.orchestration_status, i32::from(Completed));
    assert!(
        state.failure_details.is_none()
            && state.input.is_none()
            && state.output.is_none()
            && state.custom_status.is_none()
    );
    let other = EntityId::python("custom", "other")?;
    assert_eq!(
        h.entity(&other).unwrap().serialized_state.as_deref(),
        Some("1")
    );
    h.signal(signal(&other, "start", None)?)?;
    assert_eq!(output(&h, "from-entity")?, "Complete");
    Ok(())
}

#[test]
fn delayed_client_signals_are_not_visible_until_their_deadline() -> Result<()> {
    let mut h = registered()?;
    let target = EntityId::python("custom", "due")?;
    let mut later = signal(&target, "add", Some(json!(5)))?;
    later.scheduled_time = Some(at(2));
    h.signal(later)?;
    h.advance_to(at(1))?;
    assert!(h.entity(&target).is_none());
    h.signal(signal(&target, "add", Some(json!(1)))?)?;
    assert_eq!(
        h.entity(&target).unwrap().serialized_state.as_deref(),
        Some("1")
    );
    h.advance_to(at(2))?;
    assert_eq!(
        h.entity(&target).unwrap().serialized_state.as_deref(),
        Some("6")
    );
    Ok(())
}

#[test]
fn invalid_inputs_do_not_replace_an_active_execution() -> Result<()> {
    let mut h = hub();
    h.register(Simple)?;
    h.start("simple", "active", json!("pending"))?;
    assert!(h.start("simple", "active", Value::Null).is_err());
    assert!(h.start("absent", "other", Value::Null).is_err());
    assert!(h.state("other").is_none());
    h.raise("active", "ready", json!("done"))?;
    assert_eq!(output(&h, "active")?, "done");
    Ok(())
}

#[derive(Default)]
struct Flaky(Arc<Mutex<Vec<String>>>);
impl Workflow for Flaky {
    const NAME: &'static str = "flaky";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["first", "second"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        if input == "test" {
            let first = call(ctx, "first", input.clone())?;
            let second = call(ctx, "second", input)?;
            return Ok(json!([first, second]));
        }
        call(ctx, "second", input)
    }
    fn activity(&self, id: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        let mut calls = self.0.lock().unwrap();
        calls.push(name.to_owned());
        if name == "second" {
            let attempts = calls.iter().filter(|s| *s == "second").count();
            ensure!(
                attempts > if id == "twice" { 2 } else { 1 },
                "temporary failure"
            );
        }
        Ok(match input.as_str() {
            Some("test") => json!(format!("{name}:test")),
            Some("data") => json!("child:data"),
            None => json!("ok"),
            Some(other) => json!(format!("Hello, {other}!")),
        })
    }
}

#[test]
fn rewind_reissues_only_the_failed_attempt_and_clears_failure() -> Result<()> {
    for (id, input, expected) in [
        ("once", json!("World"), json!("Hello, World!")),
        ("twice", json!("World"), json!("Hello, World!")),
        ("saved", json!("test"), json!(["first:test", "second:test"])),
        ("no-reason", Value::Null, json!("ok")),
    ] {
        let mut h = hub();
        let worker = Flaky::default();
        let calls = Arc::clone(&worker.0);
        h.register(worker)?;
        assert!(h.rewind("absent", None).is_err());
        h.start("flaky", id, input)?;
        let reason = (id != "no-reason").then_some("fixed");
        let count = if id == "twice" { 2 } else { 1 };
        for _ in 0..count {
            let before = h.state(id).unwrap();
            assert_eq!(before.orchestration_status, i32::from(Failed));
            let previous = before.execution_id.clone();
            h.rewind(id, reason)?;
            assert_ne!(h.state(id).unwrap().execution_id, previous);
        }
        assert_eq!(output(&h, id)?, expected);
        assert!(h.state(id).unwrap().failure_details.is_none());
        assert!(h.rewind(id, None).is_err());
        assert_eq!(h.history(id).unwrap().iter().filter(|e|matches!(&e.event_type, Some(Event::ExecutionRewound(r)) if r.reason.as_deref()==reason)).count(),count);
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls.iter().filter(|s| *s == "first").count(),
            usize::from(id == "saved")
        );
        assert_eq!(calls.iter().filter(|s| *s == "second").count(), count + 1);
    }
    Ok(())
}

struct Parent;
impl Workflow for Parent {
    const NAME: &'static str = "parent";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let child = Action::CreateSubOrchestration(CreateSubOrchestrationAction {
            instance_id: "child".into(),
            name: "flaky".into(),
            input: Some(input.to_string()),
            ..Default::default()
        });
        let result =
            durabletask::python_task_site!(ctx.python_call::<String>(child, None, None, None))?
                .unwrap();
        Ok(json!(format!("parent:{result}")))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}
#[test]
fn rewind_recovers_retained_and_purged_children() -> Result<()> {
    for purge in [false, true] {
        let mut h = hub();
        let worker = Flaky::default();
        let calls = Arc::clone(&worker.0);
        h.register(worker)?;
        h.register(Parent)?;
        h.start("parent", "root", json!("data"))?;
        for id in ["root", "child"] {
            assert_eq!(h.state(id).unwrap().orchestration_status, i32::from(Failed));
        }
        if purge {
            assert_eq!(
                h.purge(Purge::instance("child", Some(false)))?
                    .deleted_instance_count,
                1
            );
            assert!(h.state("child").is_none());
        }
        h.rewind("root", Some("fixed child"))?;
        assert_eq!(output(&h, "root")?, "parent:child:data");
        assert_eq!(output(&h, "child")?, "child:data");
        assert_eq!(calls.lock().unwrap().len(), 2);
        assert_eq!(
            h.history("child")
                .unwrap()
                .iter()
                .any(|e| matches!(e.event_type, Some(Event::ExecutionRewound(_)))),
            !purge
        );
        if purge {
            assert_eq!(
                h.purge(Purge::instance("root", Some(true)))?
                    .deleted_instance_count,
                2
            );
        } else {
            let original = h.state("root").unwrap().execution_id.clone();
            h.purge(Purge::instance("root", Some(false)))?;
            h.register(Simple)?;
            h.start("simple", "root", json!("replacement"))?;
            assert_ne!(h.state("root").unwrap().execution_id, original);
            assert_eq!(
                h.purge(Purge::instance("root", Some(true)))?
                    .deleted_instance_count,
                1
            );
            assert_eq!(output(&h, "child")?, "child:data");
        }
    }
    Ok(())
}

#[test]
fn recursive_purge_keeps_ownership_when_only_the_parent_rewinds() -> Result<()> {
    struct FollowUp(Flaky);
    impl Workflow for FollowUp {
        const NAME: &'static str = "follow-up";
        const VERSION: &'static str = "";
        const ACTIVITIES: &'static [&'static str] = &["second"];
        fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
            let result = Parent.run(ctx, input)?;
            call(ctx, "second", result)
        }
        fn activity(&self, id: &str, task: i32, name: &str, input: Value) -> Result<Value> {
            self.0.activity(id, task, name, input)
        }
    }
    let mut h = hub();
    h.register(Flaky::default())?;
    h.register(FollowUp(Flaky::default()))?;
    h.start("follow-up", "root", json!("data"))?;
    h.rewind("root", Some("retry child"))?;
    assert_eq!(output(&h, "child")?, "child:data");
    let child_execution = h.state("child").unwrap().execution_id.clone();
    h.rewind("root", Some("retry follow-up activity"))?;
    assert_eq!(output(&h, "root")?, "Hello, parent:child:data!");
    assert_eq!(h.state("child").unwrap().execution_id, child_execution);
    assert_eq!(
        h.purge(Purge::instance("root", Some(true)))?
            .deleted_instance_count,
        2
    );
    assert!(h.state("child").is_none());
    Ok(())
}

#[test]
fn recursive_purge_ignores_children_of_a_previous_execution() -> Result<()> {
    let mut h = hub();
    h.register(Flaky::default())?;
    h.register(Parent)?;
    h.register(Simple)?;
    h.start("parent", "root", json!("data"))?;
    h.purge(Purge::instance("root", Some(false)))?;
    h.start("simple", "root", json!("replacement"))?;
    assert_eq!(
        h.purge(Purge::instance("root", Some(true)))?
            .deleted_instance_count,
        1
    );
    assert_eq!(
        h.state("child").unwrap().orchestration_status,
        i32::from(Failed)
    );
    Ok(())
}

#[test]
fn workflow_signal_survives_sender_completion_until_its_deadline() -> Result<()> {
    let mut h = registered()?;
    let target = EntityId::python("custom", "delayed")?;
    h.start("caller", "Custom-delayed", Value::Null)?;
    assert_eq!(
        h.state("Custom-delayed").unwrap().orchestration_status,
        i32::from(Completed)
    );
    h.advance_to(at(1))?;
    assert!(h.entity(&target).is_none());
    h.advance_to(at(2))?;
    assert_eq!(
        h.entity(&target).unwrap().serialized_state.as_deref(),
        Some("7")
    );
    Ok(())
}

#[test]
fn entity_failure_provider_preserves_typed_properties_across_replay() -> Result<()> {
    let mut h = registered()?;
    h.start("caller", "Custom-properties", Value::Null)?;
    assert_eq!(
        output(&h, "Custom-properties")?,
        json!({"message":"Something went wrong!","retryable":false})
    );
    let target = EntityId::python("custom", "properties")?;
    assert!(h.entity(&target).unwrap().serialized_state.is_none());
    Ok(())
}

#[test]
fn failed_task_frames_keep_activity_and_child_call_sites() -> Result<()> {
    let mut h = hub();
    h.register(Parent)?;
    h.register(Flaky::default())?;
    h.start("parent", "root", json!("data"))?;
    for (id, expr) in [
        (
            "child",
            "ctx.python_call::<Value>(action, None, None, None)",
        ),
        ("root", "ctx.python_call::<String>(child, None, None, None)"),
    ] {
        let state = h.state(id).unwrap();
        assert_eq!(state.orchestration_status, i32::from(Failed));
        let error = state.failure_details.as_ref().unwrap();
        assert_eq!(error.error_type, "durabletask.task.TaskFailedError");
        assert!(error.error_message.contains("temporary failure"));
        assert!(error.inner_failure.is_some());
        let trace = error.stack_trace.as_deref().unwrap();
        assert!(trace.contains("python_workflows.rs"));
        assert!(trace.contains(expr), "{trace}");
    }
    Ok(())
}

use durabletask::{
    composition::State,
    executor_turns::{EntityTurn, EntityWorkflow},
    python_workflows::{CallbackErrors, CallbackFailure, PythonTasks},
};

struct Critical;
impl EntityWorkflow for Critical {
    const NAME: &'static str = "critical";
    fn run(&self, ctx: &mut Context<'_>, turn: &mut EntityTurn, input: Value) -> Result<Value> {
        let id = EntityId::python("custom", "shared")?;
        let grant = turn.acquire(ctx, std::slice::from_ref(&id))?;
        ctx.await_event(&grant)?;
        if input == "hold" {
            ctx.wait_event("release")?;
        }
        if input == "fail" {
            let mut caught = 0;
            for inside in [true, false] {
                let result = turn.call(ctx, &id, "fail", None)?.wait::<Value>(ctx);
                match result {
                    Err(error)
                        if Context::python_task_failure(&error).is_some_and(|cause| {
                            cause.error_message.contains("Something went wrong!")
                        }) =>
                    {
                        caught += 1
                    }
                    Err(error) => return Err(error),
                    Ok(_) => bail!("expected entity failure"),
                }
                if inside {
                    turn.release(ctx)?;
                }
            }
            return Ok(json!(caught));
        }
        ensure!(
            ctx.signal_entity(&id, "delete", None).is_err(),
            "signal accepted while locked"
        );
        let call = turn.call(ctx, &id, "add", Some(&json!(1)))?;
        ensure!(
            turn.call(ctx, &id, "add", Some(&json!(99))).is_err(),
            "busy target accepted"
        );
        call.wait::<Value>(ctx)?;
        if input == "throw" {
            bail!("user failure");
        }
        if input != "forgot" {
            turn.release(ctx)?;
        }
        Ok(Value::Null)
    }
}
#[test]
fn critical_section_releases_on_success_error_and_omitted_release() -> Result<()> {
    let mut h = registered()?;
    h.register_entity_workflow(Critical)?;
    let id = EntityId::python("custom", "shared")?;
    for (n, mode) in ["normal", "normal", "throw", "throw", "forgot", "forgot"]
        .into_iter()
        .enumerate()
    {
        let owner = format!("owner-{n}");
        h.start(
            "critical",
            &owner,
            if mode == "normal" {
                Value::Null
            } else {
                json!(mode)
            },
        )?;
        if mode == "normal" {
            assert!(h.state(&owner).unwrap().input.is_none());
        }
        let s = h.state(&owner).unwrap();
        assert_eq!(s.name, "critical");
        assert_eq!(s.instance_id, owner);
        assert!(s.output.is_none() && s.custom_status.is_none());
        if mode == "throw" {
            assert_eq!(s.orchestration_status, i32::from(Failed));
            assert!(
                s.failure_details
                    .as_ref()
                    .unwrap()
                    .error_message
                    .contains("user failure")
            );
        } else {
            assert_eq!(
                s.orchestration_status,
                i32::from(Completed),
                "{:?}",
                s.failure_details
            );
            assert!(s.failure_details.is_none());
        }
        let row = h.entity(&id).unwrap();
        assert!(row.locked_by.is_none());
        assert_eq!(row.serialized_state, Some((n + 1).to_string()));
        assert_eq!(
            h.history(&owner)
                .unwrap()
                .iter()
                .filter(|e| matches!(&e.event_type,Some(Event::EventSent(s)) if s.name=="release"))
                .count(),
            1
        );
    }
    Ok(())
}
#[test]
fn failed_locked_call_rolls_back_and_can_be_called_again_after_unlock() -> Result<()> {
    let mut h = registered()?;
    h.register_entity_workflow(Critical)?;
    let id = EntityId::python("custom", "shared")?;
    h.signal(signal(&id, "set", Some(json!(7)))?)?;
    h.start("critical", "two-errors", json!("fail"))?;
    assert_eq!(output(&h, "two-errors")?, 2);
    let row = h.entity(&id).unwrap();
    assert_eq!(row.serialized_state.as_deref(), Some("7"));
    assert!(row.locked_by.is_none());
    let sends: Vec<_> = h
        .history("two-errors")
        .unwrap()
        .iter()
        .filter_map(|e| match &e.event_type {
            Some(Event::EventSent(s)) => Some(s.name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(sends, ["op", "op", "release", "op"]);
    Ok(())
}
#[test]
fn contending_grants_and_client_signals_wait_for_the_owner() -> Result<()> {
    let mut h = registered()?;
    h.register_entity_workflow(Critical)?;
    let id = EntityId::python("custom", "shared")?;
    h.start("critical", "holder", json!("hold"))?;
    h.clean_empty()?;
    assert_eq!(h.entity(&id).unwrap().locked_by.as_deref(), Some("holder"));
    h.start("critical", "queued", json!("normal"))?;
    let correlation = h
        .history("queued")
        .unwrap()
        .iter()
        .find_map(|event| match &event.event_type {
            Some(Event::EventSent(s)) => serde_json::from_str::<Value>(s.input.as_deref()?).ok(),
            _ => None,
        })
        .unwrap();
    assert!(
        h.raise("queued", correlation["id"].as_str().unwrap(), Value::Null)
            .is_err()
    );
    h.signal(signal(&id, "add", Some(json!(10)))?)?;
    assert_eq!(
        h.state("queued").unwrap().orchestration_status,
        i32::from(Running)
    );
    assert!(h.entity(&id).unwrap().serialized_state.is_none());
    h.raise("holder", "release", Value::Null)?;
    for key in ["holder", "queued"] {
        assert_eq!(
            h.state(key).unwrap().orchestration_status,
            i32::from(Completed)
        );
    }
    let row = h.entity(&id).unwrap();
    assert_eq!(row.serialized_state.as_deref(), Some("12"));
    assert!(row.locked_by.is_none());
    Ok(())
}

#[test]
fn duplicate_deliveries_and_shared_groups_keep_position_and_identity() -> Result<()> {
    let mut tasks = PythonTasks::default();
    let a = tasks.leaf();
    let b = tasks.leaf();
    let left = tasks.when_all(&[a.clone(), b.clone(), a.clone()])?;
    let right = tasks.when_all(std::slice::from_ref(&a))?;
    let pair = tasks.when_all(&[left.clone(), right])?;
    let shared = tasks.when_all(&[a.clone(), b.clone()])?;
    let l = tasks.when_all(&[shared.clone(), shared.clone()])?;
    let r = tasks.when_all(std::slice::from_ref(&shared))?;
    let root = tasks.when_all(&[l.clone(), r])?;
    tasks.complete(&a, json!("A"))?;
    assert!(!tasks.notify(&left, &a)?);
    assert_eq!(tasks.progress(&left)?.pending, 1);
    assert!(matches!(tasks.state(&pair)?, State::Pending));
    tasks.complete(&b, json!("B"))?;
    assert!(!tasks.notify(&l, &shared)?);
    assert_eq!(tasks.progress(&l)?.completed, 2);
    assert_eq!(tasks.result(&pair)?, json!([["A", "B", "A"], ["A"]]));
    assert_eq!(
        tasks.result(&root)?,
        json!([[["A", "B"], ["A", "B"]], [["A", "B"]]])
    );
    Ok(())
}

#[test]
fn cancellation_errors_preserve_first_cause_without_starving_other_observers() -> Result<()> {
    for count in [1, 2, 20] {
        let mut tasks = PythonTasks::default();
        let child = tasks.cancellable();
        let mut observers = Vec::new();
        for _ in 0..count {
            let group = tasks.when_all(&[child.task().clone(), child.task().clone()])?;
            let parent = tasks.when_any(std::slice::from_ref(&group))?;
            observers.push((group, parent));
        }
        let race = tasks.when_any(std::slice::from_ref(child.task()))?;
        let healthy = tasks.when_all(std::slice::from_ref(&race))?;
        let error = child.cancel(&mut tasks, || Ok(true)).unwrap_err();
        if count == 1 {
            assert!(
                error
                    .downcast_ref::<CallbackFailure>()
                    .unwrap()
                    .details()
                    .is_error_type("TaskCancelledError")
            );
        } else {
            let errors = error.downcast_ref::<CallbackErrors>().unwrap();
            assert_eq!(errors.errors().len(), count);
            assert!(
                errors
                    .errors()
                    .iter()
                    .all(|e| e.details().is_error_type("TaskCancelledError"))
            );
            assert_eq!(errors.is_group(), count > 1);
            assert!(std::ptr::eq(errors.first(), &errors.errors()[0]));
            assert!(std::ptr::eq(
                std::error::Error::source(errors)
                    .unwrap()
                    .downcast_ref::<CallbackFailure>()
                    .unwrap(),
                errors.first()
            ));
            assert_eq!(
                errors.details().inner_failure.as_deref(),
                Some(errors.first().details())
            );
        }
        assert!(child.is_cancelled(&tasks)?);
        assert!(!child.cancel(&mut tasks, || panic!("duplicate cancellation"))?);
        assert!(matches!(tasks.state(&race)?,State::Winner(t) if t==child.task()));
        assert!(
            matches!(tasks.state(&healthy)?,State::All(items) if items==std::slice::from_ref(&race))
        );
        for (group, parent) in observers {
            assert_eq!(tasks.progress(&group)?.completed, 2);
            assert!(matches!(tasks.state(&parent)?, State::Pending));
        }
        assert_eq!(tasks.dependents(child.task())?, 0);
    }
    Ok(())
}

#[test]
fn failed_cancellation_leaves_delivery_and_both_parents_live() -> Result<()> {
    let mut tasks = PythonTasks::default();
    let child = tasks.cancellable();
    let left = tasks.when_all(std::slice::from_ref(child.task()))?;
    let right = tasks.when_any(std::slice::from_ref(child.task()))?;
    let original = Arc::new(String::from("cancel handler failed"));
    let error = child
        .cancel(&mut tasks, || Err(anyhow::Error::msg(original.clone())))
        .unwrap_err();
    assert!(Arc::ptr_eq(
        error.downcast_ref::<Arc<String>>().unwrap(),
        &original
    ));
    for t in [child.task(), &left, &right] {
        assert!(matches!(tasks.state(t)?, State::Pending));
    }
    tasks.complete(child.task(), json!("ok"))?;
    assert_eq!(tasks.result(&left)?, json!(["ok"]));
    assert!(matches!(tasks.state(&right)?,State::Winner(t) if t==child.task()));
    Ok(())
}

#[test]
fn throwing_join_callbacks_keep_order_frames_and_healthy_results() -> Result<()> {
    let mut tasks = PythonTasks::default();
    let child = tasks.leaf();
    let first = CallbackFailure::new("ValueError", "first callback");
    let second = CallbackFailure::new("RuntimeError", "second callback");
    let mut joins = Vec::new();
    for error in [first.clone(), second.clone()] {
        let join = tasks.when_all(std::slice::from_ref(&child))?;
        tasks.on_complete(&join, move || Err(error.clone()))?;
        joins.push(join);
    }
    joins.push(tasks.when_all(std::slice::from_ref(&child))?);
    let errors = tasks
        .complete(&child, json!("ok"))
        .unwrap_err()
        .downcast::<CallbackErrors>()
        .unwrap();
    let (values, others) = errors.split("ValueError");
    assert!(std::ptr::eq(values[0].details(), first.details()));
    assert!(std::ptr::eq(others[0].details(), second.details()));
    let details = errors.details();
    assert_eq!(details.inner_failure.as_deref(), Some(first.details()));
    for frame in [
        "ValueError: first callback",
        "RuntimeError: second callback",
    ] {
        assert!(details.stack_trace.as_ref().unwrap().contains(frame));
    }
    for e in errors.errors() {
        assert!(
            e.details()
                .stack_trace
                .as_ref()
                .unwrap()
                .contains("python_workflows.rs")
        );
    }
    for join in joins {
        assert_eq!(tasks.result(&join)?, json!(["ok"]));
    }
    assert_eq!(tasks.dependents(&child)?, 0);
    Ok(())
}

struct RecoverCancel;
impl Workflow for RecoverCancel {
    const NAME: &'static str = "cancel-replay";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["cancellation-recovery", "other-recovery"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let mut graph = PythonTasks::default();
        let timer = graph.cancellable();
        let _left = graph.when_all(std::slice::from_ref(timer.task()))?;
        let _right = graph.when_all(std::slice::from_ref(timer.task()))?;
        let mut race = ctx.race_timer("cancel", Duration::from_secs(3600))?;
        if race.event().is_none() {
            return Ok(Value::Null);
        }
        let error = timer
            .cancel(&mut graph, || Ok(race.cancel(ctx)))
            .unwrap_err();
        let errors = error.downcast_ref::<CallbackErrors>().unwrap();
        let name =
            if errors.is_group() && errors.first().details().is_error_type("TaskCancelledError") {
                "cancellation-recovery"
            } else {
                "other-recovery"
            };
        call(ctx, name, Value::Null)
    }
    fn activity(&self, _: &str, _: i32, name: &str, _: Value) -> Result<Value> {
        ensure!(name == "cancellation-recovery", "wrong recovery");
        Ok(json!("recovered"))
    }
}
#[test]
fn timer_replay_routes_recovery_from_first_cancellation_cause() -> Result<()> {
    let mut h = hub();
    h.register(RecoverCancel)?;
    h.start("cancel-replay", "legacy", Value::Null)?;
    h.raise("legacy", "cancel", Value::Null)?;
    assert_eq!(output(&h, "legacy")?, "recovered");
    let history = h.history("legacy").unwrap();
    assert!(
        history
            .iter()
            .any(|e| e.event_id == 1 && matches!(e.event_type, Some(Event::TimerCreated(_))))
    );
    assert!(history.iter().any(|e|e.event_id==2 && matches!(&e.event_type,Some(Event::TaskScheduled(s)) if s.name=="cancellation-recovery")));
    Ok(())
}

struct CancelKinds;
impl Workflow for CancelKinds {
    const NAME: &'static str = "cancel-kinds";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["settle"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let approval = ctx.register_event("approval")?;
        let mut timer = ctx.race_timer("stop", Duration::from_secs(300))?;
        ensure!(
            approval.cancel() && approval.is_cancelled(),
            "event not cancelled"
        );
        ensure!(
            timer.cancel(ctx) && timer.is_cancelled(),
            "timer not cancelled"
        );
        let mut activities = Activities::new();
        let task = activities.schedule("settle", json!(42), None);
        activities.wait(ctx, &task)
    }
    fn activity(&self, _: &str, _: i32, _: &str, input: Value) -> Result<Value> {
        Ok(input)
    }
}

#[test]
fn timer_and_subscription_cancel_while_activity_remains_deliverable() -> Result<()> {
    let mut h = hub();
    h.register(CancelKinds)?;
    h.start("cancel-kinds", "kinds", Value::Null)?;
    h.raise("kinds", "stop", json!(true))?;
    assert_eq!(output(&h, "kinds")?, 42);
    Ok(())
}

struct IdenticalCalls;
impl Workflow for IdenticalCalls {
    const NAME: &'static str = "equal-calls";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["read"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let mut activities = Activities::new();
        let first = activities.schedule("read", input.clone(), None);
        let second = activities.schedule("read", input, None);
        let left = activities.when_all(&[first.clone(), second, first.clone()])?;
        let right = activities.when_all(&[first])?;
        let root = activities.when_all(&[left, right])?;
        activities.wait(ctx, &root)
    }
    fn activity(&self, _: &str, task: i32, _: &str, input: Value) -> Result<Value> {
        ensure!(input == json!({"keys":["shared"]}), "wrong input");
        match task {
            1 => Ok(json!("A")),
            2 => Ok(json!("B")),
            _ => bail!("duplicate dispatch"),
        }
    }
}
#[test]
fn identical_activity_inputs_do_not_merge_task_or_parent_identity() -> Result<()> {
    let mut h = hub();
    h.register(IdenticalCalls)?;
    h.start("equal-calls", "equal", json!({"keys":["shared"]}))?;
    assert_eq!(output(&h, "equal")?, json!([["A", "B", "A"], ["A"]]));
    Ok(())
}

#[tokio::test]
async fn python_query_positional_arguments_drive_projection_and_paging() -> Result<()> {
    let mut h = hub();
    h.register(Simple)?;
    h.start("simple", "old", json!("old"))?;
    h.advance_to(at(5))?;
    h.start("simple", "first", json!("Hello"))?;
    h.start("simple", "failed", json!("fail"))?;
    h.start("simple", "second", json!("World"))?;
    let query = OrchestrationQuery::python(None, None, None, None, true);
    assert_eq!(query.page_size, 0);
    assert!(query.fetch_inputs_and_outputs);
    assert!(query.instance_id_prefix.is_none() && query.task_hub_names.is_empty());
    let rows = h.query(&query).await?;
    assert_eq!(rows.len(), 4);
    let row = rows.iter().find(|r| r.instance_id == "first").unwrap();
    assert_eq!(row.input.as_deref(), Some(r#""Hello""#));
    assert_eq!(row.output.as_deref(), Some(r#""Complete""#));
    let filtered = OrchestrationQuery::python(
        Some(at(4)),
        Some(at(6)),
        Some(vec![Completed]),
        Some(1),
        false,
    );
    let mut cursors = Vec::new();
    let rows = h
        .query_with(&filtered, |key| cursors.push(key.to_owned()))
        .await?;
    assert_eq!(cursors.len(), 1);
    assert_eq!(
        rows.iter()
            .map(|r| r.instance_id.as_str())
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    assert!(rows.iter().all(|r| r.input.is_none() && r.output.is_none()));
    Ok(())
}

#[test]
fn equal_completion_objects_keep_distinct_children_and_parents() -> Result<()> {
    use durabletask::python_runtime::TaskObjects;
    use std::{cell::OnceCell, rc::Rc};

    let mut tasks = TaskObjects::default();
    let cell = || Rc::new(OnceCell::<Value>::new());
    let first = cell();
    let second = cell();
    assert_eq!(first, second);
    tasks.leaf(&first)?;
    tasks.leaf(&second)?;

    let left = cell();
    let right = cell();
    let root = cell();
    tasks.when_all(&left, &[first.clone(), second.clone(), first.clone()])?;
    tasks.when_all(&right, std::slice::from_ref(&first))?;
    assert_eq!(left, right);
    assert!(tasks.when_all(&root, &[left.clone(), cell()]).is_err());
    tasks.when_all(&root, &[left.clone(), right.clone()])?;
    assert!(tasks.leaf(&first).is_err());

    // The producer fills the original cell and signals through another reference.
    let producer = first.clone();
    producer.set(json!("A")).unwrap();
    tasks.complete(&producer, producer.get().unwrap().clone())?;
    assert_eq!(tasks.pending(&left)?, 1);
    assert!(!tasks.is_complete(&root)?);
    assert_eq!(tasks.result(&right)?, json!(["A"]));
    second.set(json!("B")).unwrap();
    tasks.complete(&second, second.get().unwrap().clone())?;
    assert_eq!(tasks.result(&root)?, json!([["A", "B", "A"], ["A"]]));
    Ok(())
}
