//! Behavioral ports from durabletask-go task/entity*, tests/entity_executor_test.go,
//! client/entity_batch_test.go and durabletask-python tests/durabletask/test_entity_executor.py.
use anyhow::{Result, bail, ensure};
use durabletask::{
    EntityId,
    entity_dispatch::{EntityBatch, EntityDispatcher, EntityRegistry},
    wire::{
        EntityBatchRequest, EntityBatchResult, EntityOperationCalledEvent,
        EntityOperationSignaledEvent, EntityRequest, HistoryEvent, OperationRequest,
        StartNewOrchestrationAction, TaskFailureDetails, TimerCreatedEvent,
        history_event::EventType as Event, operation_action::OperationActionType as Action,
        operation_result::ResultType as Outcome,
    },
};
use prost::Message;
use prost_types::{Timestamp, value::Kind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn batch(state: Option<&str>, ops: &[(&str, Option<&str>)]) -> EntityBatchRequest {
    EntityBatchRequest {
        instance_id: "@Counter@Key@1".into(),
        entity_state: state.map(str::to_owned),
        operations: ops
            .iter()
            .enumerate()
            .map(|(i, (name, input))| OperationRequest {
                operation: (*name).into(),
                request_id: format!("req{i}"),
                input: input.map(str::to_owned),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn run(
    registry: &EntityRegistry,
    state: Option<&str>,
    ops: &[(&str, Option<&str>)],
) -> EntityBatchResult {
    let request = batch(state, ops);
    let result = registry.execute(request, "delivery".into()).unwrap();
    let result = EntityBatchResult::decode(result.encode_to_vec().as_slice()).unwrap();
    assert_eq!(result.completion_token, "delivery");
    assert!(!result.requires_state);
    assert!(result.failure_details.is_none());
    assert_eq!(result.results.len(), ops.len());
    assert!(result.operation_infos.is_empty());
    result
}

fn success(result: &EntityBatchResult, index: usize) -> Option<&str> {
    let Some(Outcome::Success(value)) = &result.results[index].result_type else {
        panic!(
            "expected success at {index}, got {:?}",
            result.results[index]
        );
    };
    assert!(value.start_time_utc.is_some() && value.end_time_utc.is_some());
    value.result.as_deref()
}

fn failure(result: &EntityBatchResult, index: usize) -> &TaskFailureDetails {
    let Some(Outcome::Failure(value)) = &result.results[index].result_type else {
        panic!(
            "expected failure at {index}, got {:?}",
            result.results[index]
        );
    };
    assert!(value.start_time_utc.is_some() && value.end_time_utc.is_some());
    value.failure_details.as_ref().unwrap()
}

fn signal(result: &EntityBatchResult, index: usize) -> &durabletask::wire::SendSignalAction {
    let Some(Action::SendSignal(value)) = &result.actions[index].operation_action_type else {
        panic!("expected signal at {index}");
    };
    value
}

fn start(result: &EntityBatchResult, index: usize) -> &StartNewOrchestrationAction {
    let Some(Action::StartNewOrchestration(value)) = &result.actions[index].operation_action_type
    else {
        panic!("expected start at {index}");
    };
    value
}

#[derive(Default, Serialize, Deserialize)]
struct Counter {
    value: i32,
}

fn counter() -> EntityDispatcher<Counter> {
    let mut methods = EntityDispatcher::<Counter>::default();
    methods
        .required("Add", |state, _, amount: i32| {
            state.value += amount;
            Ok(Some(state.value))
        })
        .unwrap();
    methods
        .operation("Get", |state, _| Ok(Some(state.value)))
        .unwrap();
    methods
        .operation("Reset", |state, _| {
            state.value = 0;
            Ok(None::<()>)
        })
        .unwrap();
    methods
}

fn typed<S: Default + Serialize + serde::de::DeserializeOwned + 'static>(
    methods: EntityDispatcher<S>,
) -> EntityRegistry {
    let mut registry = EntityRegistry::default();
    registry.register_typed("counter", methods).unwrap();
    registry
}

#[test]
fn typed_add_initializes_and_persists_receiver() {
    let result = run(&typed(counter()), None, &[("Add", Some("5"))]);
    assert_eq!(success(&result, 0), Some("5"));
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":5}"#));
}

#[test]
fn typed_add_reads_existing_receiver() {
    let result = run(
        &typed(counter()),
        Some(r#"{"value":7}"#),
        &[("Add", Some("3"))],
    );
    assert_eq!(success(&result, 0), Some("10"));
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":10}"#));
}

#[test]
fn reset_saves_zero_without_a_result() {
    let result = run(
        &typed(counter()),
        Some(r#"{"value":42}"#),
        &[("Reset", None)],
    );
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":0}"#));
}

#[test]
fn get_reads_existing_receiver() {
    let result = run(&typed(counter()), Some(r#"{"value":42}"#), &[("Get", None)]);
    assert_eq!(success(&result, 0), Some("42"));
}

#[test]
fn get_uses_default_receiver_when_absent() {
    let result = run(&typed(counter()), None, &[("Get", None)]);
    assert_eq!(success(&result, 0), Some("0"));
}

#[test]
fn mixed_case_operations_share_one_registration() {
    let registry = typed(counter());
    for spelling in ["add", "Add", "ADD", "aDd"] {
        let result = run(&registry, None, &[(spelling, Some("7"))]);
        assert_eq!(success(&result, 0), Some("7"));
    }
}

#[test]
fn duplicate_operations_leave_the_first_handler_intact() {
    let mut methods = counter();
    assert!(methods.operation("ADD", |_, _| Ok(Some(-1))).is_err());
    assert_eq!(
        success(&run(&typed(methods), None, &[("add", Some("9"))]), 0),
        Some("9")
    );
}

#[test]
fn unknown_operation_does_not_autosave() {
    let result = run(
        &typed(counter()),
        None,
        &[("doesNotExist", None), ("add!", None)],
    );
    for i in [0, 1] {
        assert!(
            failure(&result, i)
                .error_message
                .contains("does not support operation")
        );
    }
    assert_eq!(result.entity_state, None);
}

#[test]
fn missing_required_input_is_an_operation_failure() {
    let result = run(
        &typed(counter()),
        None,
        &[("Add", None), ("Add", Some("2"))],
    );
    assert!(
        failure(&result, 0)
            .error_message
            .contains("expected an input value")
    );
    assert_eq!(success(&result, 1), Some("2"));
}

#[test]
fn optional_input_defaults_only_when_absent() {
    let mut methods = EntityDispatcher::<Counter>::default();
    methods
        .optional("add", |state, _, amount: Option<i32>| {
            state.value += amount.unwrap_or(5);
            Ok(Some(state.value))
        })
        .unwrap();
    let result = run(&typed(methods), None, &[("Add", None), ("Add", Some("3"))]);
    assert_eq!(success(&result, 0), Some("5"));
    assert_eq!(success(&result, 1), Some("8"));
}

#[test]
fn json_null_satisfies_required_nullable_input() {
    let mut methods = EntityDispatcher::<Counter>::default();
    methods
        .required("IsNil", |_, ctx, input: Option<String>| {
            Ok(Some(input.is_none() && ctx.has_input()))
        })
        .unwrap();
    let result = run(
        &typed(methods),
        None,
        &[("IsNil", Some("null")), ("IsNil", None)],
    );
    assert_eq!(success(&result, 0), Some("true"));
    failure(&result, 1);
}

#[test]
fn context_and_input_bind_to_the_original_operation_and_key() {
    let mut methods = EntityDispatcher::<Vec<String>>::default();
    methods
        .required("process", |log, ctx, message: String| {
            log.push(format!("{}:{}:{}", ctx.id(), ctx.operation(), message));
            Ok(Some(log.len()))
        })
        .unwrap();
    let result = run(
        &typed(methods),
        None,
        &[("Process", Some(r#""hello world""#))],
    );
    assert_eq!(success(&result, 0), Some("1"));
    assert_eq!(
        result.entity_state.as_deref(),
        Some(r#"["@counter@Key@1:Process:hello world"]"#)
    );
}

#[test]
fn context_exposes_entity_and_original_operation_name() {
    let mut methods = EntityDispatcher::<String>::default();
    methods
        .operation("info", |last_op, ctx| {
            *last_op = ctx.operation().into();
            Ok(Some(ctx.id().to_string()))
        })
        .unwrap();
    let registry = typed(methods);
    let result = run(&registry, None, &[("Info", None)]);
    assert_eq!(success(&result, 0), Some(r#""@counter@Key@1""#));
    assert_eq!(result.entity_state.as_deref(), Some(r#""Info""#));
}

#[test]
fn implicit_delete_discards_state_in_any_case() {
    let registry = typed(counter());
    for (name, state) in [
        ("delete", r#"{"value":42}"#),
        ("Delete", "malformed"),
        ("DELETE", "null"),
    ] {
        let result = run(&registry, Some(state), &[(name, None)]);
        assert_eq!(success(&result, 0), None);
        assert_eq!(result.entity_state, None);
    }
}

#[test]
fn registered_delete_can_keep_a_tombstone() {
    let mut methods = EntityDispatcher::<Value>::default();
    methods
        .operation("Delete", |state, _| {
            state["deleted"] = json!(true);
            Ok(Some("custom delete"))
        })
        .unwrap();
    let result = run(
        &typed(methods),
        Some(r#"{"value":42,"deleted":false}"#),
        &[("delete", None)],
    );
    assert_eq!(success(&result, 0), Some(r#""custom delete""#));
    assert_eq!(
        serde_json::from_str::<Value>(result.entity_state.as_deref().unwrap()).unwrap(),
        json!({"value":42,"deleted":true})
    );
}

#[test]
fn explicit_delete_prevents_receiver_resurrection() {
    let mut methods = counter();
    methods
        .operation("Delete", |state, ctx| {
            state.value = 99;
            ctx.delete_state();
            Ok(Some("deleted via ctx"))
        })
        .unwrap();
    let result = run(
        &typed(methods),
        Some(r#"{"value":42}"#),
        &[("delete", None)],
    );
    assert_eq!(success(&result, 0), Some(r#""deleted via ctx""#));
    assert_eq!(result.entity_state, None);
}

#[test]
fn explicit_replacement_wins_over_receiver() {
    let mut methods = EntityDispatcher::<Value>::default();
    methods
        .required("Replace", |state, ctx, value: i32| {
            *state = json!({"value":value,"mode":"receiver"});
            ctx.set_state(&json!({"value":value*2,"mode":"context"}))?;
            Ok(Some(value))
        })
        .unwrap();
    let result = run(&typed(methods), None, &[("Replace", Some("5"))]);
    assert_eq!(success(&result, 0), Some("5"));
    assert_eq!(
        serde_json::from_str::<Value>(result.entity_state.as_deref().unwrap()).unwrap(),
        json!({"value":10,"mode":"context"})
    );
}

struct Unencodable;

impl Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("unsupported payload"))
    }
}

#[test]
fn rejected_explicit_write_leaves_auto_save_enabled() {
    let mut methods = counter();
    methods
        .operation("mutate", |state, ctx| {
            state.value += 1;
            ensure!(ctx.set_state(&Unencodable).is_err());
            Ok(Some(state.value))
        })
        .unwrap();
    let result = run(&typed(methods), None, &[("mutate", None)]);
    assert_eq!(success(&result, 0), Some("1"));
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":1}"#));
}

fn function_counter() -> EntityRegistry {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            let mut value = ctx.state::<i32>()?.unwrap_or_default();
            match ctx.operation() {
                "increment" => value += 1,
                "add" => value += ctx.input::<i32>()?,
                "set" => value = ctx.input()?,
                "delete" => {
                    ctx.delete_state();
                    return Ok(None);
                }
                "get" => return Ok(Some(value)),
                "fail" => bail!("rejected"),
                "fail_after_set" => {
                    ctx.set_state(&999)?;
                    bail!("intentional failure");
                }
                _ => bail!("unknown operation"),
            }
            ctx.set_state(&value)?;
            Ok(Some(value))
        })
        .unwrap();
    registry
}

#[test]
fn registry_rejects_bad_names_and_duplicate_handlers() {
    let mut registry = function_counter();
    for name in ["counter", "COUNTER", "", "bad@name"] {
        assert!(registry.register(name, |_| Ok(Some(-1))).is_err());
    }
    assert_eq!(
        success(&run(&registry, None, &[("get", None)]), 0),
        Some("0")
    );
}

#[test]
fn wildcard_fills_only_unregistered_names() {
    let mut registry = function_counter();
    registry
        .register("*", |ctx| {
            Ok(Some(format!(
                "handled {} on {}",
                ctx.operation(),
                ctx.id().name()
            )))
        })
        .unwrap();
    let mut request = batch(None, &[("test", None)]);
    request.instance_id = "@anything@key1".into();
    let result = registry.execute(request, String::new()).unwrap();
    assert_eq!(success(&result, 0), Some(r#""handled test on anything""#));
    assert_eq!(
        success(&run(&registry, Some("42"), &[("get", None)]), 0),
        Some("42")
    );
}

#[test]
fn unknown_entity_preserves_state_and_fails_each_operation_permanently() {
    let result = run(
        &EntityRegistry::default(),
        Some("7"),
        &[("test", None), ("other", None)],
    );
    for i in [0, 1] {
        let details = failure(&result, i);
        assert_eq!(details.error_type, "EntityTaskNotFound");
        assert!(details.is_non_retriable);
    }
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    assert!(result.actions.is_empty());
}

#[test]
fn empty_batch_emits_no_results_or_actions() {
    let result = run(&function_counter(), None, &[]);
    assert!(result.results.is_empty() && result.actions.is_empty());
    assert_eq!(result.entity_state, None);
}

#[test]
fn function_add_round_trips_between_deliveries() {
    let registry = function_counter();
    let first = run(&registry, None, &[("add", Some("5"))]);
    assert_eq!(success(&first, 0), Some("5"));
    assert_eq!(first.entity_state.as_deref(), Some("5"));
    let second = run(
        &registry,
        first.entity_state.as_deref(),
        &[("add", Some("3"))],
    );
    assert_eq!(success(&second, 0), Some("8"));
    assert_eq!(second.entity_state.as_deref(), Some("8"));
    let third = run(&registry, second.entity_state.as_deref(), &[("get", None)]);
    assert_eq!(success(&third, 0), Some("8"));
}

#[test]
fn batch_observes_prior_successes_in_order() {
    let result = run(
        &function_counter(),
        None,
        &[("add", Some("10")), ("add", Some("20")), ("get", None)],
    );
    assert_eq!(success(&result, 0), Some("10"));
    assert_eq!(success(&result, 1), Some("30"));
    assert_eq!(success(&result, 2), Some("30"));
    assert_eq!(result.entity_state.as_deref(), Some("30"));
}

#[test]
fn operation_error_does_not_end_the_batch() {
    let result = run(
        &function_counter(),
        None,
        &[("increment", None), ("fail", None), ("increment", None)],
    );
    assert_eq!(success(&result, 0), Some("1"));
    failure(&result, 1);
    assert_eq!(success(&result, 2), Some("2"));
    assert_eq!(result.entity_state.as_deref(), Some("2"));
}

#[test]
fn explicit_write_is_rolled_back_on_failure() {
    let result = run(
        &function_counter(),
        None,
        &[("set", Some("10")), ("fail_after_set", None), ("get", None)],
    );
    assert_eq!(success(&result, 0), Some("10"));
    assert!(
        failure(&result, 1)
            .error_message
            .contains("intentional failure")
    );
    assert_eq!(success(&result, 2), Some("10"));
    assert_eq!(result.entity_state.as_deref(), Some("10"));
}

#[test]
fn deleting_state_survives_the_next_delivery() {
    let registry = function_counter();
    let first = run(&registry, None, &[("set", Some("42"))]);
    assert_eq!(first.entity_state.as_deref(), Some("42"));
    let second = run(
        &registry,
        first.entity_state.as_deref(),
        &[("delete", None)],
    );
    assert_eq!(success(&second, 0), None);
    assert_eq!(second.entity_state, None);
}

#[test]
fn committed_increments_survive_a_batch_boundary() {
    let registry = function_counter();
    let first = run(&registry, None, &[("increment", None); 3]);
    assert_eq!(first.entity_state.as_deref(), Some("3"));
    let second = run(
        &registry,
        first.entity_state.as_deref(),
        &[("increment", None), ("get", None)],
    );
    assert_eq!(success(&second, 0), Some("4"));
    assert_eq!(success(&second, 1), Some("4"));
    assert_eq!(second.entity_state.as_deref(), Some("4"));
}

#[test]
fn raw_state_can_be_replaced_then_cleared() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            ctx.set_raw_state(r#"{"version":1}"#);
            ensure!(ctx.has_state() && ctx.raw_state() == Some(r#"{"version":1}"#));
            ctx.set_raw_state("");
            Ok(Some(ctx.has_state()))
        })
        .unwrap();
    let result = run(&registry, None, &[("edit", None)]);
    assert_eq!(success(&result, 0), Some("false"));
    assert_eq!(result.entity_state, None);
}

#[test]
fn required_string_input_distinguishes_missing_and_malformed() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| Ok(Some(ctx.input::<String>()?)))
        .unwrap();
    let result = run(
        &registry,
        None,
        &[
            ("echo", Some(r#""hello""#)),
            ("echo", None),
            ("echo", Some("")),
        ],
    );
    assert_eq!(success(&result, 0), Some(r#""hello""#));
    failure(&result, 1);
    failure(&result, 2);
}

#[test]
fn invalid_state_fails_only_on_read_and_survives_verbatim() {
    let result = run(&function_counter(), Some("not-json"), &[("get", None)]);
    failure(&result, 0);
    assert_eq!(result.entity_state.as_deref(), Some("not-json"));
}

#[test]
fn result_encoding_failure_discards_writes_and_actions() {
    let mut methods = counter();
    methods
        .operation("bad", |state, ctx| {
            state.value = 42;
            ctx.set_state(state)?;
            ctx.signal(&EntityId::new("receiver", "key")?, "notify", None, None)?;
            Ok(Some(Unencodable))
        })
        .unwrap();
    let result = run(&typed(methods), None, &[("bad", None), ("add", Some("1"))]);
    failure(&result, 0);
    assert_eq!(success(&result, 1), Some("1"));
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":1}"#));
    assert!(result.actions.is_empty());
}

#[test]
fn unwinding_handler_rolls_back_and_reports_the_panic() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            if ctx.operation() == "panic" {
                ctx.delete_state();
                ctx.signal(&EntityId::new("receiver", "key")?, "notify", None, None)?;
                panic!("oh no!");
            }
            ctx.state::<i32>()
        })
        .unwrap();
    let result = run(&registry, Some("7"), &[("panic", None), ("get", None)]);
    let details = failure(&result, 0);
    assert_eq!(details.error_type, "EntityOperationPanic");
    assert!(details.error_message.contains("oh no!"));
    assert_eq!(success(&result, 1), Some("7"));
    assert!(result.actions.is_empty());
}

#[test]
fn nested_cart_contents_and_total_survive_operations() {
    #[derive(Serialize, Deserialize)]
    struct Item {
        name: String,
        price: i32,
    }
    #[derive(Default, Serialize, Deserialize)]
    struct Cart {
        items: Vec<Item>,
        total: i32,
    }
    let mut methods = EntityDispatcher::<Cart>::default();
    methods
        .required("add_item", |cart, _, item: Item| {
            cart.total += item.price;
            cart.items.push(item);
            Ok(Some(cart.items.len()))
        })
        .unwrap();
    methods
        .operation("get", |cart, _| Ok(Some(serde_json::to_value(cart)?)))
        .unwrap();
    let result = run(
        &typed(methods),
        None,
        &[
            ("add_item", Some(r#"{"name":"apple","price":3}"#)),
            ("add_item", Some(r#"{"name":"banana","price":2}"#)),
            ("get", None),
        ],
    );
    assert_eq!(success(&result, 0), Some("1"));
    assert_eq!(success(&result, 1), Some("2"));
    assert_eq!(
        serde_json::from_str::<Value>(success(&result, 2).unwrap()).unwrap(),
        json!({"items":[{"name":"apple","price":3},{"name":"banana","price":2}],"total":5})
    );
}

#[test]
fn factory_runs_once_even_without_state_or_operations() {
    let mut registry = EntityRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    registry
        .register_factory("counter", move |id| {
            ensure!(id.key() == "Key@1");
            observed.fetch_add(1, Ordering::Relaxed);
            Ok(EntityBatch::new(|_| Ok(None::<()>)))
        })
        .unwrap();
    let result = run(&registry, None, &[]);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(result.entity_state, None);
}

#[derive(Debug)]
struct BatchError;
impl std::fmt::Display for BatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("batch error")
    }
}
impl std::error::Error for BatchError {}

#[test]
fn factory_error_keeps_its_source_and_rejects_the_batch() {
    let mut registry = EntityRegistry::default();
    registry
        .register_factory("counter", |_| Err(BatchError.into()))
        .unwrap();
    let error = registry
        .execute(batch(None, &[]), String::new())
        .unwrap_err();
    assert!(error.is::<BatchError>());
    assert!(error.to_string().contains("failed to create entity"));
}

#[test]
fn close_error_withholds_completion_and_preserves_its_source() {
    let mut registry = EntityRegistry::default();
    registry
        .register_factory("counter", |_| {
            Ok(EntityBatch::new(|ctx| {
                ctx.set_state(&42)?;
                Ok(Some(42))
            })
            .with_close(|| Err(BatchError.into())))
        })
        .unwrap();
    let error = registry
        .execute(batch(None, &[("set", None)]), String::new())
        .unwrap_err();
    assert!(error.is::<BatchError>());
    assert!(error.to_string().contains("failed to close entity batch"));
}

#[test]
fn factory_resources_are_scoped_to_one_batch_and_close_after_operation_errors() {
    let mut registry = EntityRegistry::default();
    let closed = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&closed);
    registry
        .register_factory("counter", move |_| {
            let mut calls = 0;
            let count = Arc::clone(&observed);
            Ok(EntityBatch::new(move |ctx| {
                calls += 1;
                if ctx.operation() == "fail" {
                    bail!("failed")
                }
                Ok(Some(calls))
            })
            .with_close(move || {
                count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }))
        })
        .unwrap();
    let first = run(
        &registry,
        None,
        &[("call", None), ("fail", None), ("call", None)],
    );
    assert_eq!(success(&first, 0), Some("1"));
    failure(&first, 1);
    assert_eq!(success(&first, 2), Some("3"));
    assert_eq!(closed.load(Ordering::Relaxed), 1);
    assert_eq!(
        success(&run(&registry, None, &[("call", None)]), 0),
        Some("1")
    );
    assert_eq!(closed.load(Ordering::Relaxed), 2);
}

fn child(name: &str, id: &str, input: Option<&str>) -> StartNewOrchestrationAction {
    StartNewOrchestrationAction {
        name: name.into(),
        instance_id: id.into(),
        input: input.map(str::to_owned),
        ..Default::default()
    }
}

#[test]
fn failed_signal_is_discarded_without_consuming_an_action_id() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            ctx.signal(
                &EntityId::new("receiver", ctx.operation())?,
                "notify",
                None,
                None,
            )?;
            if ctx.operation() == "fail" {
                bail!("rollback")
            }
            Ok(Some(ctx.operation().to_owned()))
        })
        .unwrap();
    let result = run(
        &registry,
        None,
        &[("first", None), ("fail", None), ("third", None)],
    );
    failure(&result, 1);
    assert_eq!(result.actions.len(), 2);
    assert_eq!(result.actions[0].id, 0);
    assert_eq!(result.actions[1].id, 1);
    assert_eq!(signal(&result, 0).instance_id, "@receiver@first");
    assert_eq!(signal(&result, 1).instance_id, "@receiver@third");
}

#[test]
fn signal_serializes_a_string_for_its_target() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            ctx.signal(
                &EntityId::new("receiver", "key2")?,
                "notify",
                Some(json!("hello")),
                None,
            )?;
            Ok(None::<()>)
        })
        .unwrap();
    let result = run(&registry, None, &[("send", None)]);
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.actions.len(), 1);
    let action = signal(&result, 0);
    assert_eq!(action.instance_id, "@receiver@key2");
    assert_eq!(action.name, "notify");
    assert_eq!(action.input.as_deref(), Some(r#""hello""#));
}

#[test]
fn signals_and_start_share_ordered_action_ids() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            for key in ["w1", "w2"] {
                ctx.signal(&EntityId::new("worker", key)?, "process", None, None)?;
            }
            ctx.start_orchestration(child(
                "CleanupOrchestrator",
                "cleanup-1",
                Some(r#""batch-42""#),
            ))?;
            Ok(Some("notified"))
        })
        .unwrap();
    let result = run(&registry, None, &[("notify_all", None)]);
    assert_eq!(success(&result, 0), Some(r#""notified""#));
    assert_eq!(
        result.actions.iter().map(|a| a.id).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(signal(&result, 0).instance_id, "@worker@w1");
    assert_eq!(signal(&result, 0).name, "process");
    assert_eq!(signal(&result, 1).instance_id, "@worker@w2");
    let action = start(&result, 2);
    assert_eq!(action.name, "CleanupOrchestrator");
    assert_eq!(action.instance_id, "cleanup-1");
    assert_eq!(action.input.as_deref(), Some(r#""batch-42""#));
}

#[test]
fn actions_without_an_operation_span_do_not_invent_trace_context() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            ctx.signal(&EntityId::new("target", "one")?, "signal", None, None)?;
            ctx.start_orchestration(child("child", "child-instance", None))?;
            Ok(None::<()>)
        })
        .unwrap();
    let result = run(&registry, None, &[("route", None)]);
    assert_eq!(result.actions.len(), 2);
    assert_eq!(signal(&result, 0).parent_trace_context, None);
    assert_eq!(start(&result, 1).parent_trace_context, None);
}

#[test]
fn delayed_actions_preserve_schedule_and_raw_child_input() {
    let mut registry = EntityRegistry::default();
    let when = Timestamp {
        seconds: 1_900_000_000,
        nanos: 45,
    };
    registry
        .register("counter", move |ctx| {
            ctx.signal(
                &EntityId::new("Other", "key2")?,
                "increment",
                Some(json!(5)),
                Some(when),
            )?;
            let mut action = child(
                "MyOrchestrator",
                "my-instance",
                Some(r#"{"hello":"world"}"#),
            );
            action.version = Some("1.2".into());
            action.scheduled_time = Some(when);
            ctx.start_orchestration(action)?;
            Ok(None::<()>)
        })
        .unwrap();
    let result = run(&registry, None, &[("schedule", None)]);
    let Some(Outcome::Success(success)) = &result.results[0].result_type else {
        panic!()
    };
    let send = signal(&result, 0);
    assert_eq!(send.instance_id, "@other@key2");
    assert_eq!(send.name, "increment");
    assert_eq!(send.input.as_deref(), Some("5"));
    assert_eq!(send.scheduled_time, Some(when));
    assert_eq!(send.request_time, success.start_time_utc);
    let action = start(&result, 1);
    assert_eq!(action.scheduled_time, Some(when));
    assert_eq!(action.request_time, success.start_time_utc);
    assert_eq!(action.version.as_deref(), Some("1.2"));
    assert_eq!(action.input.as_deref(), Some(r#"{"hello":"world"}"#));
}

#[test]
fn reserved_child_id_is_rejected_before_queuing() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            let result = ctx.start_orchestration(child("MyOrchestrator", "@counter@key1", None));
            Ok(Some(result.is_err()))
        })
        .unwrap();
    let result = run(&registry, None, &[("start", None)]);
    assert_eq!(success(&result, 0), Some("true"));
    assert!(result.actions.is_empty());
}

#[test]
fn generated_instance_ids_are_stable_across_redelivery_and_distinct_per_action() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            ctx.start_orchestration(child("child", "", None))?;
            if ctx.operation() == "twice" {
                ctx.start_orchestration(child("child", "", None))?;
            }
            Ok(None::<()>)
        })
        .unwrap();
    let request = batch(None, &[("start", None)]);
    let first = registry.execute(request.clone(), "first".into()).unwrap();
    let second = registry.execute(request.clone(), "next".into()).unwrap();
    assert_eq!(first.actions.len(), 1);
    assert_eq!(second.actions.len(), 1);
    let id = &start(&first, 0).instance_id;
    assert_eq!(id, &start(&second, 0).instance_id);
    assert_eq!(id.len(), 32);
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
    assert_eq!(id.as_bytes()[12], b'5');
    let mut distinct = request;
    distinct.operations[0].request_id = "another".into();
    distinct.operations[0].operation = "twice".into();
    let other = registry.execute(distinct, String::new()).unwrap();
    assert_ne!(id, &start(&other, 0).instance_id);
    assert_ne!(start(&other, 0).instance_id, start(&other, 1).instance_id);
}

const SIGNAL_ID: &str = "047d03ee-05cc-4030-82e9-294603345a22";
const CALL_ID: &str = "e8da703e-740d-4ac5-bc32-cfa9a0862a1d";

fn v2(events: Vec<Event>) -> EntityRequest {
    EntityRequest {
        instance_id: "@counter@key".into(),
        entity_state: Some("7".into()),
        operation_requests: events
            .into_iter()
            .map(|event| HistoryEvent {
                event_type: Some(event),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn add_signal(id: &str) -> Event {
    Event::EntityOperationSignaled(EntityOperationSignaledEvent {
        operation: "add".into(),
        request_id: id.into(),
        input: Some("3".into()),
        ..Default::default()
    })
}

fn get_call(id: &str, parent: Option<&str>) -> Event {
    Event::EntityOperationCalled(EntityOperationCalledEvent {
        operation: "get".into(),
        request_id: id.into(),
        parent_instance_id: parent.map(str::to_owned),
        parent_execution_id: Some("parent-execution".into()),
        ..Default::default()
    })
}

#[test]
fn v2_routes_only_calls_and_preserves_order_and_input() {
    let request = v2(vec![
        add_signal(SIGNAL_ID),
        get_call(CALL_ID, Some("parent-instance")),
    ]);
    let (legacy, infos) = request.clone().into_batch().unwrap();
    assert_eq!(legacy.entity_state.as_deref(), Some("7"));
    assert_eq!(legacy.operations.len(), 2);
    assert_eq!(legacy.properties.len(), 1);
    assert_eq!(
        legacy.properties[&format!("__durabletask.entity.signal.{SIGNAL_ID}")].kind,
        Some(Kind::BoolValue(true))
    );
    assert_eq!(infos.len(), 2);
    assert_eq!(infos[0].request_id, SIGNAL_ID);
    assert_eq!(infos[0].response_destination, None);
    assert_eq!(infos[1].request_id, CALL_ID);
    let parent = infos[1].response_destination.as_ref().unwrap();
    assert_eq!(parent.instance_id, "parent-instance");
    assert_eq!(parent.execution_id.as_deref(), Some("parent-execution"));
    let result = function_counter()
        .execute_v2(request, "v2-token".into())
        .unwrap();
    assert_eq!(result.completion_token, "v2-token");
    assert_eq!(result.operation_infos, infos);
    assert_eq!(success(&result, 1), Some("10"));
}

#[test]
fn legacy_signal_marker_requires_a_boolean_and_matches_the_request_id() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            Ok(Some((ctx.request_id().to_owned(), ctx.is_signal())))
        })
        .unwrap();
    let mut request = batch(None, &[("check", None); 3]);
    request.properties.insert(
        "__durabletask.entity.signal.req0".into(),
        prost_types::Value {
            kind: Some(Kind::BoolValue(true)),
        },
    );
    request.properties.insert(
        "__durabletask.entity.signal.req1".into(),
        prost_types::Value {
            kind: Some(Kind::StringValue("true".into())),
        },
    );
    let result = registry.execute(request, String::new()).unwrap();
    assert_eq!(success(&result, 0), Some(r#"["req0",true]"#));
    assert_eq!(success(&result, 1), Some(r#"["req1",false]"#));
    assert_eq!(success(&result, 2), Some(r#"["req2",false]"#));
}

#[test]
fn v2_call_without_a_destination_rejects_the_whole_request_before_dispatch() {
    let mut registry = EntityRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    registry
        .register("counter", move |_| {
            Ok(Some(observed.fetch_add(1, Ordering::Relaxed)))
        })
        .unwrap();
    for parent in [None, Some("")] {
        let request = v2(vec![add_signal(SIGNAL_ID), get_call(CALL_ID, parent)]);
        let err = registry.execute_v2(request, String::new()).unwrap_err();
        assert!(err.to_string().contains("missing its response destination"));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn v2_rejects_invalid_instance_id() {
    let mut request = v2(vec![]);
    request.instance_id = "not-an-entity".into();
    assert!(
        request
            .into_batch()
            .unwrap_err()
            .to_string()
            .contains("invalid entity instance ID")
    );
}

#[test]
fn v2_rejects_invalid_signal_id() {
    assert!(
        v2(vec![add_signal("not-a-guid")])
            .into_batch()
            .unwrap_err()
            .to_string()
            .contains("invalid entity signal request ID")
    );
}

#[test]
fn v2_rejects_invalid_call_id_before_destination_lookup() {
    assert!(
        v2(vec![get_call("not-a-guid", None)])
            .into_batch()
            .unwrap_err()
            .to_string()
            .contains("invalid entity call request ID")
    );
}

#[test]
fn v2_rejects_unrelated_history() {
    let request = v2(vec![Event::TimerCreated(TimerCreatedEvent::default())]);
    assert!(
        request
            .into_batch()
            .unwrap_err()
            .to_string()
            .contains("unsupported entity operation history event")
    );
}

#[test]
fn v2_failed_signal_retains_its_route_and_does_not_change_call_state() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            if ctx.is_signal() {
                ctx.set_state(&99)?;
                bail!("signal rejected");
            }
            ctx.state::<i32>()
        })
        .unwrap();
    let request = v2(vec![
        add_signal(SIGNAL_ID),
        get_call(CALL_ID, Some("parent")),
    ]);
    let result = registry.execute_v2(request, "token".into()).unwrap();
    assert_eq!(result.operation_infos.len(), 2);
    assert_eq!(result.operation_infos[0].response_destination, None);
    assert_eq!(result.operation_infos[1].request_id, CALL_ID);
    assert!(
        failure(&result, 0)
            .error_message
            .contains("signal rejected")
    );
    assert_eq!(success(&result, 1), Some("7"));
}

fn integer_methods() -> EntityRegistry {
    let mut methods = EntityDispatcher::<i32>::default();
    methods.operation("get", |n, _| Ok(Some(*n))).unwrap();
    methods
        .required("set", |n, _, value: i32| {
            *n = value;
            Ok(None::<()>)
        })
        .unwrap();
    methods
        .required("add", |n, _, value: i32| {
            *n += value;
            Ok(Some(*n))
        })
        .unwrap();
    methods
        .optional("increment", |n, _, value: Option<i32>| {
            *n += value.unwrap_or(1);
            Ok(Some(*n))
        })
        .unwrap();
    typed(methods)
}

#[test]
fn no_argument_method_returns_initial_integer() {
    let result = run(&integer_methods(), None, &[("get", None)]);
    assert_eq!(success(&result, 0), Some("0"));
}

#[test]
fn input_method_can_store_without_returning_a_value() {
    let result = run(&integer_methods(), None, &[("set", Some("42"))]);
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.entity_state.as_deref(), Some("42"));
}

#[test]
fn input_method_can_return_the_updated_value() {
    let result = run(&integer_methods(), None, &[("add", Some("5"))]);
    assert_eq!(success(&result, 0), Some("5"));
    assert_eq!(result.entity_state.as_deref(), Some("5"));
}

#[test]
fn no_argument_method_observes_committed_input() {
    let registry = integer_methods();
    let first = run(&registry, None, &[("set", Some("10"))]);
    let next = run(&registry, first.entity_state.as_deref(), &[("get", None)]);
    assert_eq!(success(&next, 0), Some("10"));
}

#[test]
fn optional_method_uses_default_increment() {
    let result = run(&integer_methods(), None, &[("increment", None)]);
    assert_eq!(success(&result, 0), Some("1"));
}

#[test]
fn optional_method_overrides_default_increment() {
    let result = run(&integer_methods(), None, &[("increment", Some("5"))]);
    assert_eq!(success(&result, 0), Some("5"));
}

#[test]
fn function_dispatch_receives_context_and_input() {
    let registry = function_counter();
    let first = run(&registry, None, &[("set", Some("42"))]);
    let next = run(&registry, first.entity_state.as_deref(), &[("get", None)]);
    assert_eq!(success(&next, 0), Some("42"));
}

const RAW: &str = r#"{"value": 7}"#;

fn state_reader() -> EntityRegistry {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| match ctx.operation() {
            "typed" => Ok(ctx.state::<Counter>()?.map(|v| json!(v.value))),
            "integer" => Ok(ctx.state::<i32>()?.map(Value::from)),
            "read" => ctx.state::<Value>(),
            "read_twice" => {
                let mut detached = ctx.state::<Value>()?.unwrap_or_default();
                detached["value"] = json!(98);
                Ok(ctx.state::<Counter>()?.map(|v| json!(v.value)))
            }
            "write" => {
                ctx.set_state(&json!({"value":8}))?;
                ctx.state::<Value>()
            }
            "rollback" => {
                ctx.set_state(&json!({"value":99}))?;
                bail!("reject write")
            }
            "raw" => Ok(ctx.raw_state().map(Value::from)),
            _ => Ok(None),
        })
        .unwrap();
    registry
}

#[test]
fn constructor_defers_parsing_even_for_an_opaque_payload() {
    let result = run(&state_reader(), Some(RAW), &[("raw", None)]);
    assert_eq!(success(&result, 0), Some(r#""{\"value\": 7}""#));
    let opaque = run(&state_reader(), Some("encoded:opaque"), &[("raw", None)]);
    assert_eq!(success(&opaque, 0), Some(r#""encoded:opaque""#));
}

#[test]
fn typed_read_deserializes_the_original_object() {
    let result = run(&state_reader(), Some(RAW), &[("typed", None)]);
    assert_eq!(success(&result, 0), Some("7"));
}

#[test]
fn untyped_read_returns_a_json_object() {
    let result = run(&state_reader(), Some(RAW), &[("read", None)]);
    assert_eq!(success(&result, 0), Some(r#"{"value":7}"#));
}

#[test]
fn unread_payload_passes_through_an_empty_batch() {
    let result = run(&state_reader(), Some(RAW), &[]);
    assert_eq!(result.entity_state.as_deref(), Some(RAW));
}

#[test]
fn detached_reads_do_not_double_encode_or_mutate_state() {
    let result = run(&state_reader(), Some(RAW), &[("read_twice", None)]);
    assert_eq!(success(&result, 0), Some("7"));
    assert_eq!(result.entity_state.as_deref(), Some(RAW));
    assert_eq!(
        serde_json::from_str::<Value>(result.entity_state.as_deref().unwrap()).unwrap(),
        json!({"value":7})
    );
}

#[test]
fn live_write_serializes_once_and_is_visible_immediately() {
    let result = run(&state_reader(), Some(RAW), &[("write", None)]);
    assert_eq!(success(&result, 0), Some(r#"{"value":8}"#));
    assert_eq!(result.entity_state.as_deref(), Some(r#"{"value":8}"#));
}

#[test]
fn absent_state_stays_absent_on_the_wire() {
    let result = run(&state_reader(), None, &[("noop", None)]);
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.entity_state, None);
}

#[test]
fn no_op_commit_keeps_the_original_json_bytes() {
    let result = run(&state_reader(), Some(RAW), &[("noop", None)]);
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.entity_state.as_deref(), Some(RAW));
}

#[test]
fn rollback_restores_the_committed_payload_including_whitespace() {
    let result = run(
        &state_reader(),
        Some(RAW),
        &[("noop", None), ("rollback", None)],
    );
    assert_eq!(success(&result, 0), None);
    failure(&result, 1);
    assert_eq!(result.entity_state.as_deref(), Some(RAW));
}

#[test]
fn zero_is_a_present_state() {
    let result = run(&state_reader(), Some("0"), &[("integer", None)]);
    assert_eq!(success(&result, 0), Some("0"));
    assert_eq!(result.entity_state.as_deref(), Some("0"));
}

#[test]
fn absent_integer_read_has_no_implicit_default() {
    let result = run(&state_reader(), None, &[("integer", None)]);
    assert_eq!(success(&result, 0), None);
    let explicit_null = run(&state_reader(), Some("null"), &[("read", None)]);
    assert_eq!(success(&explicit_null, 0), Some("null"));
}

#[test]
fn incompatible_integer_read_fails_without_losing_original_state() {
    let result = run(
        &state_reader(),
        Some(r#""not-an-int""#),
        &[("integer", None), ("read", None)],
    );
    failure(&result, 0);
    assert_eq!(success(&result, 1), Some(r#""not-an-int""#));
}

#[test]
fn invalid_schedules_and_empty_names_do_not_consume_action_ids() {
    let mut registry = EntityRegistry::default();
    registry
        .register("counter", |ctx| {
            let target = EntityId::new("target", "key")?;
            ensure!(ctx.signal(&target, "", None, None).is_err());
            ensure!(
                ctx.signal(
                    &target,
                    "bad",
                    None,
                    Some(Timestamp {
                        seconds: 1,
                        nanos: -1
                    })
                )
                .is_err()
            );
            let mut invalid = child("invalid", "", None);
            invalid.scheduled_time = Some(Timestamp {
                seconds: 253_402_300_800,
                nanos: 0,
            });
            ensure!(ctx.start_orchestration(invalid).is_err());
            ensure!(ctx.start_orchestration(child("", "", None)).is_err());
            ctx.signal(&target, "ok", Some(Value::Null), None)?;
            Ok(None::<()>)
        })
        .unwrap();
    let result = run(&registry, None, &[("send", None)]);
    assert_eq!(success(&result, 0), None);
    assert_eq!(result.actions.len(), 1);
    assert_eq!(result.actions[0].id, 0);
    assert_eq!(signal(&result, 0).input.as_deref(), Some("null"));
}

#[path = "entity_dispatch/export.rs"]
mod export;
