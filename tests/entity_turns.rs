//! Go entity operations and Python method routing on real SDK batches.
use anyhow::{Result, bail, ensure};
use durabletask::{
    Context, EntityId, Workflow,
    entity_dispatch::{EntityContext, EntityDispatcher, EntityRegistry},
    entity_locks::EntityLocks,
    entity_turns::{
        MethodCache, Parameter, PythonEntity, PythonEntityExecutor, entity_support, go_entity_turn,
        object_batch,
    },
    wire::{
        history_event::EventType as Event, operation_action::OperationActionType as Effect,
        operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn batch(ops: &[(&str, Option<&str>)]) -> EntityBatchRequest {
    EntityBatchRequest {
        instance_id: "@counter@key".into(),
        operations: ops
            .iter()
            .enumerate()
            .map(|(i, (op, input))| OperationRequest {
                operation: (*op).into(),
                request_id: i.to_string(),
                input: input.map(str::to_owned),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
fn success(result: &EntityBatchResult, index: usize) -> Option<&str> {
    let Some(Outcome::Success(done)) = &result.results[index].result_type else {
        panic!("failure {:?}", result.results[index])
    };
    done.result.as_deref()
}
fn failure(result: &EntityBatchResult, index: usize) -> &TaskFailureDetails {
    let Some(Outcome::Failure(failed)) = &result.results[index].result_type else {
        panic!("expected failure")
    };
    failed.failure_details.as_ref().unwrap()
}
fn run(
    registry: &EntityRegistry,
    state: Option<&str>,
    ops: &[(&str, Option<&str>)],
) -> Result<EntityBatchResult> {
    let mut request = batch(ops);
    request.entity_state = state.map(str::to_owned);
    let response = registry.execute(request, "token".into())?;
    assert_eq!(response.results.len(), ops.len());
    assert!(response.failure_details.is_none());
    Ok(response)
}

#[test]
fn cache_distinguishes_false_hits_and_evicts_in_insertion_order() {
    let cache = MethodCache::new(2);
    assert_eq!(cache.get::<i32>("missing"), None);
    cache.insert::<i32>("op", false);
    assert_eq!(cache.get::<i32>("op"), Some(false));
    assert!(cache.contains::<i32>("op"));
    cache.insert::<i32>("op", true);
    cache.insert::<String>("op", true);
    assert_eq!(cache.get::<i32>("op"), Some(true));
    cache.insert::<f64>("op", true);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.get::<i32>("op"), None);
    assert_eq!(cache.get::<String>("op"), Some(true));
    assert_eq!(cache.get::<f64>("op"), Some(true));
}

#[test]
fn non_positive_capacity_still_caches_one_signature() {
    for bound in [0, -1, -1024] {
        let cache = MethodCache::new(bound);
        cache.insert::<i32>("op", true);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get::<i32>("op"), Some(true));
        assert!(cache.contains::<i32>("op"));
        cache.insert::<String>("op", false);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get::<String>("op"), Some(false));
        assert_eq!(cache.get::<i32>("op"), None);
    }
}

#[test]
fn concurrent_writers_share_one_bounded_signature_table() {
    struct Entity<const I: usize>;
    let cache = MethodCache::new(8);
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let (cache, barrier) = (&cache, &barrier);
            scope.spawn(move || {
                let op = format!("op{worker}");
                barrier.wait();
                macro_rules! insert {
                    ($($index:literal),*) => {
                        $(cache.insert::<Entity<$index>>(&op, $index % 2 == 0);)*
                    };
                }
                insert!(
                    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                    22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41,
                    42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61,
                    62, 63
                );
            });
        }
    });
    assert_eq!(cache.len(), 8);
}

#[derive(Default, Clone)]
struct Counter(Arc<AtomicUsize>);
impl PythonEntity for Counter {
    fn signature(&self, method: &str) -> Option<&[Parameter]> {
        self.0.fetch_add(1, Ordering::Relaxed);
        match method {
            "add" => Some(&[Parameter::Required]),
            "get" => Some(&[]),
            _ => None,
        }
    }
    fn invoke(&self, ctx: &mut EntityContext<'_>, args: &[Value]) -> Result<Option<Value>> {
        let state = ctx.state_or(0_i64)?;
        match (ctx.operation(), args) {
            ("get", []) => Ok(Some(json!(state))),
            ("add", [amount]) => {
                let sum = state + amount.as_i64().unwrap();
                ctx.set_state(&sum)?;
                Ok(Some(json!(sum)))
            }
            _ => bail!("wrong method arguments"),
        }
    }
}
impl Counter {
    fn reads(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}
#[test]
fn repeated_operations_resolve_once_per_executor_even_at_capacity_one() -> Result<()> {
    for (count, clamped) in [(5, false), (2, false), (3, true)] {
        let counter = Counter::default();
        let executor = if clamped {
            PythonEntityExecutor::with_cache(
                "counter",
                counter.clone(),
                Arc::new(MethodCache::new(0)),
            )?
        } else {
            PythonEntityExecutor::new("counter", counter.clone())?
        };
        let mut state = None;
        for _ in 0..count {
            let mut request = batch(&[("add", Some("1"))]);
            request.entity_state = state;
            state = executor.execute(request, "token".into())?.entity_state;
        }
        assert_eq!(state, Some(count.to_string()));
        assert_eq!(counter.reads(), 1);
    }
    Ok(())
}
#[test]
fn independent_executors_share_one_type_and_operation_key() -> Result<()> {
    let counter = Counter::default();
    let cache = Arc::new(MethodCache::default());
    for _ in 0..3 {
        let executor =
            PythonEntityExecutor::with_cache("counter", counter.clone(), Arc::clone(&cache))?;
        let result = executor.execute(batch(&[("add", Some("1"))]), "token".into())?;
        assert_eq!(success(&result, 0), Some("1"));
    }
    assert_eq!(counter.reads(), 1);
    Ok(())
}
#[test]
fn batch_completion_and_subsequent_batches_reuse_the_worker_cache() -> Result<()> {
    let counter = Counter::default();
    let worker = PythonEntityExecutor::new("counter", counter.clone())?;
    let mut completed = Vec::new();
    worker.complete(batch(&[("add", Some("1")); 5]), "token".into(), |result| {
        completed.push(result);
        Ok(())
    })?;
    assert_eq!(completed.len(), 1);
    let result = &completed[0];
    assert_eq!(result.completion_token, "token");
    assert_eq!(result.results.len(), 5);
    for index in 0..5 {
        assert!(success(result, index).is_some());
    }
    assert_eq!(result.entity_state.as_deref(), Some("5"));
    assert_eq!(counter.reads(), 1);
    assert!(worker.cache().contains::<Counter>("add"));
    for _ in 0..3 {
        worker.complete(batch(&[("add", Some("1"))]), "token".into(), |result| {
            completed.push(result);
            Ok(())
        })?;
    }
    assert_eq!(completed.len(), 4);
    assert_eq!(counter.reads(), 1);
    Ok(())
}
#[test]
fn mixed_signatures_keep_argument_arity_and_python_attribute_errors() -> Result<()> {
    let counter = Counter::default();
    let worker = PythonEntityExecutor::new("counter", counter.clone())?;
    let result = worker.execute(
        batch(&[
            ("add", Some("2")),
            ("get", None),
            ("add", Some("3")),
            ("get", None),
        ]),
        "token".into(),
    )?;
    assert_eq!(result.results.len(), 4);
    assert_eq!(
        (0..4)
            .map(|i| success(&result, i).unwrap())
            .collect::<Vec<_>>(),
        ["2", "2", "5", "5"]
    );
    assert_eq!(counter.reads(), 2);
    let result = worker.execute(batch(&[("missing", None)]), "token".into())?;
    let details = failure(&result, 0);
    assert_eq!(details.error_type, "builtins.AttributeError");
    assert!(
        details
            .error_message
            .contains("does not have operation 'missing'")
    );
    Ok(())
}

#[derive(Serialize, Deserialize, Default)]
struct State {
    count: i32,
    name: String,
}

#[test]
fn state_reads_see_pending_writes_and_both_kinds_of_absence() -> Result<()> {
    let mut registry = EntityRegistry::default();
    registry.register("counter", |ctx| {
        match ctx.operation() {
            "empty" => {
                assert!(!ctx.has_state());
                assert!(ctx.required_state::<i32>().is_err());
            }
            "integer" => {
                ctx.set_state(&42)?;
                assert!(ctx.has_state());
                assert_eq!(ctx.required_state::<i32>()?, 42);
            }
            "nil" => {
                assert!(ctx.has_state());
                ctx.set_optional_state::<Value>(None)?;
                assert!(!ctx.has_state());
            }
            "typed" => {
                assert!(ctx.has_state());
                let absent: Option<&i32> = None;
                ctx.set_optional_state(absent)?;
                assert!(!ctx.has_state());
            }
            "record" => {
                ctx.set_state(&State {
                    count: 5,
                    name: "hello".into(),
                })?;
                assert!(ctx.has_state());
                let value: State = ctx.required_state()?;
                assert_eq!(value.count, 5);
                assert_eq!(value.name, "hello");
            }
            _ => bail!("unexpected operation"),
        }
        Ok(None::<()>)
    })?;
    let result = run(
        &registry,
        None,
        &[
            ("empty", None),
            ("integer", None),
            ("nil", None),
            ("integer", None),
            ("typed", None),
            ("record", None),
        ],
    )?;
    for index in 0..6 {
        assert_eq!(success(&result, index), None);
    }
    assert_eq!(
        result.entity_state.as_deref(),
        Some(r#"{"count":5,"name":"hello"}"#)
    );
    Ok(())
}

#[test]
fn signal_actions_preserve_target_input_and_absent_trace() -> Result<()> {
    let mut registry = EntityRegistry::default();
    registry.register("counter", |ctx| {
        match ctx.operation() {
            "send" => ctx.signal(
                &EntityId::new("other", "key2")?,
                "increment",
                Some(json!(5)),
                None,
            )?,
            "typed" => {
                let absent: Option<&i32> = None;
                ctx.signal_with_input(&EntityId::new("other", "key")?, "operation", absent)?;
            }
            _ => ctx.signal(
                &EntityId::new("bad@name", "key2")?,
                "increment",
                Some(json!(5)),
                None,
            )?,
        }
        Ok(None::<()>)
    })?;
    for op in ["send", "typed", "invalid"] {
        let result = run(&registry, None, &[(op, None)])?;
        if op == "invalid" {
            failure(&result, 0);
            assert!(result.actions.is_empty());
            continue;
        }
        success(&result, 0);
        assert_eq!(result.actions.len(), 1);
        let Some(Effect::SendSignal(signal)) = &result.actions[0].operation_action_type else {
            panic!("missing signal")
        };
        if op == "typed" {
            assert_eq!(signal.input, None);
        } else {
            assert_eq!(signal.instance_id, "@other@key2");
            assert_eq!(signal.name, "increment");
            assert_eq!(signal.input.as_deref(), Some("5"));
            assert_eq!(signal.parent_trace_context, None);
        }
    }
    Ok(())
}
#[test]
fn starts_preserve_explicit_identity_or_generate_lowercase_hex() -> Result<()> {
    let mut registry = EntityRegistry::default();
    registry.register("counter", |ctx| {
        let mut start = StartNewOrchestrationAction {
            name: "MyOrchestrator".into(),
            ..Default::default()
        };
        if ctx.operation() == "explicit" {
            start.instance_id = "my-instance".into();
            ctx.start_with_input(start, Some("hello"))?;
        } else {
            let absent: Option<&i32> = None;
            ctx.start_with_input(start, absent)?;
        }
        Ok(None::<()>)
    })?;
    for op in ["explicit", "generated"] {
        let result = run(&registry, None, &[(op, None)])?;
        success(&result, 0);
        assert_eq!(result.actions.len(), 1);
        let Some(Effect::StartNewOrchestration(start)) = &result.actions[0].operation_action_type
        else {
            panic!("missing start")
        };
        assert_eq!(start.name, "MyOrchestrator");
        assert!(start.parent_trace_context.is_none());
        if op == "explicit" {
            assert_eq!(start.instance_id, "my-instance");
            assert_eq!(start.input.as_deref(), Some(r#""hello""#));
        } else {
            assert_eq!(start.instance_id.len(), 32);
            assert!(
                start
                    .instance_id
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            );
            assert!(start.input.is_none());
        }
    }
    Ok(())
}

#[derive(Default, Serialize, Deserialize)]
struct Total {
    value: i32,
}
impl Total {
    fn read(&self) -> i32 {
        self.value
    }
}
fn total_registry() -> Result<EntityRegistry> {
    let mut methods = EntityDispatcher::<Total>::default();
    methods.required("Add", |state, _, amount: i32| {
        state.value += amount;
        Ok(Some(state.value))
    })?;
    let mut registry = EntityRegistry::default();
    registry.register_typed("counter", methods)?;
    Ok(registry)
}
#[test]
fn typed_operations_match_case_and_implicit_deletion() -> Result<()> {
    let registry = total_registry()?;
    for method in ["add", "Add", "ADD"] {
        let result = run(&registry, None, &[(method, Some("7"))])?;
        assert_eq!(success(&result, 0), Some("7"));
    }
    for method in ["delete", "Delete"] {
        let result = run(&registry, Some(r#"{"value":42}"#), &[(method, None)])?;
        assert!(success(&result, 0).is_none());
        assert!(result.entity_state.is_none());
    }
    let missing = run(&registry, None, &[("doesNotExist", None)])?;
    assert!(
        failure(&missing, 0)
            .error_message
            .contains("does not support operation")
    );
    Ok(())
}
#[test]
fn concurrent_first_dispatch_and_singleton_batches_do_not_share_state() -> Result<()> {
    let registry = total_registry()?;
    let gate = Barrier::new(32);
    std::thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                gate.wait();
                let result = run(&registry, None, &[("Add", Some("1"))]).unwrap();
                assert_eq!(success(&result, 0), Some("1"));
            });
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = EntityRegistry::default();
    let captured = Arc::clone(&calls);
    registry.register("counter", move |_| {
        captured.fetch_add(1, Ordering::Relaxed);
        Ok(None::<()>)
    })?;
    std::thread::scope(|scope| {
        for _ in 0..16 {
            scope.spawn(|| {
                let result = run(&registry, None, &[("run", None)]).unwrap();
                assert_eq!(result.results.len(), 1);
                assert!(success(&result, 0).is_none());
            });
        }
    });
    assert_eq!(calls.load(Ordering::Relaxed), 16);
    Ok(())
}

#[derive(Default, Serialize, Deserialize)]
struct Job {
    status: String,
    name: String,
}
#[test]
fn job_transitions_survive_failed_updates_and_delete_recreate() -> Result<()> {
    let mut methods = EntityDispatcher::<Job>::default();
    methods.required("Create", |job, _, name: String| {
        ensure!(
            job.status.is_empty(),
            "job already exists with status {}",
            job.status
        );
        job.status = "active".into();
        job.name = name;
        Ok(Some(job.status.clone()))
    })?;
    for (method, target) in [("Complete", "completed"), ("Fail", "failed")] {
        methods.operation(method, move |job, _| {
            ensure!(job.status == "active", "invalid transition");
            job.status = target.into();
            Ok(Some(target))
        })?;
    }
    let mut registry = EntityRegistry::default();
    registry.register_typed("counter", methods)?;
    let result = run(
        &registry,
        None,
        &[("Create", Some(r#""myJob""#)), ("Complete", None)],
    )?;
    assert_eq!(success(&result, 0), Some(r#""active""#));
    assert_eq!(success(&result, 1), Some(r#""completed""#));
    let result = run(&registry, None, &[("Complete", None)])?;
    assert!(
        failure(&result, 0)
            .error_message
            .contains("invalid transition")
    );
    let result = run(
        &registry,
        None,
        &[
            ("Create", Some(r#""first""#)),
            ("Create", Some(r#""second""#)),
        ],
    )?;
    success(&result, 0);
    assert!(failure(&result, 1).error_message.contains("already exists"));
    assert_eq!(
        serde_json::from_str::<Job>(result.entity_state.as_deref().unwrap())?.name,
        "first"
    );
    let result = run(
        &registry,
        None,
        &[
            ("Create", Some(r#""v1""#)),
            ("Fail", None),
            ("delete", None),
        ],
    )?;
    success(&result, 0);
    success(&result, 1);
    success(&result, 2);
    assert!(result.entity_state.is_none());
    let result = run(
        &registry,
        result.entity_state.as_deref(),
        &[("Create", Some(r#""v2""#))],
    )?;
    assert_eq!(success(&result, 0), Some(r#""active""#));
    Ok(())
}

#[test]
fn typed_method_return_shapes_keep_void_results_absent() -> Result<()> {
    let mut methods = EntityDispatcher::<Total>::default();
    methods.void("NoReturn", |_| {})?;
    methods.fallible("ErrorOnly", |_| Ok(()))?;
    methods.fallible("ErrorOnlyFail", |_| bail!("error only"))?;
    methods.result("ResultOnly", |_| 42)?;
    let mut registry = EntityRegistry::default();
    registry.register_typed("counter", methods)?;
    let result = run(
        &registry,
        None,
        &[
            ("NoReturn", None),
            ("ErrorOnly", None),
            ("ErrorOnlyFail", None),
            ("ResultOnly", None),
        ],
    )?;
    assert_eq!(success(&result, 0), None);
    assert_eq!(success(&result, 1), None);
    assert!(failure(&result, 2).error_message.contains("error only"));
    assert_eq!(success(&result, 3), Some("42"));
    Ok(())
}

#[test]
fn direct_dispatch_preserves_causes_and_unwinds_until_the_batch_boundary() -> Result<()> {
    #[derive(Debug)]
    struct Cause;
    impl std::fmt::Display for Cause {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original")
        }
    }
    impl std::error::Error for Cause {}
    let mut methods = EntityDispatcher::<Total>::default();
    methods.fallible("Fail", |_| {
        Err(anyhow::Error::new(Cause).context("entity operation failed"))
    })?;
    methods.void("Panics", |_| panic!("boom"))?;
    let mut registry = EntityRegistry::default();
    registry.register("counter", move |ctx| {
        if ctx.operation() == "Fail" {
            let error = methods.dispatch_one(ctx).unwrap_err();
            assert!(error.to_string().contains("entity operation failed"));
            assert!(error.is::<Cause>());
        } else {
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                methods.dispatch_one(ctx)
            }))
            .unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"boom"));
        }
        Ok(None::<()>)
    })?;
    let result = run(&registry, None, &[("Fail", None), ("Panics", None)])?;
    success(&result, 0);
    success(&result, 1);
    Ok(())
}

#[test]
fn object_calls_survive_rollback_while_durable_state_does_not() -> Result<()> {
    let factories = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let starts = Arc::new(AtomicUsize::new(0));
    let mut registry = EntityRegistry::default();
    {
        let (factories, closes, starts) = (
            Arc::clone(&factories),
            Arc::clone(&closes),
            Arc::clone(&starts),
        );
        registry.register_factory("counter", move |_| {
            factories.fetch_add(1, Ordering::Relaxed);
            let starts = Arc::clone(&starts);
            let closes = Arc::clone(&closes);
            Ok(object_batch(
                0_i32,
                move |_| {
                    starts.fetch_add(1, Ordering::Relaxed);
                    Ok(Total { value: 10 })
                },
                |calls, state, ctx| match ctx.operation() {
                    "Add" | "Fail" => {
                        *calls += 1;
                        state.value += ctx.input::<i32>()?;
                        ensure!(ctx.operation() != "Fail", "failed");
                        Ok(Some(state.value))
                    }
                    "Read" => Ok(Some(state.read())),
                    "Calls" => Ok(Some(*calls)),
                    _ => bail!("unsupported"),
                },
            )
            .with_close(move || {
                closes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }))
        })?;
    }
    let result = run(
        &registry,
        None,
        &[
            ("Add", Some("1")),
            ("Fail", Some("100")),
            ("Read", None),
            ("Calls", None),
            ("delete", None),
            ("Read", None),
        ],
    )?;
    assert_eq!(factories.load(Ordering::Relaxed), 1);
    assert_eq!(closes.load(Ordering::Relaxed), 1);
    assert_eq!(starts.load(Ordering::Relaxed), 2);
    assert_eq!(success(&result, 0), Some("11"));
    assert!(failure(&result, 1).error_message.contains("failed"));
    assert_eq!(success(&result, 2), Some("11"));
    assert_eq!(success(&result, 3), Some("2"));
    assert_eq!(success(&result, 4), None);
    assert_eq!(success(&result, 5), Some("10"));
    assert_eq!(
        serde_json::from_str::<Value>(result.entity_state.as_deref().unwrap())?,
        json!({"value":10})
    );
    Ok(())
}

fn parameters(window: Option<prost_types::Duration>) -> OrchestratorEntityParameters {
    OrchestratorEntityParameters {
        entity_message_reorder_window: window,
    }
}
#[test]
fn unsupported_windows_request_delayed_redelivery() -> Result<()> {
    assert!(!entity_support(None)?);
    assert!(entity_support(Some(&parameters(Some(Default::default()))))?);
    for window in [
        None,
        Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        }),
        Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        Some(prost_types::Duration {
            seconds: 1,
            nanos: -1,
        }),
    ] {
        let error = entity_support(Some(&parameters(window))).unwrap_err();
        assert_eq!(error.work_item_abandon_delay(), Duration::from_secs(1));
    }
    Ok(())
}
struct Orchestrator {
    operation: &'static str,
    locks: std::cell::RefCell<EntityLocks>,
}
impl Workflow for Orchestrator {
    const NAME: &'static str = "owner";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let target = EntityId::new("counter", "key")?;
        let input: Option<&Value> = None;
        match self.operation {
            "call" => return ctx.call_entity(&target, "get", input),
            "lock" => {
                let mut next = 0;
                self.locks.borrow_mut().acquire(
                    &[target],
                    ctx.current_utc_datetime()?,
                    &mut next,
                )?;
            }
            _ => ctx.go_signal_entity(&self.locks.borrow(), &target, "add", input)?,
        }
        Ok(Value::Null)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}
fn replay(operation: &'static str, enabled: bool) -> Result<OrchestratorResponse> {
    let event = |kind| HistoryEvent {
        event_id: -1,
        timestamp: Some(Default::default()),
        event_type: Some(kind),
    };
    let request = OrchestratorRequest {
        instance_id: "instance".into(),
        entity_parameters: enabled.then(|| parameters(Some(Default::default()))),
        new_events: vec![
            event(Event::OrchestratorStarted(Default::default())),
            event(Event::ExecutionStarted(ExecutionStartedEvent {
                name: "owner".into(),
                ..Default::default()
            })),
        ],
        ..Default::default()
    };
    let flow = Orchestrator {
        operation,
        locks: std::cell::RefCell::new(EntityLocks::new(&request)?),
    };
    go_entity_turn(&flow, request)
}
#[test]
fn absent_capability_rejects_every_entity_operation_before_send() -> Result<()> {
    for operation in ["call", "signal", "lock"] {
        let response = replay(operation, false)?;
        assert_eq!(response.actions.len(), 1);
        let Some(Action::CompleteOrchestration(end)) =
            &response.actions[0].orchestrator_action_type
        else {
            panic!("unexpected entity action")
        };
        assert!(end.failure_details.is_some());
    }
    Ok(())
}
#[test]
fn zero_window_allows_a_signal_and_typed_nil_payloads_stay_absent() -> Result<()> {
    use durabletask::wire::send_entity_message_action::EntityMessageType as Message;
    let response = replay("signal", true)?;
    assert_eq!(response.actions.len(), 2);
    let Some(Action::SendEntityMessage(send)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("missing signal")
    };
    let Some(Message::EntityOperationSignaled(signal)) = &send.entity_message_type else {
        panic!("wrong message")
    };
    assert_eq!(signal.target_instance_id.as_deref(), Some("@counter@key"));
    assert_eq!(signal.operation, "add");
    assert!(signal.input.is_none());
    let response = replay("call", true)?;
    assert_eq!(response.actions.len(), 1);
    let Some(Action::SendEntityMessage(send)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("missing call")
    };
    let Some(Message::EntityOperationCalled(call)) = &send.entity_message_type else {
        panic!("wrong message")
    };
    assert!(call.input.is_none());
    let mut registry = EntityRegistry::default();
    registry.register("counter", |ctx| {
        let input: Option<&i32> = None;
        ctx.start_with_input(
            StartNewOrchestrationAction {
                name: "owner".into(),
                ..Default::default()
            },
            input,
        )?;
        Ok(None::<()>)
    })?;
    let started = run(&registry, None, &[("start", None)])?;
    let Some(Effect::StartNewOrchestration(start)) = &started.actions[0].operation_action_type
    else {
        panic!("missing start")
    };
    assert!(start.input.is_none());
    Ok(())
}
