//! Typed restoration of durable Python records and historical payloads.
use anyhow::{Result, ensure};
use durabletask::{
    converter_types::{Converter, Payload},
    entity_dispatch::EntityRegistry,
    python_codec::{DataConverter, Decoded, to_json},
    typed_conversion::{Fields, Initializer, Parameter, RecordCodec, read_state, write_state},
    wire::{EntityBatchRequest, OperationRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cell::Cell;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Counter {
    name: String,
    counter: i32,
}

fn counter(fields: Fields<'_>) -> Result<Counter> {
    Ok(Counter {
        name: fields.read("name")?,
        counter: fields.optional("counter")?.unwrap_or_default(),
    })
}

#[test]
fn persisted_counter_survives_keyword_binding_and_entity_checkpoints() -> Result<()> {
    let wire = r#"{"name": "persisted", "counter": 42}"#;
    for parameter in [
        Parameter::Named("counter"),
        Parameter::KeywordOnly("counter"),
        Parameter::Keywords,
    ] {
        let init = Initializer::new(move || {
            Some(vec![
                Parameter::Named("self"),
                Parameter::Named("name"),
                parameter,
            ])
        });
        let codec = RecordCodec::new(&init, &["name"], &["counter"], counter);
        let original = Counter {
            name: "persisted".into(),
            counter: 42,
        };
        assert_eq!(codec.serialize(Some(&original))?.as_deref(), Some(wire));
        assert_eq!(codec.deserialize(Some(wire))?.into_typed()?, Some(original));
        let mut registry = EntityRegistry::default();
        registry.register("counter", move |ctx| {
            let codec = RecordCodec::new(&init, &["name"], &["counter"], counter);
            let restored = read_state(ctx, &codec)?.unwrap();
            ensure!(restored.counter == 42, "lost persisted counter");
            write_state(ctx, &codec, &restored)?;
            Ok(Some(restored.counter))
        })?;
        let result = registry.execute(
            EntityBatchRequest {
                instance_id: "@counter@one".into(),
                entity_state: Some(r#"{"name":"persisted","counter":42}"#.into()),
                operations: vec![OperationRequest {
                    operation: "save".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            "ack".into(),
        )?;
        assert_eq!(result.entity_state.as_deref(), Some(wire));
        let malformed = r#"{"name":"persisted","counter":"bad"}"#;
        let rejected = registry.execute(
            EntityBatchRequest {
                instance_id: "@counter@one".into(),
                entity_state: Some(malformed.into()),
                operations: vec![OperationRequest {
                    operation: "save".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            "ack".into(),
        )?;
        assert_eq!(rejected.entity_state.as_deref(), Some(malformed));
        assert!(matches!(
            &rejected.results[0].result_type,
            Some(durabletask::wire::operation_result::ResultType::Failure(_))
        ));
    }
    Ok(())
}

#[test]
fn positional_parameters_and_bound_receivers_are_not_keyword_fields() -> Result<()> {
    for (parameters, default) in [
        (
            vec![
                Parameter::PositionalOnly("self"),
                Parameter::PositionalOnly("counter"),
            ],
            0,
        ),
        (vec![Parameter::Named("counter")], 7),
    ] {
        let init = Initializer::new(move || Some(parameters.clone()));
        let codec = RecordCodec::new(&init, &[], &["counter"], |fields: Fields<'_>| {
            Ok(fields.optional::<i32>("counter")?.unwrap_or(default))
        });
        assert_eq!(
            codec.coerce(json!({"counter":42}))?.into_typed()?,
            Some(default)
        );
    }
    let init =
        Initializer::new(|| Some(vec![Parameter::PositionalOnly("self"), Parameter::Keywords]));
    #[derive(Debug, PartialEq, Serialize)]
    struct PositionalReceiver {
        #[serde(rename = "self")]
        value: i32,
    }
    let codec = RecordCodec::new(&init, &[], &["self"], |fields: Fields<'_>| {
        Ok(PositionalReceiver {
            value: fields.read("self")?,
        })
    });
    let original = PositionalReceiver { value: 42 };
    let encoded = codec.serialize(Some(&original))?;
    assert_eq!(encoded.as_deref(), Some(r#"{"self": 42}"#));
    assert_eq!(
        codec.deserialize(encoded.as_deref())?.into_typed()?,
        Some(original)
    );
    Ok(())
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    item: String,
    quantity: i32,
}
impl Payload for Order {}

#[test]
fn nested_custom_arguments_reconstruct_once_and_retain_the_raw_record_on_failure() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize)]
    struct Shipment {
        order: Order,
    }
    for parameter in [Parameter::KeywordOnly("order"), Parameter::Keywords] {
        let init = Initializer::new(move || Some(vec![Parameter::Named("self"), parameter]));
        let calls = Cell::new(0);
        let codec = RecordCodec::new(&init, &[], &["order"], |fields: Fields<'_>| {
            calls.set(calls.get() + 1);
            ensure!(!fields.contains("secret"), "unexpected argument");
            Ok(Shipment {
                order: fields.typed("order")?,
            })
        });
        let result = codec
            .deserialize(Some(
                r#"{"order":{"item":"book","quantity":42},"secret":true}"#,
            ))?
            .into_typed()?
            .unwrap();
        assert_eq!(
            result.order,
            Order {
                item: "book".into(),
                quantity: 42
            }
        );
        let malformed = json!({"order":{"item":"book"},"secret":true});
        let bad = codec.coerce(malformed.clone())?;
        assert!(matches!(bad,Decoded::Raw{value,..} if value==malformed));
        assert_eq!(calls.get(), 2);
    }
    Ok(())
}

#[test]
fn initializer_shape_is_lazy_and_shared_across_record_factories() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let inspections = AtomicUsize::new(0);
    let init = Initializer::new(|| {
        inspections.fetch_add(1, Ordering::Relaxed);
        Some(vec![Parameter::Named("self"), Parameter::Named("counter")])
    });
    let ordinary = RecordCodec::new(&init, &["item", "quantity"], &[], |fields: Fields<'_>| {
        Ok(Order {
            item: fields.read("item")?,
            quantity: fields.read("quantity")?,
        })
    });
    assert_eq!(
        ordinary
            .coerce(json!({"item":"book","quantity":42}))?
            .into_typed()?,
        Some(Order {
            item: "book".into(),
            quantity: 42
        })
    );
    assert_eq!(inspections.load(Ordering::Relaxed), 0);
    let first = RecordCodec::new(&init, &[], &["counter"], |fields: Fields<'_>| {
        fields.read::<i32>("counter")
    });
    let second = RecordCodec::new(&init, &[], &["counter"], |fields: Fields<'_>| {
        Ok((fields.read::<i32>("counter")?,))
    });
    let raw = json!({"counter":42});
    assert_eq!(first.coerce(raw.clone())?.into_typed()?, Some(42));
    assert_eq!(second.coerce(raw.clone())?.into_typed()?, Some((42,)));
    assert_eq!(first.coerce(raw)?.into_typed()?, Some(42));
    assert_eq!(inspections.load(Ordering::Relaxed), 1);
    let factory = Initializer::new(|| Some(vec![Parameter::Named("counter")])).without_receiver();
    let codec = RecordCodec::new(&factory, &[], &["counter"], |fields: Fields<'_>| {
        fields.read::<i32>("counter")
    });
    assert_eq!(codec.coerce(json!({"counter":42}))?.into_typed()?, Some(42));
    let unknown = Initializer::new(|| None);
    let legacy = RecordCodec::new(&unknown, &[], &["counter"], |fields: Fields<'_>| {
        fields.read::<i32>("counter")
    });
    assert_eq!(
        legacy.coerce(json!({"counter":42}))?.into_typed()?,
        Some(42)
    );
    Ok(())
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Money {
    cents: i32,
}
impl Payload for Money {}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Ledger {
    owner: String,
    balance: Money,
}
impl Payload for Ledger {
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        Ok(Self {
            owner: String::deserialize(&raw["owner"])?,
            balance: c.coerce(raw["balance"].clone()).typed()?,
        })
    }
}

#[test]
fn ledger_and_account_list_reuse_the_supplied_balance_converter() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize)]
    struct Account {
        ledgers: Vec<Ledger>,
    }
    let seen = Cell::new(0);
    let policy = |id| {
        if id == std::any::TypeId::of::<Money>() {
            seen.set(seen.get() + 1);
        }
        None
    };
    let c = Converter::default().with_policy(&policy);
    let ledger = |cents| Ledger {
        owner: "ada".into(),
        balance: Money { cents },
    };
    let one = ledger(999);
    assert_eq!(
        c.deserialize::<Ledger>(Some(&to_json(&one)?))?.typed()?,
        one
    );
    assert_eq!(seen.get(), 1);
    let init = Initializer::new(|| None);
    let codec = RecordCodec::new(&init, &["ledgers"], &[], |fields: Fields<'_>| {
        Ok(Account {
            ledgers: fields.typed("ledgers")?,
        })
    })
    .with_converter(c);
    let account = Account {
        ledgers: vec![ledger(1)],
    };
    let wire = codec.serialize(Some(&account))?;
    assert_eq!(
        wire.as_deref(),
        Some(r#"{"ledgers": [{"owner": "ada", "balance": {"cents": 1}}]}"#)
    );
    assert_eq!(
        codec.deserialize(wire.as_deref())?.into_typed()?,
        Some(account)
    );
    assert_eq!(seen.get(), 2);
    Ok(())
}

use durabletask::{
    typed_conversion::{HistoryValue as H, legacy_start, legacy_state},
    wire::{
        ExecutionStartedEvent, HistoryEvent, HistoryStateEvent, OrchestrationInstance,
        ParentInstanceInfo, TaskFailureDetails, TraceContext, history_event::EventType as Event,
    },
};
use prost_types::Timestamp;

fn timestamp() -> Timestamp {
    Timestamp::date_time_nanos(2025, 1, 2, 3, 4, 5, 678_901_000).unwrap()
}

fn naive() -> chrono::NaiveDateTime {
    chrono::NaiveDate::from_ymd_opt(2024, 12, 31)
        .unwrap()
        .and_hms_opt(23, 59, 58)
        .unwrap()
}

fn history(kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        timestamp: Some(timestamp()),
        event_type: Some(kind),
    }
}

#[test]
#[expect(deprecated, reason = "legacy Python records include the span ID")]
fn legacy_start_keeps_a_naive_schedule_and_ordered_nested_records() -> Result<()> {
    let mut event = history(Event::ExecutionStarted(ExecutionStartedEvent {
        name: "MyOrch".into(),
        version: Some("1.0".into()),
        input: Some(r#""hello""#.into()),
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "inst".into(),
            execution_id: Some("exec".into()),
        }),
        parent_instance: Some(ParentInstanceInfo {
            task_scheduled_id: 7,
            name: Some("ParentOrch".into()),
            version: Some("2.0".into()),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "parent-instance".into(),
                execution_id: Some("parent-execution".into()),
            }),
        }),
        parent_trace_context: Some(TraceContext {
            trace_parent: "00-trace-span-01".into(),
            span_id: "span-id".into(),
            trace_state: Some("state=1".into()),
        }),
        orchestration_span_id: Some("orch-span".into()),
        tags: [("k2".into(), "v2".into()), ("k".into(), "v".into())].into(),
        ..Default::default()
    }));
    let expected = concat!(
        r#"{"event_id":-1,"timestamp":"2025-01-02T03:04:05.678901+00:00","name":"MyOrch","version":"1.0","input":"\"hello\"","#,
        r#""orchestration_instance":{"instance_id":"inst","execution_id":"exec"},"#,
        r#""parent_instance":{"task_scheduled_id":7,"name":"ParentOrch","version":"2.0","orchestration_instance":{"instance_id":"parent-instance","execution_id":"parent-execution"}},"#,
        r#""scheduled_start_timestamp":"2024-12-31T23:59:58","parent_trace_context":{"trace_parent":"00-trace-span-01","span_id":"span-id","trace_state":"state=1"},"#,
        r#""orchestration_span_id":"orch-span","tags":{"k":"v","k2":"v2"}}"#
    );
    {
        let projection = legacy_start(&event, naive())?;
        assert_eq!(serde_json::to_string(&projection)?, expected);
        let dict = serde_json::to_value(&projection)?;
        assert_eq!(dict, serde_json::from_str::<Value>(expected)?);
        serde_json::to_vec(&dict)?;
    }
    if let Some(Event::ExecutionStarted(start)) = &mut event.event_type {
        start.scheduled_start_timestamp = Some(timestamp());
    }
    assert!(legacy_start(&event, naive()).is_err());
    assert_eq!(
        event.to_dict()?["scheduled_start_timestamp"],
        "2025-01-02T03:04:05.678901+00:00"
    );
    Ok(())
}

fn sample_failure(message: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_message: message.into(),
        error_type: "RuntimeError".into(),
        stack_trace: Some("Traceback...".into()),
        ..Default::default()
    }
}
fn sample_state<'a>(
    nested: &'a TaskFailureDetails,
    listed: &'a TaskFailureDetails,
) -> Vec<(&'a str, H<'a>)> {
    vec![
        ("instanceId", H::Json(json!("abc"))),
        (
            "orchestrationStatus",
            H::Json(json!("ORCHESTRATION_STATUS_RUNNING")),
        ),
        ("createdTimestamp", H::Utc(timestamp())),
        ("retryCount", H::Json(json!(3))),
        ("completed", H::Json(json!(false))),
        ("progress", H::Json(json!(0.75))),
        ("output", H::Json(Value::Null)),
        ("tags", H::Json(json!({"a":"1","b":"2"}))),
        (
            "nested",
            H::Object(vec![
                (
                    "level2",
                    H::Object(vec![(
                        "level3",
                        H::List(vec![
                            H::Json(json!("x")),
                            H::Json(json!("y")),
                            H::Object(vec![("level4", H::Utc(timestamp()))]),
                        ]),
                    )]),
                ),
                ("failure", H::Failure(nested)),
            ]),
        ),
        (
            "history",
            H::List(vec![
                H::Object(vec![
                    ("eventId", H::Json(json!(1))),
                    ("timestamp", H::Utc(timestamp())),
                ]),
                H::Object(vec![
                    ("eventId", H::Json(json!(2))),
                    ("timestamp", H::Naive(naive())),
                ]),
                H::List(vec![
                    H::Failure(listed),
                    H::Utc(timestamp()),
                    H::Json(Value::Null),
                    H::Json(json!(true)),
                    H::Json(json!(1.5)),
                ]),
            ]),
        ),
    ]
}

#[test]
fn deep_history_state_rebuilds_independent_ordered_objects_lists_times_and_failures() -> Result<()>
{
    let event = history(Event::HistoryState(HistoryStateEvent::default()));
    let nested = sample_failure("nested failure");
    let listed = sample_failure("in a list");
    let state = sample_state(&nested, &listed);
    let expected = concat!(
        r#"{"event_id":-1,"timestamp":"2025-01-02T03:04:05.678901+00:00","orchestration_state":{"instanceId":"abc","orchestrationStatus":"ORCHESTRATION_STATUS_RUNNING","#,
        r#""createdTimestamp":"2025-01-02T03:04:05.678901+00:00","retryCount":3,"completed":false,"progress":0.75,"output":null,"tags":{"a":"1","b":"2"},"#,
        r#""nested":{"level2":{"level3":["x","y",{"level4":"2025-01-02T03:04:05.678901+00:00"}]},"failure":{"message":"nested failure","error_type":"RuntimeError","stack_trace":"Traceback...","inner_failure":null,"properties":null}},"#,
        r#""history":[{"eventId":1,"timestamp":"2025-01-02T03:04:05.678901+00:00"},{"eventId":2,"timestamp":"2024-12-31T23:59:58"},"#,
        r#"[{"message":"in a list","error_type":"RuntimeError","stack_trace":"Traceback...","inner_failure":null,"properties":null},"2025-01-02T03:04:05.678901+00:00",null,true,1.5]]}}"#
    );
    let projection = legacy_state(&event, &state)?;
    let mut dict = serde_json::to_value(&projection)?;
    assert_eq!(dict, serde_json::from_str::<Value>(expected)?);
    serde_json::to_vec(&dict)?;
    dict["orchestration_state"]["tags"]["a"] = json!("changed");
    dict["orchestration_state"]["history"][2][0]["message"] = json!("changed");
    assert_eq!(serde_json::to_string(&projection)?, expected);
    assert_eq!(listed.error_message, "in a list");
    assert!(
        serde_json::to_string(&H::Object(vec![
            ("a", H::Json(json!(1))),
            ("a", H::Json(json!(2)))
        ]))
        .is_err()
    );
    Ok(())
}

use durabletask::{converter_types::Inbound, typed_conversion::TypeCatalog, wire::ActivityRequest};
use std::any::TypeId;

#[test]
fn registered_forward_names_resolve_on_both_activity_boundaries() -> Result<()> {
    let mut types = TypeCatalog::default();
    let converter = Converter::default();
    {
        let activity = types.activity("Order", "Order", |input: Order| {
            Ok(Order {
                quantity: input.quantity + 1,
                ..input
            })
        });
        assert_eq!(activity.input_type(&converter), None);
        assert_eq!(activity.output_type(&converter), None);
    }
    types.register::<Order>("Order")?;
    assert!(types.register::<Money>("Order").is_err());
    let activity = types.activity("Order", "Order", |input: Order| {
        Ok(Order {
            quantity: input.quantity + 1,
            ..input
        })
    });
    assert_eq!(activity.input_type(&converter), Some(TypeId::of::<Order>()));
    assert_eq!(
        activity.output_type(&converter),
        Some(TypeId::of::<Order>())
    );
    let request = ActivityRequest {
        name: "increment".into(),
        input: Some(r#"{"item":"book","quantity":42}"#.into()),
        ..Default::default()
    };
    assert_eq!(
        activity.execute(&converter, &request)?.as_deref(),
        Some(r#"{"item": "book", "quantity": 43}"#)
    );
    let deny = |_| Some(false);
    let declined = Converter::default().with_policy(&deny);
    assert_eq!(activity.input_type(&declined), None);
    assert_eq!(activity.output_type(&declined), None);
    assert!(activity.execute(&declined, &request).is_err());
    assert_eq!(activity.input_type(&converter), Some(TypeId::of::<Order>()));
    let mismatched = types.activity("Order", "Order", |money: Money| {
        Ok(Money {
            cents: money.cents + 1,
        })
    });
    assert!(mismatched.execute(&converter, &request).is_err());
    Ok(())
}

#[test]
fn unresolved_and_multi_member_fields_preserve_raw_json_inside_typed_records() -> Result<()> {
    #[derive(Debug, Serialize, Deserialize)]
    struct A {
        a: i32,
    }
    impl Payload for A {}
    #[derive(Debug, Serialize, Deserialize)]
    struct B {
        b: i32,
    }
    impl Payload for B {}
    #[derive(Serialize)]
    struct Container {
        value: Inbound<A>,
    }
    let mut types = TypeCatalog::default();
    types.register::<A>("A")?;
    types.register::<B>("B")?;
    let init = Initializer::new(|| None);
    let hints = ["DoesNotExist"];
    {
        let codec = RecordCodec::new(&init, &["value"], &[], |fields: Fields<'_>| {
            Ok(Container {
                value: fields.hinted("value", &types, &hints)?,
            })
        });
        let obj = codec
            .deserialize(Some(r#"{"value":{"street":"a","city":"b"}}"#))?
            .into_typed()?
            .unwrap();
        assert_eq!(obj.value.raw()?, json!({"street":"a","city":"b"}));
    }
    let hints = ["A", "B"];
    let codec = RecordCodec::new(&init, &["value"], &[], |fields: Fields<'_>| {
        Ok(Container {
            value: fields.hinted("value", &types, &hints)?,
        })
    });
    let encoded = codec.serialize(Some(&Container {
        value: Inbound::Typed(A { a: 1 }),
    }))?;
    let restored = codec
        .deserialize(encoded.as_deref())?
        .into_typed()?
        .unwrap();
    assert_eq!(restored.value.raw()?, json!({"a":1}));
    let concrete = RecordCodec::new(&init, &["value"], &[], |fields: Fields<'_>| {
        Ok(Container {
            value: fields.hinted("value", &types, &["A"])?,
        })
    });
    assert_eq!(
        concrete
            .deserialize(encoded.as_deref())?
            .into_typed()?
            .unwrap()
            .value
            .typed()?
            .a,
        1
    );
    Ok(())
}

#[test]
fn dynamic_encoding_requires_registration_before_sending_an_opaque_payload() -> Result<()> {
    struct Plain {
        _a: i32,
    }
    let mut types = TypeCatalog::default();
    let plain = Plain { _a: 1 };
    assert_eq!(types.encode(&json!({"key":[1,2]}))?, r#"{"key": [1, 2]}"#);
    assert!(
        types
            .encode(&plain)
            .unwrap_err()
            .to_string()
            .contains("Plain")
    );
    assert!(
        types
            .encode(&naive())
            .unwrap_err()
            .to_string()
            .contains("NaiveDateTime")
    );
    assert!(
        types
            .encode(b"bytes")
            .unwrap_err()
            .to_string()
            .contains("[u8; 5]")
    );

    types.register::<Order>("Order")?;
    let order = Order {
        item: "widget".into(),
        quantity: 3,
    };
    assert_eq!(
        types.encode(&order)?,
        r#"{"item": "widget", "quantity": 3}"#
    );
    Ok(())
}

use durabletask::{
    Context, Workflow,
    converter_types::FrozenSet,
    dispatch_recovery::Exception,
    python_codec::CanonicalSet,
    typed_conversion::replay_typed,
    wire::{
        OrchestrationStatus, OrchestratorRequest, OrchestratorStartedEvent, ScheduleTaskAction,
        TaskCompletedEvent, TaskFailedEvent, TaskScheduledEvent,
        orchestrator_action::OrchestratorActionType as Action,
    },
};

#[derive(Serialize, Deserialize)]
struct CountResult {
    tags: Vec<String>,
    flags: Vec<i32>,
}

struct Count;

impl Workflow for Count {
    const NAME: &'static str = "count";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["count-3"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let init = Initializer::new(|| None);
        let codec = RecordCodec::new(&init, &["tags", "flags"], &[], |fields: Fields<'_>| {
            let converter = Converter::default();
            let tags = converter
                .coerce::<CanonicalSet<String>>(fields.read("tags")?)
                .raw()?;
            let flags = converter
                .coerce::<FrozenSet<i32>>(fields.read("flags")?)
                .raw()?;
            Ok(CountResult {
                tags: serde_json::from_value(tags)?,
                flags: serde_json::from_value(flags)?,
            })
        });
        let recorded = codec.coerce(input)?.into_typed()?.unwrap();
        let action = Action::ScheduleTask(ScheduleTaskAction {
            name: format!("count-{}", recorded.tags.len()),
            ..Default::default()
        });
        if let Err(error) = ctx.python_call::<Value>(action, None, None, None) {
            let Some(details) = Context::python_task_failure(&error) else {
                return Err(error);
            };
            assert_eq!(details.error_type, "builtins.ValueError");
            let bases = &[("builtins.Exception", "builtins.ValueError")];
            assert!(details.is_python_exception("builtins.ValueError", bases));
            assert!(details.is_python_exception("builtins.Exception", bases));
            assert!(!details.is_python_exception("builtins.KeyError", bases));
            assert_eq!(details.stack_trace.as_deref(), Some(FRAMES));
            return Err(error);
        }
        Ok(serde_json::to_value(recorded)?)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        anyhow::bail!("committed activity must not run again")
    }
}

fn turn(outcome: Event) -> OrchestratorRequest {
    let mut scheduled = history(Event::TaskScheduled(TaskScheduledEvent {
        name: "count-3".into(),
        ..Default::default()
    }));
    scheduled.event_id = 1;
    OrchestratorRequest {
        instance_id: "legacy-sets".into(),
        past_events: vec![
            history(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
            history(Event::ExecutionStarted(ExecutionStartedEvent {
                name: "count".into(),
                input: Some(
                    r#"{"item": "laptop", "tags": ["b", "a", "b"], "flags": [1, 2, 1]}"#.into(),
                ),
                ..Default::default()
            })),
            scheduled,
        ],
        new_events: vec![history(outcome)],
        ..Default::default()
    }
}

#[test]
fn default_replay_keeps_duplicate_arrays_and_emits_the_declared_result_order() -> Result<()> {
    let req = turn(Event::TaskCompleted(TaskCompletedEvent {
        task_scheduled_id: 1,
        result: Some("null".into()),
    }));
    let response = replay_typed::<CountResult>(&Count, req.clone())?;
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        anyhow::bail!("expected completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert_eq!(
        end.result.as_deref(),
        Some(r#"{"tags": ["b", "a", "b"], "flags": [1, 2, 1]}"#)
    );
    #[derive(Serialize, Deserialize)]
    struct Incomplete {
        tags: Vec<String>,
    }
    assert!(replay_typed::<Incomplete>(&Count, req).is_err());
    Ok(())
}

const FRAMES: &str =
    "  File \"orders.py\", line 7, in count\n    raise ValueError(\"ordinary failure\")\n";

#[test]
fn failed_activity_preserves_host_frames_and_python_exception_ancestry() -> Result<()> {
    let failure = Exception::ordinary("builtins.ValueError", "ordinary failure", FRAMES)
        .details_with(|_| Ok(Value::Null));
    assert_eq!(failure.error_message, "ordinary failure");
    assert_eq!(failure.stack_trace.as_deref(), Some(FRAMES));
    let req = turn(Event::TaskFailed(TaskFailedEvent {
        task_scheduled_id: 1,
        failure_details: Some(failure),
    }));
    let response = replay_typed::<CountResult>(&Count, req)?;
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        anyhow::bail!("expected failure")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    let details = end.failure_details.as_ref().unwrap();
    assert_eq!(details.error_type, "durabletask.task.TaskFailedError");
    assert_eq!(
        details.inner_failure.as_ref().unwrap().error_message,
        "ordinary failure"
    );
    Ok(())
}

use durabletask::{
    codec_formats::{Name, Node, encode_graph},
    python_codec::canonical_set_with_keys,
    python_runtime::{Activities, Worker},
    wire::ActivityResponse,
    worker_options::Registry,
};
use prost::Message;

#[test]
fn normalized_set_keys_are_encoded_once_and_never_reparsed() -> Result<()> {
    #[derive(Serialize)]
    #[serde(transparent)]
    struct Item<'a>(&'a str);
    let mut keys = Vec::new();
    let values = canonical_set_with_keys([Item("b"), Item("a")], |value| {
        keys.push(value.clone());
        to_json(value)
    })?;
    assert_eq!(keys, [json!("b"), json!("a")]);
    assert_eq!(to_json(&values)?, r#"["a", "b"]"#);

    let large = "x".repeat(100_000);
    let reject = |_: &Value| -> Result<String> { anyhow::bail!("singleton sort key") };
    let inner = canonical_set_with_keys([Item(&large)], reject)?;
    let outer = canonical_set_with_keys([inner], reject)?;
    assert_eq!(to_json(&outer)?, format!(r#"[["{large}"]]"#));
    // Keys are opaque. Only normalized values may enter the output.
    let opaque = canonical_set_with_keys([Item("b"), Item("a")], |value| {
        Ok(value.as_str().unwrap().to_owned())
    })?;
    assert_eq!(opaque, values);
    Ok(())
}

#[test]
fn native_tuple_wins_over_hook_while_custom_frozen_set_overrides_sorting() -> Result<()> {
    let nodes = [
        Node::Set(vec![1]),
        Node::Hook(&|| Ok(2)),
        Node::Object(vec![(Name::Text("z"), 3), (Name::Text("a"), 4)]),
        Node::List(vec![5]).with_hook(&|| anyhow::bail!("native tuple hook invoked")),
        Node::Set(vec![6]).with_hook(&|| Ok(7)),
        Node::Hook(&|| Ok(8)),
        Node::Json(json!(1)),
        Node::Json(json!("custom set")),
        Node::Json(json!({"fahrenheit":100.0 * 1.8 + 32.0})),
    ];
    assert_eq!(
        encode_graph(&nodes, 0)?,
        r#"[{"a": "custom set", "z": [{"fahrenheit": 212.0}]}]"#
    );
    Ok(())
}

#[tokio::test]
async fn worker_provider_attaches_nested_properties_to_activity_failure() -> Result<()> {
    let worker = Worker::default().with_exception_properties_provider(|error| {
        Ok(json!({"message":error.to_string(),"nested":{"enabled":true,"items":[null,1.5]}}))
    });
    let run = worker.start(
        Registry {
            orchestrations: &[],
            activities: &[("fail", "v1")],
            entities: &[],
        },
        None,
    )?;
    let mut activities = Activities::default();
    activities.register("fail", |_, _| {
        Err(Exception::ordinary("builtins.ValueError", "boom", "frame").into())
    })?;
    let request = ActivityRequest {
        name: "fail".into(),
        version: Some("v1".into()),
        task_id: 7,
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "order".into(),
            execution_id: None,
        }),
        ..Default::default()
    };
    let bytes = run
        .dispatch_activity(
            &activities,
            &request,
            "token".into(),
            |_, _| {},
            async |response| Ok(response.encode_to_vec()),
        )
        .await?;
    let response = ActivityResponse::decode(bytes.as_slice())?;
    assert_eq!(response.completion_token, "token");
    let details = response.failure_details.unwrap();
    assert_eq!(details.error_type, "builtins.ValueError");
    assert_eq!(
        details.to_json_properties(),
        Some(json!({"message":"boom","nested":{"enabled":true,"items":[null,1.5]}}))
    );
    Ok(())
}

#[cfg(feature = "python-oracle")]
#[test]
fn grouped_host_frames_and_notes_match_python_and_survive_state() -> Result<()> {
    use durabletask::wire::OrchestrationState;

    #[derive(Deserialize)]
    struct GroupSample {
        outer_frames: String,
        nested_frames: String,
        other_type: String,
        trace: String,
        message: String,
    }

    let groups: [GroupSample; 2] =
        serde_json::from_slice(&std::fs::read("target/parity/typed-groups.json")?)?;
    for (base, sample) in [false, true].into_iter().zip(groups) {
        let nested = Exception::ordinary(
            "builtins.ValueError",
            "nested failure",
            &sample.nested_frames,
        )
        .with_note("nested diagnostic note");
        let other = if base {
            Exception::unexpected(&sample.other_type, "unexpected exit", "")
        } else {
            Exception::ordinary("builtins.RuntimeError", "other failure", "")
        };
        let group = Exception::group(
            "outer group",
            vec![Exception::group("inner group", vec![nested]), other],
        )
        .with_traceback(&sample.outer_frames)
        .with_note("group diagnostic note");
        let details = group.details_with(|_| {
            assert!(!base);
            Ok(Value::Null)
        });
        assert_eq!(
            details.error_type,
            if base {
                "builtins.BaseExceptionGroup"
            } else {
                "builtins.ExceptionGroup"
            }
        );
        assert_eq!(details.error_message, sample.message);
        assert_eq!(details.stack_trace.as_deref(), Some(sample.trace.as_str()));
        let state = OrchestrationState {
            failure_details: Some(details),
            ..Default::default()
        };
        let restored = OrchestrationState::decode(state.encode_to_vec().as_slice())?;
        assert_eq!(
            restored.failure_details.unwrap().stack_trace,
            Some(sample.trace)
        );
    }
    Ok(())
}

#[cfg(feature = "python-oracle")]
#[test]
fn history_helper_matches_python_walker_for_every_exported_event() -> Result<()> {
    use durabletask::typed_conversion::{HistoryRecord, history_to_dict};
    use std::collections::BTreeSet;

    #[derive(Deserialize)]
    struct HistorySample {
        wire: Vec<u8>,
        kind: String,
        naive_start: bool,
        mixed_state: bool,
        expected: Value,
    }

    #[derive(Deserialize)]
    struct Corpus {
        declared: BTreeSet<String>,
        samples: Vec<HistorySample>,
    }

    let corpus: Corpus =
        serde_json::from_slice(&std::fs::read("target/parity/typed-history.json")?)?;
    ensure!(!corpus.declared.is_empty());
    let mut seen = BTreeSet::new();
    let nested = sample_failure("nested failure");
    let listed = sample_failure("in a list");
    let state = sample_state(&nested, &listed);
    for sample in corpus.samples {
        let event = HistoryEvent::decode(sample.wire.as_slice())?;
        let exported = durabletask::export_encoding::event_to_dict(&event)?;
        assert_eq!(exported["event_type"], sample.kind);
        let record = if sample.naive_start {
            HistoryRecord::Scheduled(&event, naive())
        } else if sample.mixed_state {
            HistoryRecord::State(&event, &state)
        } else {
            HistoryRecord::Wire(&event)
        };
        assert_eq!(history_to_dict(record)?, sample.expected, "{}", sample.kind);
        seen.insert(sample.kind);
    }
    assert_eq!(seen, corpus.declared);
    Ok(())
}

#[path = "typed_conversion/orders.rs"]
mod orders;
