//! Converter-dependent handler discovery and dispatch of recorded Python payloads.
use anyhow::Result;
use durabletask::{
    converter_types::{Converter, FrozenSet, Inbound, Payload, handler},
    entity_dispatch::{EntityDispatcher, EntityRegistry},
    python_codec::{CanonicalSet, to_json},
    wire::{ActivityRequest, EntityBatchRequest, OperationRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    any::TypeId,
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt::Debug,
};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    item: String,
    quantity: i32,
}
impl Payload for Order {}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
struct Money(i32);
impl Payload for Money {
    fn reconstruct(raw: &Value, _: &Converter<'_>) -> Result<Self> {
        Ok(Self(i32::deserialize(&raw["amount"])?))
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Widget(String);
impl Payload for Widget {
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
}

fn request(input: &str) -> ActivityRequest {
    ActivityRequest {
        name: "handle".into(),
        task_id: 1,
        input: Some(input.into()),
        ..Default::default()
    }
}

#[test]
fn handler_signatures_distinguish_records_hooks_and_native_values() -> Result<()> {
    let c = Converter::default();
    assert!(c.can_reconstruct::<Order>());
    assert!(c.can_reconstruct::<Money>());
    assert!(c.can_reconstruct::<Option<Order>>());
    assert!(c.can_reconstruct::<Vec<Order>>());
    assert!(!c.can_reconstruct::<i32>());
    assert!(!c.can_reconstruct::<String>());
    assert!(!c.can_reconstruct::<BTreeMap<String, Value>>());
    assert!(!c.can_reconstruct::<Vec<i32>>());

    let echo = handler(|input: Inbound<Order>| input.typed());
    assert_eq!(echo.input_type(&c), Some(TypeId::of::<Order>()));
    assert_eq!(echo.output_type(&c), Some(TypeId::of::<Order>()));
    let amount = handler(|input: Inbound<i32>| Ok(Money(i32::deserialize(input.raw()?)?)));
    assert_eq!(amount.input_type(&c), None);
    assert_eq!(amount.output_type(&c), Some(TypeId::of::<Money>()));
    let optional = handler(|input: Inbound<Order>| Ok(Some(input.typed()?)));
    assert_eq!(
        optional.output_type(&c),
        Some(TypeId::of::<Option<Order>>())
    );
    let count = handler(|input: Inbound<Order>| Ok(input.typed()?.quantity));
    assert_eq!(count.output_type(&c), None);
    assert_eq!(
        echo.invoke(&c, json!({"item": "book", "quantity": 2}))?
            .item,
        "book"
    );
    Ok(())
}

#[test]
fn converter_overrides_recurse_and_are_rechecked_on_the_same_handler() -> Result<()> {
    let enabled = Cell::new(false);
    let policy = |id| (id == TypeId::of::<Widget>()).then(|| enabled.get());
    let custom = Converter::default().with_policy(&policy);
    let default = Converter::default();
    let echo = handler(|input: Inbound<Widget>| input.typed());
    let widget = Some(TypeId::of::<Widget>());
    assert_eq!(echo.input_type(&custom), None);
    enabled.set(true);
    assert!(custom.can_reconstruct::<Widget>());
    assert!(custom.can_reconstruct::<Vec<Widget>>());
    assert!(custom.can_reconstruct::<Option<Widget>>());
    assert!(!custom.can_reconstruct::<i32>());
    for (c, expected) in [(&custom, widget), (&default, None), (&custom, widget)] {
        assert_eq!(echo.input_type(c), expected);
        assert_eq!(echo.output_type(c), expected);
    }
    assert_eq!(
        echo.execute(&custom, &request(r#""gear""#))?.as_deref(),
        Some(r#""gear""#)
    );
    enabled.set(false);
    assert_eq!(echo.input_type(&custom), None);
    assert_eq!(echo.output_type(&custom), None);
    assert!(echo.execute(&custom, &request(r#""gear""#)).is_err());
    Ok(())
}

#[test]
fn each_lookup_consults_the_converter_except_for_untyped_json() {
    let seen = RefCell::new(Vec::new());
    let record = |id| {
        seen.borrow_mut().push(id);
        None
    };
    let converter = Converter::default().with_policy(&record);
    let echo = handler(|input: Inbound<Order>| input.typed());
    let order = TypeId::of::<Order>();
    for _ in 0..3 {
        assert_eq!(echo.input_type(&converter), Some(order));
    }
    assert_eq!(seen.take(), [order; 3]);
    for _ in 0..3 {
        assert_eq!(echo.output_type(&converter), Some(order));
    }
    assert_eq!(seen.take(), [order; 3]);
    let raw = handler(|input: Inbound<Value>| input.raw());
    assert_eq!(raw.input_type(&converter), None);
    assert_eq!(raw.output_type(&converter), None);
    assert!(seen.take().is_empty());
}

#[test]
fn activities_receive_records_hook_results_and_unmodified_integers() -> Result<()> {
    let c = Converter::default();
    let order = handler(|input: Inbound<Order>| {
        let order = input.typed()?;
        assert_eq!(order.item, "widget");
        Ok(order.quantity)
    });
    let money = handler(|input: Inbound<Money>| Ok(input.typed()?.0));
    let integer = handler(|input: Inbound<i32>| {
        let raw = input.raw()?;
        assert!(raw.is_i64());
        Ok(raw)
    });
    assert_eq!(
        order
            .execute(&c, &request(r#"{"item":"widget","quantity":3}"#))?
            .as_deref(),
        Some("3")
    );
    assert_eq!(
        money.execute(&c, &request(r#"{"amount":50}"#))?.as_deref(),
        Some("50")
    );
    assert_eq!(integer.execute(&c, &request("7"))?.as_deref(), Some("7"));
    Ok(())
}

#[test]
fn failed_coercion_delivers_raw_input_with_a_diagnostic_but_invalid_json_stops_dispatch()
-> Result<()> {
    let messages = RefCell::new(Vec::new());
    let log = |text: &str| messages.borrow_mut().push(text.to_owned());
    let c = Converter::default().with_diagnostics(&log);
    let handle = handler(|input: Inbound<Order>| {
        assert_eq!(input.raw()?, json!({"item":"widget"}));
        Ok("ok".to_owned())
    });
    assert_eq!(
        handle
            .execute(&c, &request(r#"{"item":"widget"}"#))?
            .as_deref(),
        Some(r#""ok""#)
    );
    assert_eq!(
        c.deserialize::<Order>(Some(r#"{"item":"x"}"#))?.raw()?,
        json!({"item":"x"})
    );
    assert!(handle.execute(&c, &request("{")).is_err());
    let messages = messages.take();
    assert_eq!(messages.len(), 2);
    assert!(
        messages
            .iter()
            .all(|line| line.contains("coerce") && line.contains("quantity"))
    );
    Ok(())
}

#[test]
fn function_and_typed_entity_dispatch_restore_the_save_argument() -> Result<()> {
    let mut registry = EntityRegistry::default();
    registry.register("store", |ctx| {
        let order = Converter::default().entity_input::<Order>(ctx)?.typed()?;
        ctx.set_state(&order.item)?;
        Ok(None::<()>)
    })?;
    let mut operations = EntityDispatcher::<String>::default();
    operations.operation("save", |state, ctx| {
        *state = Converter::default()
            .entity_input::<Order>(ctx)?
            .typed()?
            .item;
        Ok(None::<()>)
    })?;
    registry.register_typed("shop", operations)?;
    for entity in ["store", "shop"] {
        let batch = EntityBatchRequest {
            instance_id: format!("@{entity}@k1"),
            operations: vec![OperationRequest {
                operation: "save".into(),
                input: Some(r#"{"item":"book","quantity":2}"#.into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let result = registry.execute(batch, "token".into())?;
        assert_eq!(result.entity_state.as_deref(), Some(r#""book""#));
    }
    Ok(())
}

fn set<T: Ord, const N: usize>(values: [T; N]) -> CanonicalSet<T> {
    CanonicalSet(values.into())
}

fn frozen<T: Ord, const N: usize>(values: [T; N]) -> FrozenSet<T> {
    FrozenSet::from(values)
}

fn options() -> [Converter<'static>; 2] {
    [
        Converter::default().enable_generic_sets(),
        Converter::default().enable_set_coercion(),
    ]
}

fn exercise<T: Payload + Debug + PartialEq>(
    wire: &str,
    expected: &T,
    canonical: &str,
) -> Result<()> {
    let echo = handler(|input: Inbound<T>| {
        let value = input.typed()?;
        assert_eq!(&value, expected);
        Ok(value)
    });
    let raw: Value = serde_json::from_str(wire)?;
    let default = Converter::default();
    assert!(!default.can_reconstruct::<T>());
    assert_eq!(echo.input_type(&default), None);
    assert_eq!(echo.output_type(&default), None);
    assert_eq!(default.deserialize::<T>(Some(wire))?.raw()?, raw);
    for c in options() {
        assert!(c.can_reconstruct::<T>());
        assert_eq!(echo.input_type(&c), Some(TypeId::of::<T>()));
        assert_eq!(echo.output_type(&c), Some(TypeId::of::<T>()));
        assert_eq!(&c.deserialize::<T>(Some(wire))?.typed()?, expected);
        assert_eq!(&c.coerce::<T>(raw.clone()).typed()?, expected);
        assert_eq!(&echo.invoke(&c, raw.clone())?, expected);
        let output = echo.execute(&c, &request(wire))?;
        assert_eq!(output.as_deref(), Some(canonical));
        assert_eq!(&c.deserialize::<T>(output.as_deref())?.typed()?, expected);
    }
    Ok(())
}

#[test]
fn set_discovery_matches_tuple_reconstruction_and_activity_results() -> Result<()> {
    exercise(
        "[[1, 2], [3, 4]]",
        &set([(1, 2), (3, 4)]),
        "[[1, 2], [3, 4]]",
    )?;
    exercise(
        "[[1], [2, 3]]",
        &frozen([Box::<[i32]>::from([1]), Box::from([2, 3])]),
        "[[1], [2, 3]]",
    )?;
    exercise(
        r#"[[1, ["b", "a"]]]"#,
        &set([(1, frozen(["a".to_owned(), "b".to_owned()]))]),
        r#"[[1, ["a", "b"]]]"#,
    )?;
    exercise(
        "[[[1, 2], [3, 4]]]",
        &frozen([frozen([(1, 2), (3, 4)])]),
        "[[[1, 2], [3, 4]]]",
    )?;
    exercise("[[]]", &set([[0_i32; 0]]), "[[]]")?;
    exercise(
        r#"[[1, null], [2, "x"]]"#,
        &set([(1, None), (2, Some("x".to_owned()))]),
        r#"[[1, null], [2, "x"]]"#,
    )?;
    Ok(())
}

#[test]
fn set_discovery_rejects_mutable_members_at_any_tuple_depth() {
    type Dict = BTreeMap<String, i32>;
    for c in options() {
        assert!(!c.can_reconstruct::<CanonicalSet<(Vec<i32>, i32)>>());
        assert!(!c.can_reconstruct::<CanonicalSet<Box<[Dict]>>>());
        assert!(!c.can_reconstruct::<CanonicalSet<(FrozenSet<Vec<i32>>, i32)>>());
        assert!(!c.can_reconstruct::<FrozenSet<Box<[CanonicalSet<i32>]>>>());
    }
}

#[test]
fn replay_keeps_duplicates_until_the_activity_opts_into_set_mutation() -> Result<()> {
    let c = Converter::default();
    let tags = handler(|input: Inbound<CanonicalSet<String>>| {
        let mut tags = input.typed()?;
        tags.0.insert("processed".into());
        Ok(tags.0.len())
    });
    let wire = r#"["b", "a", "b"]"#;
    assert_eq!(tags.input_type(&c), None);
    assert_eq!(
        to_json(&c.deserialize::<CanonicalSet<String>>(Some(wire))?.raw()?)?,
        wire
    );
    for enabled in options() {
        assert_eq!(
            tags.input_type(&enabled),
            Some(TypeId::of::<CanonicalSet<String>>())
        );
        assert_eq!(
            tags.execute(&enabled, &request(r#"["item1", "item2"]"#))?
                .as_deref(),
            Some("3")
        );
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct PricedOrder {
    quantity: i32,
    unit_price: i32,
    total: i32,
}
impl Payload for PricedOrder {
    fn reconstruct(raw: &Value, _: &Converter<'_>) -> Result<Self> {
        let mut order = Self::deserialize(raw)?;
        order.total = order
            .quantity
            .checked_mul(order.unit_price)
            .ok_or_else(|| anyhow::anyhow!("total overflow"))?;
        Ok(order)
    }
}

#[test]
fn primitive_and_record_set_support_is_opt_in_and_excludes_lists_and_maps() {
    let c = Converter::default();
    assert!(!c.can_reconstruct::<CanonicalSet<PricedOrder>>());
    assert!(!c.can_reconstruct::<FrozenSet<PricedOrder>>());
    assert!(!c.can_reconstruct::<CanonicalSet<i32>>());
    assert!(!c.can_reconstruct::<CanonicalSet<String>>());
    let c = c.enable_generic_sets();
    assert!(c.can_reconstruct::<CanonicalSet<PricedOrder>>());
    assert!(c.can_reconstruct::<FrozenSet<PricedOrder>>());
    assert!(c.can_reconstruct::<CanonicalSet<i32>>());
    assert!(c.can_reconstruct::<CanonicalSet<String>>());
    assert!(c.can_reconstruct::<FrozenSet<i32>>());
    assert!(!c.can_reconstruct::<CanonicalSet<Vec<String>>>());
    assert!(!c.can_reconstruct::<CanonicalSet<BTreeMap<String, i32>>>());
}

#[test]
fn converter_aware_hooks_receive_the_active_policy_through_record_lists() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Address {
        street: String,
        city: String,
    }
    impl Payload for Address {}
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Located {
        address: Address,
    }
    impl Payload for Located {
        fn reconstruct(raw: &Value, converter: &Converter<'_>) -> Result<Self> {
            Ok(Self {
                address: converter.coerce(raw["address"].clone()).typed()?,
            })
        }
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Catalog {
        widgets: Vec<Located>,
    }
    impl Payload for Catalog {
        fn reconstruct(raw: &Value, converter: &Converter<'_>) -> Result<Self> {
            Ok(Self {
                widgets: converter.coerce(raw["widgets"].clone()).typed()?,
            })
        }
    }
    let seen = Cell::new(0);
    let record = |id| {
        if id == TypeId::of::<Address>() {
            seen.set(seen.get() + 1);
        }
        None
    };
    let c = Converter::default().with_policy(&record);
    let widget = Located {
        address: Address {
            street: "1 Main St".into(),
            city: "Redmond".into(),
        },
    };
    let encoded = to_json(&widget)?;
    assert_eq!(c.deserialize::<Located>(Some(&encoded))?.typed()?, widget);
    assert_eq!(seen.get(), 1);
    let catalog = Catalog {
        widgets: vec![Located {
            address: Address {
                street: "a".into(),
                city: "b".into(),
            },
        }],
    };
    let encoded = to_json(&catalog)?;
    assert_eq!(c.deserialize::<Catalog>(Some(&encoded))?.typed()?, catalog);
    assert_eq!(seen.get(), 2);
    Ok(())
}

#[test]
fn recorded_order_fields_keep_duplicates_under_the_same_schema_until_opt_in() -> Result<()> {
    #[derive(Serialize, Deserialize)]
    struct TaggedOrder {
        item: String,
        tags: Inbound<CanonicalSet<String>>,
        flags: Inbound<FrozenSet<i32>>,
    }
    impl Payload for TaggedOrder {
        fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
            let mut order = Self::deserialize(raw)?;
            order.tags = c.coerce(order.tags.raw()?);
            order.flags = c.coerce(order.flags.raw()?);
            Ok(order)
        }
    }
    let wire = r#"{"item": "laptop", "tags": ["b", "a", "b"], "flags": [1, 2, 1]}"#;
    let recorded = Converter::default()
        .deserialize::<TaggedOrder>(Some(wire))?
        .typed()?;
    assert_eq!(to_json(&recorded)?, wire);
    assert_eq!(recorded.tags.raw()?, json!(["b", "a", "b"]));
    assert_eq!(recorded.flags.raw()?, json!([1, 2, 1]));
    let restored = Converter::default()
        .enable_generic_sets()
        .deserialize::<TaggedOrder>(Some(wire))?
        .typed()?;
    assert_eq!(
        restored.tags.typed()?,
        set(["a".to_owned(), "b".to_owned()])
    );
    assert_eq!(restored.flags.typed()?, frozen([1, 2]));
    Ok(())
}

#[test]
fn variadic_tuple_members_use_the_record_hook_before_freezing_the_result() -> Result<()> {
    type Orders = CanonicalSet<Box<[PricedOrder]>>;
    type ResultSet = FrozenSet<Box<[PricedOrder]>>;
    let handle = handler(|input: Inbound<Orders>| {
        let orders = input.typed()?;
        assert_eq!(
            orders,
            set([Box::<[PricedOrder]>::from([PricedOrder {
                quantity: 3,
                unit_price: 10,
                total: 30
            }])])
        );
        Ok(FrozenSet::from(orders))
    });
    let default = Converter::default();
    assert_eq!(handle.input_type(&default), None);
    assert_eq!(handle.output_type(&default), None);
    let request = request(r#"[[{"quantity": 3, "unit_price": 10, "total": 999}]]"#);
    for c in options() {
        assert_eq!(handle.input_type(&c), Some(TypeId::of::<Orders>()));
        assert_eq!(handle.output_type(&c), Some(TypeId::of::<ResultSet>()));
        let output = handle.execute(&c, &request)?;
        assert_eq!(
            output.as_deref(),
            Some(r#"[[{"quantity": 3, "total": 30, "unit_price": 10}]]"#)
        );
        let restored = c.deserialize::<ResultSet>(output.as_deref())?.typed()?;
        assert_eq!(restored.iter().next().unwrap()[0].total, 30);
    }
    Ok(())
}
