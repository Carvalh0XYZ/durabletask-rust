//! Wire fixtures adapted from the pinned Python serialization and discovery tests.
use anyhow::{Result, bail};
use durabletask::{
    codec_formats::{Handlers, Name::*, Namespace, Node::*, encode_graph, restore},
    converter_types::{Converter, FrozenSet, Inbound, Payload, handler},
    python_codec::{
        CanonicalSet, DEFAULT_DATA_CONVERTER as JSON, DataConverter, Decoded, from_json, to_json,
    },
    wire::ActivityRequest,
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use std::{any::TypeId, cell::Cell, collections::BTreeMap};

#[test]
fn circular_paths_fail_but_shared_children_are_encoded_per_occurrence() -> Result<()> {
    let back = || Ok(0);
    for child in [
        List(vec![0]),
        Object(vec![(Text("item"), 0)]),
        Hook(&back),
        Set(vec![0]),
    ] {
        let next = || Ok(1);
        let graph = [Hook(&next), child, Set(vec![0])];
        let error = encode_graph(&graph, 2).unwrap_err();
        assert!(
            error
                .root_cause()
                .to_string()
                .contains("Circular reference")
        );
    }
    for child in [Object(vec![(Text("self"), 0)]), List(vec![0]), Hook(&back)] {
        let graph = [
            Object(vec![(Text("a"), 2), (Text("z"), 1)]),
            child,
            Json(json!(1)),
            Set(vec![0]),
        ];
        assert!(
            encode_graph(&graph, 3)
                .unwrap_err()
                .root_cause()
                .to_string()
                .contains("Circular reference")
        );
    }
    let calls = Cell::new(0);
    let shared = || {
        calls.set(calls.get() + 1);
        Ok(1)
    };
    let graph = [
        Hook(&shared),
        Json(json!({"z":2,"a":1})),
        List(vec![0, 0]),
        Set(vec![2]),
    ];
    assert_eq!(
        encode_graph(&graph, 3)?,
        r#"[[{"a": 1, "z": 2}, {"a": 1, "z": 2}]]"#
    );
    assert_eq!(calls.get(), 2);
    assert!(encode_graph(&graph, 4).is_err());
    Ok(())
}

#[test]
fn canonical_mixed_members_include_python_float_tokens() -> Result<()> {
    let mut values = vec![
        NonFinite(f64::NAN),
        NonFinite(f64::INFINITY),
        NonFinite(f64::NEG_INFINITY),
        Json(json!(2.0)),
        Json(json!(10.0)),
        Set(vec![0, 1, 2, 3, 4]),
    ];
    assert_eq!(
        encode_graph(&values, 5)?,
        "[-Infinity, 10.0, 2.0, Infinity, NaN]"
    );
    values.truncate(3);
    values.extend(json!([null,true,false,-1,1,10,1.0,10.0,"","\"","\\","\n","☃",[],[1],[10],[1,2],[1.0],[{}],[[]],{},{"a":1},{"a":10},{"a":1,"b":[]},{"z":[1,{"b":2,"a":1}],"a":[[],{}]}]).as_array().unwrap().iter().cloned().map(Json));
    let root = values.len();
    values.push(Set((0..root).rev().collect()));
    assert_eq!(
        encode_graph(&values, root)?,
        concat!(
            r#"["", "\"", "\\", "\n", "\u2603", -1, -Infinity, 1, 1.0, 10, 10.0, Infinity, NaN, "#,
            r#"[1, 2], [1.0], [10], [1], [[]], [], [{}], false, null, true, "#,
            r#"{"a": 1, "b": []}, {"a": 10}, {"a": 1}, {"a": [[], {}], "z": [1, {"a": 1, "b": 2}]}, {}]"#
        )
    );
    // RandomState obtains fresh hash keys for each independent collection.
    for _ in 0..5 {
        let unordered = |ids: &[usize]| {
            Set(ids
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .into_iter()
                .collect())
        };
        let graph = [
            Json(json!("alpha")),
            Json(json!("beta")),
            Json(json!("gamma")),
            Set(vec![0]),
            Set(vec![1]),
            Set(vec![2]),
            unordered(&[3, 4, 5]),
            Json(json!("b")),
            Json(json!("a")),
            Json(json!("c")),
            Json(json!("d")),
            unordered(&[7, 8]),
            Set(vec![9]),
            Set(vec![10]),
            unordered(&[11, 12]),
            Set(vec![13]),
            unordered(&[14, 15]),
            Json(json!({"id":"delta","val":4})),
            Json(json!({"id":"alpha","val":1})),
            Json(json!({"id":"charlie","val":3})),
            Json(json!({"id":"bravo","val":2})),
            unordered(&[17, 18, 19, 20]),
            NonFinite(f64::NAN),
            NonFinite(f64::INFINITY),
            NonFinite(f64::NEG_INFINITY),
            Json(json!(2.0)),
            Json(json!(10.0)),
            unordered(&[22, 23, 24, 25, 26]),
            Json(json!(10)),
            Json(json!(1)),
            Object(vec![(Text("z"), 28), (Text("a"), 29)]),
            Object(vec![(Text("a"), 29), (Text("z"), 28)]),
            unordered(&[30, 31]),
            Json(json!("two")),
            Json(json!("ten")),
            Object(vec![(Integer(2), 33), (Integer(10), 34)]),
            Object(vec![(Text("2"), 33), (Text("10"), 34)]),
            unordered(&[35, 36]),
        ];
        for (index, expected) in [
            (6, r#"[["alpha"], ["beta"], ["gamma"]]"#),
            (16, r#"[[["a", "b"], ["c"]], [["d"]]]"#),
            (
                21,
                r#"[{"id": "alpha", "val": 1}, {"id": "bravo", "val": 2}, {"id": "charlie", "val": 3}, {"id": "delta", "val": 4}]"#,
            ),
            (27, "[-Infinity, 10.0, 2.0, Infinity, NaN]"),
            (32, r#"[{"a": 1, "z": 10}, {"a": 1, "z": 10}]"#),
            (
                37,
                r#"[{"10": "ten", "2": "two"}, {"10": "ten", "2": "two"}]"#,
            ),
        ] {
            assert_eq!(encode_graph(&graph, index)?, expected);
        }
    }
    Ok(())
}

#[test]
fn surrogate_names_preserve_unpaired_units_and_collapse_after_sorting() -> Result<()> {
    for (units, escaped) in [
        (&[0xd83d, 0xde00][..], r"\ud83d\ude00"),
        (&[0xd83d], r"\ud83d"),
        (&[0xde00], r"\ude00"),
        (&[0xd83d, 0xd83d, 0xde00], r"\ud83d\ud83d\ude00"),
        (&[0xde00, 0xd83d], r"\ude00\ud83d"),
        (&[0xd83d, 65, 0xde00], r"\ud83dA\ude00"),
    ] {
        let graph = [
            Json(json!(1)),
            Object(vec![(Units(units), 0)]),
            Set(vec![1]),
        ];
        assert_eq!(encode_graph(&graph, 2)?, format!(r#"[{{"{escaped}": 1}}]"#));
    }
    for reverse in [false, true] {
        let mut pairs = vec![(Units(&[0xd83d, 0xde00]), 0), (Text("😀"), 1)];
        if reverse {
            pairs.reverse();
        }
        let graph = [
            Json(json!(1)),
            Json(json!(2)),
            Object(pairs),
            Set(vec![2]),
            Set(vec![3]),
        ];
        assert_eq!(encode_graph(&graph, 3)?, r#"[{"\ud83d\ude00": 2}]"#);
        assert_eq!(encode_graph(&graph, 4)?, r#"[[{"\ud83d\ude00": 2}]]"#);
    }
    Ok(())
}

#[test]
fn ordinary_objects_keep_field_order_and_sets_reject_incomparable_names() -> Result<()> {
    let temperature = || Ok(0);
    let graph = [
        Json(json!({"fahrenheit":212.0})),
        Hook(&temperature),
        Json(json!(1)),
        Json(json!(2)),
        Object(vec![(Text("b"), 3), (Text("a"), 2)]),
        List(vec![1, 4]),
        List(vec![2, 3]),
        Object(vec![(Text("z"), 5), (Text("a"), 6)]),
        Object(vec![(Units(&[0xd83d, 0xde00]), 2), (Text("😀"), 3)]),
        Object(vec![(Text("a"), 2), (Integer(2), 3)]),
        Set(vec![9]),
    ];
    assert_eq!(
        encode_graph(&graph, 7)?,
        r#"{"z": [{"fahrenheit": 212.0}, {"b": 2, "a": 1}], "a": [1, 2]}"#
    );
    assert_eq!(
        encode_graph(&graph, 8)?,
        r#"{"\ud83d\ude00": 1, "\ud83d\ude00": 2}"#
    );
    let err = encode_graph(&graph, 10).unwrap_err();
    assert!(
        err.to_string()
            .contains("Cannot deterministically serialize set")
    );
    assert!(err.root_cause().to_string().contains("incomparable"));
    Ok(())
}

#[test]
fn nested_hooks_run_once_even_for_large_singletons() -> Result<()> {
    let count = Cell::new(0);
    let next = || {
        count.set(count.get() + 1);
        Ok(0)
    };
    let text = "x".repeat(100_000);
    let graph = [
        Json(json!(text)),
        Hook(&next),
        Set(vec![1]),
        Set(vec![2]),
        Json(json!("a")),
        Set(vec![1, 4]),
    ];
    assert_eq!(encode_graph(&graph, 3)?, format!(r#"[["{text}"]]"#));
    assert_eq!(count.get(), 1);
    assert_eq!(encode_graph(&graph, 5)?, format!(r#"["a", "{text}"]"#));
    assert_eq!(count.get(), 2);
    Ok(())
}

#[test]
fn loose_objects_and_typed_inputs_keep_their_contents_and_identity() -> Result<()> {
    let mut fields = Namespace::default();
    fields.insert("a".into(), json!(1));
    fields.insert("b".into(), json!("two"));
    assert_eq!(to_json(&fields)?, r#"{"a": 1, "b": "two"}"#);
    assert_eq!(
        to_json(&Namespace::from([("x".into(), json!(1))]))?,
        r#"{"x": 1}"#
    );
    let old =
        from_json::<Namespace>(r#"{"__durabletask_autoobject__":true,"a":1,"b":2}"#)?.unwrap();
    assert_eq!(
        (old["a"].as_i64(), old["b"].as_i64(), old.len()),
        (Some(1), Some(2), 2)
    );
    let c = Converter::default();
    let raw = json!({"k":"v"});
    let ptr = raw["k"].as_str().unwrap().as_ptr();
    let raw = c.coerce::<Value>(raw).raw()?;
    assert_eq!(raw["k"].as_str().unwrap().as_ptr(), ptr);
    let raw = c.coerce::<()>(raw).raw()?;
    assert_eq!(raw["k"].as_str().unwrap().as_ptr(), ptr);
    let address = Address {
        street: "a".into(),
        city: "b".into(),
    };
    let street = address.street.as_ptr();
    let restored = restore(&c, Inbound::Typed(address)).typed()?;
    assert_eq!(restored.street.as_ptr(), street);
    let decoded =
        restore::<Address>(&c, Inbound::Raw(json!({"street":"road","city":"home"}))).typed()?;
    assert_eq!(decoded.city, "home");
    let missing = Inbound::<Address>::Raw(json!({"street":"a"}));
    assert_eq!(restore(&c, missing).raw()?, json!({"street":"a"}));
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
struct StaticWidget {
    name: String,
}
impl From<String> for StaticWidget {
    fn from(name: String) -> Self {
        Self { name }
    }
}
impl From<StaticWidget> for String {
    fn from(value: StaticWidget) -> Self {
        value.name
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(from = "WidgetFields")]
struct Widget(String, u32);
#[derive(Deserialize, Serialize)]
struct WidgetFields {
    label: String,
    size: u32,
}
impl From<WidgetFields> for Widget {
    fn from(data: WidgetFields) -> Self {
        Self(data.label, data.size)
    }
}
impl Serialize for Widget {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        WidgetFields {
            label: self.0.clone(),
            size: self.1,
        }
        .serialize(s)
    }
}

#[test]
fn string_and_record_hooks_use_the_requested_wire_shape() -> Result<()> {
    let item = StaticWidget {
        name: "gizmo".into(),
    };
    let encoded = to_json(&item)?;
    assert_eq!(encoded, r#""gizmo""#);
    assert_eq!(from_json::<StaticWidget>(&encoded)?, Some(item));
    let widget = Widget("gear".into(), 5);
    let encoded = JSON.serialize(Some(&widget))?;
    assert_eq!(encoded.as_deref(), Some(r#"{"label": "gear", "size": 5}"#));
    let decoded: Decoded<Widget> = JSON.deserialize(encoded.as_deref())?;
    assert_eq!(decoded.into_typed()?, Some(widget));
    let direct: Widget = from_json(r#"{"label":"spare","size":7}"#)?.unwrap();
    assert_eq!(direct, Widget("spare".into(), 7));
    Ok(())
}

#[test]
fn failures_keep_the_source_and_do_not_retry_constructors() -> Result<()> {
    struct NotSerializable;
    impl Serialize for NotSerializable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unsupported member"))
        }
    }
    let error = to_json(&NotSerializable).unwrap_err();
    assert!(error.to_string().contains("NotSerializable"));
    assert_eq!(error.root_cause().to_string(), "unsupported member");
    thread_local! {static ATTEMPTS: Cell<Vec<i64>>=const {Cell::new(Vec::new())};}
    #[derive(Serialize, Deserialize)]
    struct Counter(i64);
    impl Payload for Counter {
        fn reconstruct(raw: &Value, _: &Converter<'_>) -> Result<Self> {
            let mut calls = ATTEMPTS.take();
            calls.push(i64::deserialize(&raw["counter"])?);
            ATTEMPTS.set(calls);
            bail!("failure inside constructor")
        }
    }
    let raw = Converter::default()
        .deserialize::<Counter>(Some(r#"{"counter":42}"#))?
        .raw()?;
    assert_eq!(raw, json!({"counter":42}));
    assert_eq!(ATTEMPTS.take(), [42]);
    Ok(())
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Book {
    items: Vec<Address>,
    legacy_items: Vec<Address>,
    by_name: BTreeMap<String, Address>,
    optional: Option<Address>,
    pair: Box<[Address]>,
    value: Value,
}
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Clone)]
struct Address {
    street: String,
    city: String,
}
impl Payload for Address {}

#[test]
fn typed_containers_leave_unknown_fields_as_parsed_json() -> Result<()> {
    let address = Address {
        street: "a".into(),
        city: "b".into(),
    };
    let input = Book {
        items: vec![address.clone()],
        legacy_items: vec![address.clone()],
        by_name: BTreeMap::from([("home".into(), address.clone())]),
        optional: Some(address.clone()),
        pair: Box::new([address]),
        value: json!({"street":"a","city":"b"}),
    };
    let encoded = to_json(&input)?;
    let decoded = from_json::<Book>(&encoded)?.unwrap();
    assert_eq!(decoded, input);
    assert_eq!(decoded.value["street"], "a");
    Ok(())
}

fn options() -> [Converter<'static>; 2] {
    [
        Converter::default().enable_generic_sets(),
        Converter::default().enable_set_coercion(),
    ]
}

#[test]
fn nested_sets_require_the_active_converter() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Locations {
        items: CanonicalSet<Address>,
        legacy_items: CanonicalSet<Address>,
        frozen_items: FrozenSet<Address>,
        legacy_frozen_items: FrozenSet<Address>,
        nested: BTreeMap<String, Vec<FrozenSet<Box<[Address]>>>>,
        optional: Option<FrozenSet<Address>>,
    }
    impl Payload for Locations {
        fn discover(c: &Converter<'_>) -> bool {
            c.can_reconstruct::<CanonicalSet<Address>>()
                && c.can_reconstruct::<FrozenSet<Box<[Address]>>>()
        }
    }
    let a = Address {
        street: "a".into(),
        city: "b".into(),
    };
    let items = CanonicalSet([a.clone()].into());
    let frozen = FrozenSet::from(items.clone());
    let home: Box<[Address]> = Box::new([a]);
    let expected = Locations {
        items: items.clone(),
        legacy_items: items,
        frozen_items: frozen.clone(),
        legacy_frozen_items: frozen.clone(),
        nested: BTreeMap::from([("home".into(), vec![FrozenSet::from([home])])]),
        optional: Some(frozen),
    };
    let encoded = to_json(&expected)?;
    assert_eq!(
        Converter::default()
            .deserialize::<Locations>(Some(&encoded))?
            .raw()?["items"][0]["city"],
        "b"
    );
    for c in options() {
        let restored = c.deserialize::<Locations>(Some(&encoded))?.typed()?;
        assert_eq!(restored, expected);
        assert_eq!(to_json(&restored)?, encoded);
    }
    Ok(())
}

#[test]
fn recursive_frozen_children_reencode_in_canonical_order() -> Result<()> {
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    struct Tree {
        name: String,
        children: FrozenSet<Tree>,
    }
    impl Payload for Tree {
        fn discover(c: &Converter<'_>) -> bool {
            c.can_reconstruct::<FrozenSet<Tree>>()
        }
    }
    fn tree<const N: usize>(name: &str, children: [Tree; N]) -> Tree {
        Tree {
            name: name.into(),
            children: children.into(),
        }
    }
    let root = tree(
        "root",
        [tree("branch", [tree("leaf", [])]), tree("other", [])],
    );
    let encoded = to_json(&root)?;
    assert!(encoded.find("other").unwrap() < encoded.find("branch").unwrap());
    let restored = Converter::default()
        .enable_set_coercion()
        .deserialize::<Tree>(Some(&encoded))?
        .typed()?;
    assert_eq!(restored, root);
    assert_eq!(to_json(&restored)?, encoded);
    Ok(())
}

fn request(name: &str, input: &str) -> ActivityRequest {
    ActivityRequest {
        name: name.into(),
        input: Some(input.into()),
        ..Default::default()
    }
}

#[test]
fn named_handlers_discover_types_without_hashing_the_callable() -> Result<()> {
    #[derive(PartialEq)]
    struct Configured {
        retries: u32,
    }
    impl Configured {
        fn process(&self, mut order: Order) -> Order {
            order.quantity += self.retries;
            order
        }
    }
    let settings = Configured { retries: 3 };
    let process = handler(move |input: Inbound<Order>| Ok(settings.process(input.typed()?)));
    let default = Converter::default();
    let ty = Some(TypeId::of::<Order>());
    assert_eq!(process.input_type(&default), ty);
    assert_eq!(process.output_type(&default), ty);
    let mut registry = Handlers::default();
    registry.register("process_order", process)?;
    assert_eq!(registry.input_type("process_order", &default), ty);
    assert_eq!(registry.output_type("process_order", &default), ty);
    assert_eq!(registry.output_type("some_activity_name", &default), None);
    assert!(
        registry
            .execute(&default, &request("missing", "{}"))
            .is_err()
    );
    let req = request("process_order", r#"{"item":"book","quantity":4}"#);
    assert_eq!(
        registry.execute(&default, &req)?.as_deref(),
        Some(r#"{"item": "book", "quantity": 7}"#)
    );
    let decline = |_| Some(false);
    let disabled = default.with_policy(&decline);
    assert_eq!(registry.input_type("process_order", &disabled), None);
    assert!(registry.execute(&disabled, &req).is_err());
    assert_eq!(registry.output_type("process_order", &default), ty);
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Order {
    item: String,
    quantity: u32,
}
impl Payload for Order {}

#[test]
fn operation_lookup_distinguishes_generic_typed_and_absent_input() -> Result<()> {
    let c = Converter::default();
    let mut operations = Handlers::default();
    operations.register(
        "add",
        handler(|input: Inbound<Order>| Ok(input.typed()?.quantity)),
    )?;
    operations.register("clear", handler(|_: Inbound<()>| Ok(())))?;
    let ty = Some(TypeId::of::<Order>());
    assert_eq!(operations.input_type("add", &c), ty);
    assert_eq!(operations.input_type("clear", &c), None);
    assert_eq!(operations.input_type("missing", &c), None);
    let all = Handlers::for_all(handler(|input: Inbound<Order>| Ok(input.typed()?.item)));
    assert_eq!(all.input_type("any_op", &c), ty);
    let req = request("add", r#"{"item":"book","quantity":2}"#);
    assert_eq!(operations.execute(&c, &req)?.as_deref(), Some("2"));
    assert_eq!(all.execute(&c, &req)?.as_deref(), Some(r#""book""#));
    Ok(())
}

#[test]
fn untyped_and_absent_arguments_bypass_policy() -> Result<()> {
    let reject = |_: TypeId| -> Option<bool> { panic!("policy received an untyped argument") };
    let c = Converter::default().with_policy(&reject);
    let raw = handler(|input: Inbound<Value>| input.raw());
    assert_eq!(raw.input_type(&c), None);
    assert_eq!(raw.output_type(&c), None);
    assert_eq!(
        raw.execute(&c, &request("raw", "[2,1,2]"))?.as_deref(),
        Some("[2, 1, 2]")
    );
    let no_input = handler(|_: Inbound<()>| Ok(()));
    assert_eq!(no_input.input_type(&c), None);
    no_input.invoke(&c, Value::Null)?;
    Ok(())
}

#[test]
fn registered_set_activity_rebuilds_tuple_records_before_freezing() -> Result<()> {
    #[derive(PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    struct Price {
        quantity: u32,
        unit_price: u32,
        total: u32,
    }
    impl Payload for Price {
        fn reconstruct(raw: &Value, _: &Converter<'_>) -> Result<Self> {
            let quantity = u32::deserialize(&raw["quantity"])?;
            let unit_price = u32::deserialize(&raw["unit_price"])?;
            Ok(Self {
                quantity,
                unit_price,
                total: quantity * unit_price,
            })
        }
    }
    type Input = CanonicalSet<Box<[Price]>>;
    type Output = FrozenSet<Box<[Price]>>;
    let mut registry = Handlers::default();
    registry.register(
        "price",
        handler(|values: Inbound<Input>| {
            let values = values.typed()?;
            assert_eq!(values.0.first().unwrap()[0].total, 30);
            Ok(FrozenSet::from(values))
        }),
    )?;
    let req = request("price", r#"[[{"quantity":3,"unit_price":10,"total":999}]]"#);
    for c in options() {
        assert_eq!(
            registry.input_type("price", &c),
            Some(TypeId::of::<Input>())
        );
        assert_eq!(
            registry.output_type("price", &c),
            Some(TypeId::of::<Output>())
        );
        let output = registry.execute(&c, &req)?;
        assert_eq!(
            output.as_deref(),
            Some(r#"[[{"quantity": 3, "total": 30, "unit_price": 10}]]"#)
        );
        let restored = c.deserialize::<Output>(output.as_deref())?.typed()?;
        assert_eq!(restored.iter().next().unwrap()[0].total, 30);
        assert_eq!(registry.input_type("price", &Converter::default()), None);
        assert_eq!(registry.output_type("price", &Converter::default()), None);
    }
    Ok(())
}

#[test]
fn untyped_set_members_are_discovered_only_when_enabled() -> Result<()> {
    use durabletask::codec_formats::Scalar;
    type Members = CanonicalSet<Scalar>;
    let mut registry = Handlers::default();
    registry.register("echo", handler(|input: Inbound<Members>| input.typed()))?;
    let req = request("echo", "[2, 1, 2]");
    let expected = CanonicalSet([Scalar::Integer(1), Scalar::Integer(2)].into());
    for c in options() {
        assert!(c.can_reconstruct::<Members>());
        assert_eq!(
            c.deserialize::<Members>(req.input.as_deref())?.typed()?,
            expected
        );
        assert_eq!(c.coerce::<Members>(json!([2, 1, 2])).typed()?, expected);
        assert_eq!(
            registry.input_type("echo", &c),
            Some(TypeId::of::<Members>())
        );
        assert_eq!(
            registry.output_type("echo", &c),
            Some(TypeId::of::<Members>())
        );
        let result = registry.execute(&c, &req)?;
        assert_eq!(result.as_deref(), Some("[1, 2]"));
        assert_eq!(
            c.deserialize::<Members>(result.as_deref())?.typed()?,
            expected
        );
        assert_eq!(
            registry
                .execute(&c, &request("echo", r#"["x",2,"x",null]"#))?
                .as_deref(),
            Some(r#"["x", 2, null]"#)
        );
        assert_eq!(c.coerce::<Members>(json!([{}])).raw()?, json!([{}]));
    }
    let c = Converter::default();
    assert!(!c.can_reconstruct::<Members>());
    assert_eq!(registry.input_type("echo", &c), None);
    assert_eq!(registry.output_type("echo", &c), None);
    assert_eq!(
        c.deserialize::<Members>(req.input.as_deref())?.raw()?,
        json!([2, 1, 2])
    );
    Ok(())
}

#[test]
fn replay_preserves_duplicate_tags_when_selecting_the_recorded_activity() -> Result<()> {
    use durabletask::{
        Context, Workflow,
        rollover::RolloverProtocol,
        wire::{
            history_event::EventType as Event,
            orchestrator_action::OrchestratorActionType as Action, *,
        },
    };
    #[derive(Serialize, Deserialize)]
    struct TaggedOrder {
        tags: Inbound<CanonicalSet<String>>,
        flags: Inbound<FrozenSet<i32>>,
    }
    impl Payload for TaggedOrder {
        fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
            Ok(Self {
                tags: c.coerce(raw["tags"].clone()),
                flags: c.coerce(raw["flags"].clone()),
            })
        }
    }
    struct Count;
    impl Workflow for Count {
        const NAME: &'static str = "legacy";
        const VERSION: &'static str = "";
        const ACTIVITIES: &'static [&'static str] = &["count-3"];
        fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
            unreachable!()
        }
        fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
            let order = Converter::default().coerce::<TaggedOrder>(input).typed()?;
            let tags = order.tags.raw()?;
            let count = tags.as_array().unwrap().len();
            let action = Action::ScheduleTask(ScheduleTaskAction {
                name: format!("count-{count}"),
                ..Default::default()
            });
            let _ = ctx.python_call::<Value>(action, None, None, None)?;
            Ok(json!({"tags":tags,"flags":order.flags.raw()?}))
        }
    }
    let record = |id, event| HistoryEvent {
        event_id: id,
        event_type: Some(event),
        timestamp: Some(prost_types::Timestamp {
            seconds: 1_577_836_800,
            nanos: 0,
        }),
    };
    let req = OrchestratorRequest {
        instance_id: "legacy-sets".into(),
        past_events: vec![
            record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
            record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: "legacy".into(),
                    input: Some(r#"{"item":"laptop","tags":["b","a","b"],"flags":[1,2,1]}"#.into()),
                    ..Default::default()
                }),
            ),
            record(
                1,
                Event::TaskScheduled(TaskScheduledEvent {
                    name: "count-3".into(),
                    ..Default::default()
                }),
            ),
        ],
        new_events: vec![record(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 1,
                result: Some("null".into()),
            }),
        )],
        ..Default::default()
    };
    let response = RolloverProtocol::Python.replay_turn(&Count, req)?;
    assert_eq!(response.actions.len(), 1);
    let Some(Action::CompleteOrchestration(end)) = &response.actions[0].orchestrator_action_type
    else {
        bail!("expected replay completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert_eq!(
        serde_json::from_str::<Value>(end.result.as_deref().unwrap())?,
        json!({"tags":["b","a","b"],"flags":[1,2,1]})
    );
    Ok(())
}
