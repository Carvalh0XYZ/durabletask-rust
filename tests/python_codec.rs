//! Explicit Python JSON fixtures transported through the SDK's generated messages.
use anyhow::Result;
use durabletask::{
    python_codec::{
        CanonicalSet, DEFAULT_DATA_CONVERTER as JSON, DataConverter, Decoded, from_json, to_json,
    },
    wire::{CreateInstanceRequest, TaskCompletedEvent},
};
use prost::Message;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt::Debug};

fn round_trip<T>(value: &T, expected: &str) -> Result<T>
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let request = CreateInstanceRequest {
        name: "typed".into(),
        instance_id: "example".into(),
        input: JSON.serialize(Some(value))?,
        ..Default::default()
    };
    let wire = CreateInstanceRequest::decode(request.encode_to_vec().as_slice())?;
    assert_eq!(wire.input.as_deref(), Some(expected));
    let decoded: Decoded<T> = JSON.deserialize(wire.input.as_deref())?;
    let Decoded::Typed(result) = decoded else {
        panic!("expected typed value for {expected}")
    };
    assert_eq!(&result, value);
    Ok(result)
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Order {
    item: String,
    quantity: i32,
}

#[test]
fn missing_empty_and_null_payloads_remain_distinct_from_empty_json_strings() -> Result<()> {
    let message = TaskCompletedEvent {
        task_scheduled_id: 7,
        result: JSON.serialize(None::<&Order>)?,
    };
    let received = TaskCompletedEvent::decode(message.encode_to_vec().as_slice())?;
    assert!(received.result.is_none());
    for text in [received.result.as_deref(), Some(""), Some("null")] {
        let typed: Decoded<Order> = JSON.deserialize(text)?;
        let raw: Decoded<Value> = JSON.deserialize(text)?;
        assert!(matches!(typed, Decoded::Absent));
        assert!(matches!(raw, Decoded::Absent));
    }
    assert_eq!(from_json::<Address>("null")?, None);
    round_trip(&String::new(), r#""""#)?;
    Ok(())
}

#[test]
fn plain_inputs_use_python_separators_and_escaped_unicode() -> Result<()> {
    round_trip(
        &json!({"a": 1, "b": [1, 2, 3]}),
        r#"{"a": 1, "b": [1, 2, 3]}"#,
    )?;
    round_trip(&42_i32, "42")?;
    round_trip(&String::from("hello"), r#""hello""#)?;
    round_trip(&(314_f64 / 100.0), "3.14")?;
    round_trip(&true, "true")?;
    round_trip(&vec![1, 2, 3], "[1, 2, 3]")?;
    round_trip(
        &BTreeMap::from([("a".to_owned(), 1), ("b".to_owned(), 2)]),
        r#"{"a": 1, "b": 2}"#,
    )?;
    round_trip(
        &String::from("☃😀\u{7f}\n\\\""),
        r#""\u2603\ud83d\ude00\u007f\n\\\"""#,
    )?;
    assert_eq!(from_json::<i32>("42")?, Some(42));
    assert_eq!(from_json::<String>(r#""hi""#)?.as_deref(), Some("hi"));
    for (text, raw) in [
        (r#"{"a": 1}"#, json!({"a": 1})),
        ("[1, 2, 3]", json!([1, 2, 3])),
        ("42", json!(42)),
    ] {
        assert_eq!(from_json::<Value>(text)?, Some(raw));
    }
    Ok(())
}

#[test]
fn order_records_support_raw_and_typed_decoding() -> Result<()> {
    for (item, quantity, text) in [
        ("widget", 3, r#"{"item": "widget", "quantity": 3}"#),
        ("book", 2, r#"{"item": "book", "quantity": 2}"#),
        ("x", 1, r#"{"item": "x", "quantity": 1}"#),
    ] {
        let order = Order {
            item: item.into(),
            quantity,
        };
        round_trip(&order, text)?;
        let raw: Decoded<Value> = JSON.deserialize(Some(text))?;
        assert_eq!(
            raw.into_typed()?,
            Some(json!({"item":item,"quantity":quantity}))
        );
        assert_eq!(from_json::<Order>(text)?, Some(order));
    }
    Ok(())
}

#[test]
fn invalid_types_preserve_raw_values_but_invalid_json_never_falls_back() -> Result<()> {
    let missing: Decoded<Order> = JSON.deserialize(Some(r#"{"item": "x"}"#))?;
    let Decoded::Raw { value, error } = missing else {
        panic!("lost original object")
    };
    assert_eq!(value, json!({"item":"x"}));
    assert!(error.to_string().contains("quantity"));
    for malformed in [" ", "{", "42 trailing", "[1,]"] {
        let invalid: Result<Decoded<Order>> = JSON.deserialize(Some(malformed));
        assert!(invalid.is_err());
    }
    let invalid: Decoded<i32> = JSON.coerce(json!("not-a-number"))?;
    assert!(invalid.into_typed().is_err());
    for array in [json!([1]), json!([1, 2, 3])] {
        let pair: Decoded<(i32, i32)> = JSON.coerce(array.clone())?;
        assert!(matches!(pair, Decoded::Raw { ref value, .. } if value == &array));
        assert!(pair.into_typed().is_err());
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Address {
    street: String,
    city: String,
}

fn address(street: &str, city: &str) -> Address {
    Address {
        street: street.into(),
        city: city.into(),
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Person {
    name: String,
    age: i32,
    address: Option<Address>,
}

#[test]
fn typed_nested_records_keep_optional_and_untyped_fields_without_markers() -> Result<()> {
    let home = address("1 Main St", "Redmond");
    round_trip(&home, r#"{"street": "1 Main St", "city": "Redmond"}"#)?;
    let ada = Person {
        name: "Ada".into(),
        age: 30,
        address: Some(home.clone()),
    };
    let present = round_trip(
        &ada,
        r#"{"name": "Ada", "age": 30, "address": {"street": "1 Main St", "city": "Redmond"}}"#,
    )?;
    assert_eq!(present.address, Some(home));
    let absent = Person {
        address: None,
        ..ada
    };
    assert_eq!(
        round_trip(&absent, r#"{"name": "Ada", "age": 30, "address": null}"#)?.address,
        None
    );
    let decoded: Decoded<Option<Address>> = JSON.coerce(json!({"street":"a", "city":"b"}))?;
    assert_eq!(decoded.into_typed()?, Some(Some(address("a", "b"))));
    let raw = to_json(&address("a", "b"))?;
    assert_eq!(
        from_json::<Value>(&raw)?,
        Some(json!({"street":"a", "city":"b"}))
    );
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Envelope {
        name: String,
        payload: Option<Value>,
    }
    let envelope = Envelope {
        name: "x".into(),
        payload: Some(json!({"nested":[1,2]})),
    };
    round_trip(&envelope, r#"{"name": "x", "payload": {"nested": [1, 2]}}"#)?;
    let any: Decoded<Option<Value>> = JSON.coerce(json!({"k":"v"}))?;
    assert_eq!(any.into_typed()?, Some(Some(json!({"k":"v"}))));
    Ok(())
}

#[test]
fn legacy_history_markers_are_removed_before_nested_conversion_and_reencoding() -> Result<()> {
    let legacy =
        r#"{"street": "1 Main St", "city": "Redmond", "__durabletask_autoobject__": true}"#;
    assert_eq!(
        from_json::<Address>(legacy)?,
        Some(address("1 Main St", "Redmond"))
    );
    let raw = from_json::<Value>(r#"{"a": 1, "__durabletask_autoobject__": true}"#)?.unwrap();
    assert_eq!(to_json(&raw)?, r#"{"a": 1}"#);
    let nested = format!(r#"[{legacy}]"#);
    assert_eq!(
        from_json::<Vec<Address>>(&nested)?,
        Some(vec![address("1 Main St", "Redmond")])
    );
    let untrusted = r#"{"__durabletask_autoobject__": false, "type": "unknown", "x": 1}"#;
    assert_eq!(
        from_json::<Value>(untrusted)?,
        Some(json!({"type":"unknown","x":1}))
    );
    Ok(())
}

#[test]
fn arrays_maps_and_fixed_tuples_reconstruct_their_declared_members() -> Result<()> {
    let first = address("a", "b");
    let second = address("c", "d");
    let array = r#"[{"street": "a", "city": "b"}, {"street": "c", "city": "d"}]"#;
    let list = round_trip(&vec![first.clone(), second.clone()], array)?;
    assert_eq!(list[1], second);
    // A boxed slice fixes the length only after decoding, unlike a Rust array.
    let tuple: Box<[Address]> = round_trip(&list.into_boxed_slice(), array)?;
    assert_eq!(&*tuple, &[first.clone(), second.clone()]);
    let short = from_json::<Box<[Address]>>(r#"[{"street":"a","city":"b"}]"#)?.unwrap();
    assert_eq!(&*short, std::slice::from_ref(&first));
    let pair = round_trip(&(first.clone(), second.clone()), array)?;
    assert_eq!(pair.1, second);
    round_trip(&(first.clone(), 5), r#"[{"street": "a", "city": "b"}, 5]"#)?;
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Pair {
        pair: (Address, Address),
    }
    round_trip(&Pair { pair }, &format!(r#"{{"pair": {array}}}"#))?;
    let home = BTreeMap::from([("home".to_owned(), first)]);
    round_trip(&home, r#"{"home": {"street": "a", "city": "b"}}"#)?;
    let decoded: Decoded<BTreeMap<String, Address>> =
        JSON.coerce(json!({"home":{"street":"a","city":"b"}}))?;
    assert_eq!(decoded.into_typed()?, Some(home));
    let homes = BTreeMap::from([("home".to_owned(), address("1 Main St", "Redmond"))]);
    round_trip(
        &homes,
        r#"{"home": {"street": "1 Main St", "city": "Redmond"}}"#,
    )?;
    let encoded = to_json(&BTreeMap::from([("a", address("1 Main St", "Redmond"))]))?;
    assert_eq!(
        from_json::<Value>(&encoded)?,
        Some(json!({"a":{"street":"1 Main St","city":"Redmond"}}))
    );
    let options = BTreeMap::from([
        ("a".to_owned(), Some(address("x", "y"))),
        ("b".into(), None),
    ]);
    round_trip(
        &options,
        r#"{"a": {"street": "x", "city": "y"}, "b": null}"#,
    )?;
    Ok(())
}

#[test]
fn records_keep_empty_objects_frozen_values_and_external_field_names() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Empty {}
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Frozen {
        x: i32,
        y: i32,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Shadow {
        r#type: String,
        id: i32,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Point(i32, i32);
    round_trip(&Empty {}, "{}")?;
    round_trip(&Frozen { x: 1, y: 2 }, r#"{"x": 1, "y": 2}"#)?;
    round_trip(
        &Shadow {
            r#type: "widget".into(),
            id: 1,
        },
        r#"{"type": "widget", "id": 1}"#,
    )?;
    round_trip(&Point(1, 2), "[1, 2]")?;
    Ok(())
}

#[test]
fn nested_lists_default_fields_and_recursive_records_remain_typed() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Bag {
        #[serde(default)]
        items: Vec<Address>,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Team {
        members: Vec<Person>,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Node {
        value: i32,
        #[serde(default)]
        children: Vec<Node>,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct L1 {
        l2: L2,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct L2 {
        l3: L3,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct L3 {
        v: i32,
    }
    let bag = Bag {
        items: vec![address("a", "b")],
    };
    round_trip(&bag, r#"{"items": [{"street": "a", "city": "b"}]}"#)?;
    assert!(from_json::<Bag>("{}")?.unwrap().items.is_empty());
    let team = Team {
        members: vec![Person {
            name: "A".into(),
            age: 1,
            address: Some(address("x", "y")),
        }],
    };
    round_trip(
        &team,
        r#"{"members": [{"name": "A", "age": 1, "address": {"street": "x", "city": "y"}}]}"#,
    )?;
    round_trip(
        &L1 {
            l2: L2 { l3: L3 { v: 7 } },
        },
        r#"{"l2": {"l3": {"v": 7}}}"#,
    )?;
    let node = |value, children| Node { value, children };
    let tree = node(1, vec![node(2, vec![]), node(3, vec![node(4, vec![])])]);
    let restored = round_trip(
        &tree,
        r#"{"value": 1, "children": [{"value": 2, "children": []}, {"value": 3, "children": [{"value": 4, "children": []}]}]}"#,
    )?;
    assert_eq!(restored.children[1].children[0].value, 4);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(into = "Fahrenheit", from = "Fahrenheit")]
struct Temperature(f64);

#[derive(Serialize, Deserialize)]
struct Fahrenheit {
    fahrenheit: f64,
}

impl From<Temperature> for Fahrenheit {
    fn from(value: Temperature) -> Self {
        Self {
            fahrenheit: value.0 * 9.0 / 5.0 + 32.0,
        }
    }
}

impl From<Fahrenheit> for Temperature {
    fn from(raw: Fahrenheit) -> Self {
        Self((raw.fahrenheit - 32.0) * 5.0 / 9.0)
    }
}

#[test]
fn temperature_hooks_override_fields_inside_records_lists_and_maps() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Reading {
        temp: Temperature,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    }
    round_trip(&Temperature(100.0), r#"{"fahrenheit": 212.0}"#)?;
    round_trip(
        &Reading {
            temp: Temperature(100.0),
            note: None,
        },
        r#"{"temp": {"fahrenheit": 212.0}}"#,
    )?;
    round_trip(
        &Reading {
            temp: Temperature(37.0),
            note: None,
        },
        r#"{"temp": {"fahrenheit": 98.6}}"#,
    )?;
    round_trip(
        &Reading {
            temp: Temperature(37.0),
            note: Some("ok".into()),
        },
        r#"{"temp": {"fahrenheit": 98.6}, "note": "ok"}"#,
    )?;
    round_trip(
        &vec![Temperature(0.0), Temperature(100.0)],
        r#"[{"fahrenheit": 32.0}, {"fahrenheit": 212.0}]"#,
    )?;
    round_trip(
        &BTreeMap::from([("a".to_owned(), Temperature(0.0))]),
        r#"{"a": {"fahrenheit": 32.0}}"#,
    )?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(into = "Cents", from = "Cents")]
struct Money(i32);

#[derive(Serialize, Deserialize)]
struct Cents {
    cents: i32,
}

impl From<Money> for Cents {
    fn from(value: Money) -> Self {
        Self { cents: value.0 }
    }
}
impl From<Cents> for Money {
    fn from(raw: Cents) -> Self {
        Self(raw.cents)
    }
}

#[test]
fn user_defined_wire_types_control_objects_and_non_serializable_members() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Invoice {
        amount: Money,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Wallet {
        funds: BTreeMap<String, Money>,
    }
    #[derive(Debug, PartialEq)]
    struct OpaqueMoney(i32);
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct FlatInvoice {
        #[serde(
            rename = "amount_cents",
            serialize_with = "write_money",
            deserialize_with = "read_money"
        )]
        amount: OpaqueMoney,
    }
    fn write_money<S: Serializer>(amount: &OpaqueMoney, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i32(amount.0)
    }
    fn read_money<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<OpaqueMoney, D::Error> {
        i32::deserialize(deserializer).map(OpaqueMoney)
    }
    round_trip(
        &FlatInvoice {
            amount: OpaqueMoney(500),
        },
        r#"{"amount_cents": 500}"#,
    )?;
    round_trip(
        &Invoice { amount: Money(500) },
        r#"{"amount": {"cents": 500}}"#,
    )?;
    round_trip(&Money(250), r#"{"cents": 250}"#)?;
    let mut funds = BTreeMap::from([("usd".to_owned(), Money(100))]);
    round_trip(
        &Wallet {
            funds: funds.clone(),
        },
        r#"{"funds": {"usd": {"cents": 100}}}"#,
    )?;
    funds.insert("eur".into(), Money(200));
    round_trip(&funds, r#"{"eur": {"cents": 200}, "usd": {"cents": 100}}"#)?;
    Ok(())
}

#[test]
fn custom_decoders_can_reuse_the_converter_for_nested_values() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Ledger {
        owner: String,
        #[serde(deserialize_with = "balance")]
        balance: Money,
    }
    fn balance<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Money, D::Error> {
        use serde::de::Error;
        let raw = Value::deserialize(input)?;
        let decoded: Decoded<Money> = JSON.coerce(raw).map_err(D::Error::custom)?;
        decoded
            .into_typed()
            .map_err(D::Error::custom)?
            .ok_or_else(|| D::Error::custom("missing balance"))
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Account {
        ledgers: Vec<Ledger>,
    }
    let ledger = |cents| Ledger {
        owner: "ada".into(),
        balance: Money(cents),
    };
    round_trip(
        &ledger(999),
        r#"{"owner": "ada", "balance": {"cents": 999}}"#,
    )?;
    round_trip(
        &Account {
            ledgers: vec![ledger(1)],
        },
        r#"{"ledgers": [{"owner": "ada", "balance": {"cents": 1}}]}"#,
    )?;
    Ok(())
}

#[test]
fn object_and_scalar_hooks_round_trip_the_declared_wire_shape() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(from = "WidgetWire")]
    struct Widget {
        #[serde(rename = "label")]
        name: String,
        #[serde(rename = "size")]
        width: i32,
    }
    #[derive(Deserialize)]
    struct WidgetWire {
        label: String,
        size: i32,
    }
    impl From<WidgetWire> for Widget {
        fn from(w: WidgetWire) -> Self {
            Self {
                name: w.label,
                width: w.size,
            }
        }
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(transparent)]
    struct Tag(String);
    let gear = Widget {
        name: "gear".into(),
        width: 5,
    };
    round_trip(&gear, r#"{"label": "gear", "size": 5}"#)?;
    let widgets = BTreeMap::from([
        ("a".to_owned(), gear),
        (
            "b".to_owned(),
            Widget {
                name: "cog".into(),
                width: 7,
            },
        ),
    ]);
    round_trip(
        &widgets,
        r#"{"a": {"label": "gear", "size": 5}, "b": {"label": "cog", "size": 7}}"#,
    )?;
    round_trip(&Tag("vip".into()), r#""vip""#)?;
    Ok(())
}

#[test]
fn custom_datetime_uses_an_iso_string_and_rejects_invalid_dates() -> Result<()> {
    use chrono::NaiveDateTime;
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Timestamp(
        #[serde(serialize_with = "encode", deserialize_with = "decode")] NaiveDateTime,
    );
    fn encode<S: Serializer>(time: &NaiveDateTime, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&time.format("%Y-%m-%dT%H:%M:%S"))
    }
    fn decode<'de, D: serde::Deserializer<'de>>(input: D) -> Result<NaiveDateTime, D::Error> {
        let value = String::deserialize(input)?;
        NaiveDateTime::parse_from_str(&value, "%Y-%m-%dT%H:%M:%S").map_err(serde::de::Error::custom)
    }
    let time = chrono::NaiveDate::from_ymd_opt(2020, 1, 1)
        .unwrap()
        .and_hms_opt(12, 0, 0)
        .unwrap();
    round_trip(&Timestamp(time), r#""2020-01-01T12:00:00""#)?;
    assert!(from_json::<Timestamp>(r#""2020-02-31T12:00:00""#).is_err());
    Ok(())
}

#[test]
fn derived_totals_are_recomputed_even_when_a_recorded_total_disagrees() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(try_from = "Terms")]
    struct PricedOrder {
        quantity: i32,
        unit_price: i32,
        total: i32,
    }
    #[derive(Deserialize)]
    struct Terms {
        quantity: i32,
        unit_price: i32,
    }
    impl TryFrom<Terms> for PricedOrder {
        type Error = &'static str;
        fn try_from(t: Terms) -> Result<Self, Self::Error> {
            let total = t
                .quantity
                .checked_mul(t.unit_price)
                .ok_or("total overflow")?;
            Ok(Self {
                quantity: t.quantity,
                unit_price: t.unit_price,
                total,
            })
        }
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Shipment {
        order: PricedOrder,
    }
    let order = PricedOrder {
        quantity: 3,
        unit_price: 10,
        total: 30,
    };
    round_trip(&order, r#"{"quantity": 3, "unit_price": 10, "total": 30}"#)?;
    let stale: Decoded<PricedOrder> =
        JSON.coerce(json!({"quantity":3, "unit_price":10, "total":999}))?;
    assert_eq!(stale.into_typed()?.as_ref(), Some(&order));
    round_trip(
        &Shipment { order },
        r#"{"order": {"quantity": 3, "unit_price": 10, "total": 30}}"#,
    )?;
    Ok(())
}

#[test]
fn enums_keep_integer_and_string_wire_values_in_nested_containers() -> Result<()> {
    #[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum State {
        Open,
        Closed,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
    #[serde(into = "i32", try_from = "i32")]
    enum Color {
        Red = 1,
        Green = 2,
    }
    impl From<Color> for i32 {
        fn from(value: Color) -> Self {
            value as i32
        }
    }
    impl TryFrom<i32> for Color {
        type Error = &'static str;
        fn try_from(value: i32) -> Result<Self, Self::Error> {
            match value {
                1 => Ok(Self::Red),
                2 => Ok(Self::Green),
                _ => Err("unknown color"),
            }
        }
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Ticket {
        status: State,
        color: Color,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct MaybeStatus {
        status: Option<State>,
    }
    round_trip(&Color::Red, "1")?;
    round_trip(&State::Open, r#""open""#)?;
    round_trip(
        &Ticket {
            status: State::Open,
            color: Color::Red,
        },
        r#"{"status": "open", "color": 1}"#,
    )?;
    round_trip(&vec![State::Open, State::Closed], r#"["open", "closed"]"#)?;
    round_trip(
        &MaybeStatus {
            status: Some(State::Closed),
        },
        r#"{"status": "closed"}"#,
    )?;
    round_trip(&MaybeStatus { status: None }, r#"{"status": null}"#)?;
    assert!(from_json::<Color>("3").is_err());
    Ok(())
}

#[test]
fn custom_converters_can_override_each_boundary() -> Result<()> {
    struct Upper;
    impl DataConverter<String> for Upper {
        fn serialize(&self, value: Option<&String>) -> Result<Option<String>> {
            value.map(|s| to_json(&s.to_uppercase())).transpose()
        }
        fn deserialize(&self, data: Option<&str>) -> Result<Decoded<String>> {
            JSON.deserialize(data)
        }
        fn coerce(&self, value: Value) -> Result<Decoded<String>> {
            JSON.coerce(value)
        }
    }
    let input = Upper.serialize(Some(&"hello".to_owned()))?;
    assert_eq!(input.as_deref(), Some(r#""HELLO""#));
    assert_eq!(
        Upper
            .deserialize(input.as_deref())?
            .into_typed()?
            .as_deref(),
        Some("HELLO")
    );
    assert_eq!(
        Upper.coerce(json!("HELLO"))?.into_typed()?.as_deref(),
        Some("HELLO")
    );
    Ok(())
}

#[test]
fn encoding_errors_include_the_top_level_type_and_original_cause() {
    struct NotSerializable;
    impl Serialize for NotSerializable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unsupported member"))
        }
    }
    let error = to_json(&NotSerializable).unwrap_err();
    assert!(error.to_string().contains("NotSerializable"));
    assert!(
        error
            .root_cause()
            .to_string()
            .contains("unsupported member")
    );
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
}

fn set<T: Ord, const N: usize>(items: [T; N]) -> CanonicalSet<T> {
    CanonicalSet(items.into())
}

#[test]
fn sets_use_lexical_json_keys_including_for_nested_sets() -> Result<()> {
    round_trip(&set(["b".to_owned(), "a".to_owned()]), r#"["a", "b"]"#)?;
    round_trip(&set([2, 1]), "[1, 2]")?;
    round_trip(&set([2, 10]), "[10, 2]")?;
    let disjoint = set([set(["alpha"]), set(["beta"]), set(["gamma"])]);
    assert_eq!(to_json(&disjoint)?, r#"[["alpha"], ["beta"], ["gamma"]]"#);
    let nested = set([set([set(["b", "a"]), set(["c"])]), set([set(["d"])])]);
    assert_eq!(to_json(&nested)?, r#"[[["a", "b"], ["c"]], [["d"]]]"#);
    Ok(())
}

#[test]
fn set_reconstruction_is_explicit_and_recorded_lists_preserve_duplicates() -> Result<()> {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct TaggedOrder<T, F> {
        item: String,
        tags: T,
        flags: F,
    }
    type Recorded = TaggedOrder<Vec<String>, Vec<i32>>;
    type OptIn = TaggedOrder<CanonicalSet<String>, CanonicalSet<i32>>;
    let raw = r#"{"item": "laptop", "tags": ["b", "a", "b"], "flags": [1, 2, 1]}"#;
    let recorded = from_json::<Recorded>(raw)?.unwrap();
    assert_eq!(recorded.tags, ["b", "a", "b"]);
    assert_eq!(recorded.flags, [1, 2, 1]);
    round_trip(&recorded, raw)?;
    let typed = from_json::<OptIn>(raw)?.unwrap();
    assert_eq!(typed.tags, set(["a".to_owned(), "b".to_owned()]));
    assert_eq!(typed.flags, set([1, 2]));
    let order = OptIn {
        item: "laptop".into(),
        tags: set(["electronics".to_owned(), "sale".to_owned()]),
        flags: set([1, 2]),
    };
    round_trip(
        &order,
        r#"{"item": "laptop", "tags": ["electronics", "sale"], "flags": [1, 2]}"#,
    )?;
    let text = to_json(&["a", "b", "c"])?;
    assert_eq!(
        from_json::<CanonicalSet<String>>(&text)?,
        Some(set(["a".into(), "b".into(), "c".into()]))
    );
    let ints = to_json(&[1, 2, 3])?;
    assert_eq!(from_json::<CanonicalSet<i32>>(&ints)?, Some(set([1, 2, 3])));
    let addresses =
        r#"[{"street":"1 Main St","city":"Redmond"},{"street":"2 1st Ave","city":"Seattle"}]"#;
    let result = from_json::<CanonicalSet<Address>>(addresses)?.unwrap();
    assert!(result.0.contains(&address("1 Main St", "Redmond")));
    assert!(result.0.contains(&address("2 1st Ave", "Seattle")));
    Ok(())
}

#[test]
fn canonical_sets_normalize_object_names_and_keep_distinct_equal_encodings() -> Result<()> {
    use durabletask::python_codec::canonical_set;
    let numeric = BTreeMap::from([(2, "two"), (10, "ten")]);
    let names = BTreeMap::from([("2", "two"), ("10", "ten")]);
    let object = r#"{"10": "ten", "2": "two"}"#;
    let normalized = canonical_set([&numeric])?;
    let strings = canonical_set([&names])?;
    assert_eq!(to_json(&normalized)?, format!("[{object}]"));
    assert_eq!(
        to_json(&canonical_set([normalized, strings])?)?,
        format!("[[{object}], [{object}]]")
    );
    #[derive(Serialize)]
    #[serde(untagged)]
    enum Keys {
        Numeric(BTreeMap<i32, &'static str>),
        Strings(BTreeMap<&'static str, &'static str>),
    }
    let both = canonical_set([Keys::Numeric(numeric), Keys::Strings(names)])?;
    assert_eq!(to_json(&both)?, format!("[{object}, {object}]"));
    #[derive(Serialize)]
    struct A {
        z: i32,
        a: i32,
        m: i32,
    }
    #[derive(Serialize)]
    struct B {
        a: i32,
        m: i32,
        z: i32,
    }
    #[derive(Serialize)]
    #[serde(untagged)]
    enum Item {
        First(A),
        Second(B),
    }
    let same = canonical_set([
        Item::First(A {
            z: 100,
            a: 1,
            m: 50,
        }),
        Item::Second(B {
            a: 1,
            m: 50,
            z: 100,
        }),
    ])?;
    assert_eq!(
        to_json(&same)?,
        r#"[{"a": 1, "m": 50, "z": 100}, {"a": 1, "m": 50, "z": 100}]"#
    );
    Ok(())
}

#[test]
fn set_names_escape_unicode_and_shared_children_encode_once_per_occurrence() -> Result<()> {
    use durabletask::python_codec::canonical_set;
    use std::cell::Cell;
    for (name, expected) in [
        ("ascii", r#"[{"ascii": 1}]"#),
        ("☃", r#"[{"\u2603": 1}]"#),
        ("😀", r#"[{"\ud83d\ude00": 1}]"#),
    ] {
        assert_eq!(
            to_json(&canonical_set([BTreeMap::from([(name, 1)])])?)?,
            expected
        );
    }
    let shared = BTreeMap::from([("b", 2), ("a", 1)]);
    assert_eq!(
        to_json(&canonical_set([[&shared, &shared]])?)?,
        r#"[[{"a": 1, "b": 2}, {"a": 1, "b": 2}]]"#
    );
    struct Counting<'a>(&'a Cell<u32>);
    impl Serialize for Counting<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            json!({"b": 2, "a": 1}).serialize(s)
        }
    }
    #[derive(Serialize)]
    struct Record<'a> {
        a: i32,
        b: &'a Counting<'a>,
        c: &'a Counting<'a>,
    }
    let calls = Cell::new(0);
    let child = Counting(&calls);
    let record = Record {
        a: 0,
        b: &child,
        c: &child,
    };
    assert_eq!(
        to_json(&canonical_set([record])?)?,
        r#"[{"a": 0, "b": {"a": 1, "b": 2}, "c": {"a": 1, "b": 2}}]"#
    );
    assert_eq!(calls.get(), 2);
    Ok(())
}

#[test]
fn nested_set_serialization_runs_each_user_hook_once() -> Result<()> {
    use durabletask::python_codec::canonical_set;
    use std::cell::Cell;
    struct Counting<'a>(&'a Cell<u32>);
    impl Serialize for Counting<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            json!({"nested":["value"]}).serialize(s)
        }
    }
    struct Nested<'a> {
        depth: u8,
        leaf: &'a Counting<'a>,
    }
    impl Serialize for Nested<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            if self.depth == 0 {
                return self.leaf.serialize(s);
            }
            let next = Nested {
                depth: self.depth - 1,
                leaf: self.leaf,
            };
            canonical_set([next])
                .map_err(serde::ser::Error::custom)?
                .serialize(s)
        }
    }
    for depth in [0, 1, 10] {
        let calls = Cell::new(0);
        let item = Counting(&calls);
        let result = canonical_set([Nested { depth, leaf: &item }])?;
        let n = usize::from(depth) + 1;
        assert_eq!(
            to_json(&result)?,
            format!(
                r#"{}{{"nested": ["value"]}}{}"#,
                "[".repeat(n),
                "]".repeat(n)
            )
        );
        assert_eq!(calls.get(), 1);
    }
    Ok(())
}

#[test]
fn singleton_sets_keep_large_objects_canonical_without_reinvoking_hooks() -> Result<()> {
    use durabletask::python_codec::canonical_set;
    use std::cell::Cell;
    struct Count<T> {
        value: T,
        calls: Cell<u32>,
    }
    impl<T: Serialize> Serialize for Count<T> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.calls.set(self.calls.get() + 1);
            self.value.serialize(s)
        }
    }
    let object = Count {
        value: (0..10_000)
            .map(|i| (format!("☃{i}"), i))
            .collect::<BTreeMap<_, _>>(),
        calls: Cell::new(0),
    };
    let mut keys: Vec<_> = (0..10_000).map(|i| i.to_string()).collect();
    keys.sort();
    let expected = keys
        .iter()
        .map(|i| format!(r#""\u2603{i}": {i}"#))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        to_json(&canonical_set([&object])?)?,
        format!("[{{{expected}}}]")
    );
    assert_eq!(object.calls.get(), 1);
    let rows = Count {
        value: (0..1_000)
            .map(|i| json!({"a":i, "b":i+1, "c":i+2}))
            .collect::<Vec<_>>(),
        calls: Cell::new(0),
    };
    let expected = (0..1_000)
        .map(|i| format!(r#"{{"a": {i}, "b": {}, "c": {}}}"#, i + 1, i + 2))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        to_json(&canonical_set([&rows])?)?,
        format!("[[{expected}]]")
    );
    assert_eq!(rows.calls.get(), 1);
    Ok(())
}
