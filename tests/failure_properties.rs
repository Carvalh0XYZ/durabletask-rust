// Microsoft durabletask-go/internal/failure/failure_test.go.
use anyhow::Error;
use durabletask::{
    failure_properties::{DurableError, display_property, from_error, from_joined, time_property},
    wire::TaskFailureDetails,
};
use prost::Message;
use prost_types::{NullValue, Timestamp, Value as ProtoValue, value::Kind};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn round_trip(details: &TaskFailureDetails) -> TaskFailureDetails {
    TaskFailureDetails::decode(details.encode_to_vec().as_slice()).unwrap()
}

fn task_failure(name: &str, id: i32, message: &str) -> Error {
    Error::new(DurableError::TaskFailed {
        name: name.into(),
        id,
        details: Box::new(TaskFailureDetails {
            error_type: "ActivityTaskNotFound".into(),
            error_message: message.into(),
            is_non_retriable: true,
            properties: [("attempt".into(), 2.0.into())].into(),
            ..Default::default()
        }),
    })
}

#[test]
fn failed_task_preserves_inner_failure() {
    let message = "No activity task named 'missing' was found.";
    let error = task_failure("missing", 7, message);

    let wire = from_error(&error, |_| BTreeMap::new());

    assert_eq!(wire.error_type, "TaskFailedException");
    assert_eq!(
        wire.inner_failure.as_ref().unwrap().error_type,
        "ActivityTaskNotFound"
    );
    assert!(wire.is_non_retriable);
    let inner = round_trip(&wire).inner_failure.unwrap();
    assert_eq!(inner.error_message, message);
    assert_eq!(inner.to_json_properties(), Some(json!({"attempt": 2.0})));
}

#[test]
fn wrapped_version_mismatch_remains_non_retriable() {
    let error = Error::new(DurableError::StrictVersionMismatch {
        task_version: "2.0".into(),
        worker_version: "1.0".into(),
    })
    .context("dispatch failed");

    let wire = from_error(&error, |_| BTreeMap::new());

    assert_eq!(wire.error_type, "VersionMismatch");
    assert!(wire.is_non_retriable);
}

#[test]
fn provider_preserves_structured_values_and_offset() {
    let when = Timestamp::date_time(2026, 8, 27, 19, 30, 0).unwrap();
    let wire = from_error(&Error::msg("boom"), |_| {
        BTreeMap::from([
            ("attempt".into(), json!(3)),
            ("when".into(), time_property(when, -7 * 60).unwrap()),
            ("nested".into(), json!({"values": ["a", true, 4]})),
        ])
    });

    let properties = round_trip(&wire).to_json_properties().unwrap();

    assert_eq!(properties["attempt"], json!(3.0));
    assert_eq!(properties["when"], "dt:2026-08-27T12:30:00-07:00");
    assert_eq!(properties["nested"]["values"], json!(["a", true, 4.0]));
}

#[test]
fn joined_errors_keep_one_primary_cause() {
    let errors = [Error::msg("primary"), Error::msg("secondary")];

    let wire = from_joined(&errors).unwrap();

    assert_eq!(
        wire.inner_failure.as_ref().unwrap().error_message,
        "primary"
    );
    let properties = wire.to_json_properties().unwrap();
    let additional = properties["go.additionalErrors"].as_array().unwrap();
    assert_eq!(additional.len(), 1);
    assert_eq!(additional[0]["message"], "secondary");
}

#[test]
fn missing_and_nested_nulls_survive_both_conversions() {
    let values = vec![
        ProtoValue::from(Kind::NullValue(NullValue::NullValue.into())),
        "a".into(),
        true.into(),
        4.0.into(),
    ];
    let nested = BTreeMap::from([(String::from("values"), ProtoValue::from(values))]);
    let wire = TaskFailureDetails {
        properties: [
            ("nil".into(), ProtoValue::default()),
            ("nested".into(), nested.into()),
        ]
        .into(),
        ..Default::default()
    };
    let expected = json!({"nil": null, "nested": {"values": [null, "a", true, 4.0]}});

    let decoded = wire.to_json_properties().unwrap();
    assert_eq!(decoded, expected);
    let encoded = from_error(&Error::msg("boom"), |_| {
        serde_json::from_value(decoded.clone()).unwrap()
    });
    assert_eq!(round_trip(&encoded).to_json_properties(), Some(expected));
}

#[test]
fn joined_errors_promote_durable_task_failure() {
    let errors = [
        Error::msg("cleanup"),
        task_failure("activity", 1, "missing"),
    ];

    let wire = from_joined(&errors).unwrap();

    assert_eq!(wire.error_type, "TaskFailedException");
    assert_eq!(
        wire.inner_failure.as_ref().unwrap().error_type,
        "ActivityTaskNotFound"
    );
    assert_eq!(
        wire.to_json_properties().unwrap()["go.additionalErrors"][0]["message"],
        "cleanup"
    );
}

#[test]
fn missing_display_value_is_an_explicit_null() {
    let buffer: Option<&String> = None;

    let wire = from_error(&Error::msg("boom"), |_| {
        BTreeMap::from([("buffer".into(), display_property(buffer))])
    });

    assert_eq!(
        wire.properties["buffer"].kind,
        Some(Kind::NullValue(NullValue::NullValue.into()))
    );
}

fn properties(count: usize) -> BTreeMap<String, Value> {
    (0..count)
        .map(|index| (format!("property-{index:03}"), json!("value")))
        .collect()
}

#[test]
fn property_budget_spans_the_cause_chain() {
    let error = Error::msg("inner").context("outer");
    for count in [100, 40] {
        let wire = from_error(&error, |_| properties(count));
        let inner = wire.inner_failure.as_deref().unwrap();
        let frames = [&wire, inner];
        let property_count: usize = frames.iter().map(|frame| frame.properties.len()).sum();
        let markers = frames
            .iter()
            .filter(|frame| frame.properties.get("go.propertiesTruncated") == Some(&true.into()))
            .count();

        assert_eq!(property_count, 65);
        assert_eq!(markers, 1);
        if count == 100 {
            assert!(wire.properties.contains_key("property-063"));
            assert!(!wire.properties.contains_key("property-064"));
            assert!(inner.properties.is_empty());
        } else {
            assert!(inner.properties.contains_key("property-023"));
            assert!(!inner.properties.contains_key("property-024"));
            assert_eq!(inner.properties["go.propertiesTruncated"], true.into());
        }
    }
}

#[test]
fn encoded_byte_limits_apply_to_values_and_the_chain() {
    let error = Error::msg("inner").context("outer");
    let wire = from_error(&error, |_| {
        BTreeMap::from([
            ("a".into(), Value::String("a".repeat(32 * 1024))),
            ("b".into(), Value::String("b".repeat(32_750))),
        ])
    });

    assert_eq!(wire.properties["a"], "<property value truncated>".into());
    assert_eq!(wire.properties["go.propertiesTruncated"], true.into());
    let inner = wire.inner_failure.unwrap();
    assert!(inner.properties.contains_key("a"));
    assert!(!inner.properties.contains_key("b"));
    assert!(!inner.properties.contains_key("go.propertiesTruncated"));
}
