//! Configuration and JSON cases from durabletask-python's scheduled/test_models.py.

use chrono::{NaiveDate, NaiveDateTime};
use durabletask::scheduled_models::{
    ScheduleConfiguration, ScheduleCreationOptions, ScheduleQuery, ScheduleState, ScheduleStatus,
    ScheduleTime, ScheduleUpdateOptions,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, from_value, json, to_value};
use std::{collections::BTreeSet, time::Duration};

fn round_trip<T: Serialize + DeserializeOwned>(value: &T) -> T {
    serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap()
}

fn create(seconds: f64) -> ScheduleCreationOptions {
    ScheduleCreationOptions::new("s1", "orch", seconds).unwrap()
}

fn config(seconds: f64) -> ScheduleConfiguration {
    create(seconds).try_into().unwrap()
}

fn midnight(month: u32) -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, month, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
}

fn utc(month: u32) -> ScheduleTime {
    ScheduleTime::Aware(midnight(month).and_utc().fixed_offset())
}

// The binary-exact fractions 1/128 and 3/128 land on opposite half-microsecond ties.
const INTERVAL_ROUNDING: &[(f64, u64)] = &[
    (0.999_999_500_1, 1_000_000),
    (1.000_000_500_1, 1_000_001),
    (1.999_999_500_1, 2_000_000),
    (1.007_812_5, 1_007_812),
    (1.023_437_5, 1_023_438),
    (100_000_000_000.0 + 1.0 / 128.0, 100_000_000_000_007_812),
];

#[test]
fn creation_rejects_missing_identifiers_and_short_intervals() {
    for (id, name, seconds) in [
        ("", "orch", 5.0),
        ("s1", "", 5.0),
        ("s1", "orch", 0.5),
        ("s1", "orch", -1.0),
        ("s1", "orch", 0.0),
        ("s1", "orch", 0.999_999_499_9),
        ("s1", "orch", 922_337_203_685.5),
    ] {
        assert!(ScheduleCreationOptions::new(id, name, seconds).is_err());
        assert!(
            from_value::<ScheduleCreationOptions>(json!({
                "schedule_id": id, "orchestration_name": name, "interval_seconds": seconds
            }))
            .is_err()
        );
    }
    for seconds in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX] {
        assert!(ScheduleCreationOptions::new("s1", "orch", seconds).is_err());
    }
    for &(seconds, micros) in INTERVAL_ROUNDING {
        let options: ScheduleCreationOptions = from_value(json!({
            "schedule_id":"s1", "orchestration_name":"orch", "interval_seconds":seconds
        }))
        .unwrap();
        assert_eq!(
            options.interval(),
            Duration::from_micros(micros),
            "{seconds}"
        );
    }
    let valid = create(30.0);
    assert_eq!(valid.schedule_id(), "s1");
    assert_eq!(valid.interval(), Duration::from_secs(30));
}

#[test]
fn option_times_preserve_awareness_offset_and_instant() {
    let clock = NaiveDate::from_ymd_opt(2026, 1, 1)
        .unwrap()
        .and_hms_opt(12, 34, 56)
        .unwrap();
    let instant = ScheduleTime::Aware(clock.and_utc().fixed_offset());
    for (input, expected, encoded) in [
        ("2026-01-01T12:34:56Z", instant, "2026-01-01T12:34:56+00:00"),
        (
            "2026-01-01T12:34:56+00:00",
            instant,
            "2026-01-01T12:34:56+00:00",
        ),
        (
            "2026-01-01T14:34:56+02:00",
            instant,
            "2026-01-01T14:34:56+02:00",
        ),
        (
            "2026-01-01T12:34:56",
            ScheduleTime::Naive(clock),
            "2026-01-01T12:34:56",
        ),
    ] {
        let options: ScheduleCreationOptions = from_value(json!({
            "schedule_id": "s1", "orchestration_name": "orch", "interval_seconds": 5,
            "start_at": input, "end_at": input
        }))
        .unwrap();
        assert_eq!(options.start_at, Some(expected));
        assert_eq!(options.end_at, Some(expected));
        assert_eq!(options.start_at.unwrap().to_string(), encoded);
        assert_eq!(to_value(&options).unwrap()["end_at"], encoded);
    }
}

#[test]
fn creation_round_trip_keeps_native_input_and_all_options() {
    let mut options = create(300.0);
    options.orchestration_input = Some(json!({"key":"value"}));
    options.orchestration_instance_id = Some("inst-1".into());
    options.start_at = Some(utc(1));
    options.end_at = Some(utc(2));
    options.start_immediately_if_late = true;
    let payload = to_value(&options).unwrap();
    assert_eq!(payload["orchestration_input"], json!({"key":"value"}));
    assert_eq!(payload["interval_seconds"], 300.0);

    let decoded = round_trip(&options);
    assert_eq!(decoded.schedule_id(), "s1");
    assert_eq!(decoded.orchestration_name(), "orch");
    assert_eq!(decoded.interval(), Duration::from_secs(300));
    assert_eq!(decoded.orchestration_input, Some(json!({"key":"value"})));
    assert_eq!(decoded.orchestration_instance_id.as_deref(), Some("inst-1"));
    assert_eq!(decoded.start_at, Some(utc(1)));
    assert_eq!(decoded.end_at, Some(utc(2)));
    assert!(decoded.start_immediately_if_late);
}

#[test]
fn updates_validate_seconds_and_report_only_changes() {
    assert!(from_value::<ScheduleUpdateOptions>(json!({"interval_seconds":0.1})).is_err());
    for seconds in [0.999_999_499_9, 922_337_203_685.5] {
        assert!(from_value::<ScheduleUpdateOptions>(json!({"interval_seconds":seconds})).is_err());
    }
    for &(seconds, micros) in INTERVAL_ROUNDING {
        let patch: ScheduleUpdateOptions = from_value(json!({"interval_seconds":seconds})).unwrap();
        assert_eq!(
            patch.interval.unwrap().duration(),
            Duration::from_micros(micros),
            "{seconds}"
        );
    }
    let options: ScheduleUpdateOptions = from_value(json!({
        "orchestration_name":"orch2", "interval_seconds":10
    }))
    .unwrap();
    let update = round_trip(&options);
    assert_eq!(update.orchestration_name.as_deref(), Some("orch2"));
    assert_eq!(update.interval.unwrap().duration(), Duration::from_secs(10));
    assert_eq!(update.start_at, None);

    let mut stored = config(5.0);
    let unchanged = from_value(json!({"orchestration_name":"orch"})).unwrap();
    assert!(stored.update(unchanged).unwrap().is_empty());
    assert_eq!(
        stored.update(update).unwrap(),
        BTreeSet::from(["interval", "orchestration_name"])
    );
    assert_eq!(stored.options().interval(), Duration::from_secs(10));
    assert_eq!(stored.options().orchestration_name(), "orch2");
}

#[test]
fn configuration_rejects_reversed_bounds_before_applying_changes() {
    let mut options = create(5.0);
    options.start_at = Some(utc(2));
    options.end_at = Some(utc(1));
    assert!(ScheduleConfiguration::try_from(options).is_err());

    let mut stored = config(5.0);
    let update = from_value(json!({
        "orchestration_name":"changed", "start_at":"2026-02-01T00:00:00Z",
        "end_at":"2026-01-01T00:00:00Z"
    }))
    .unwrap();
    assert!(stored.update(update).is_err());
    assert_eq!(stored.options().orchestration_name(), "orch");
    assert_eq!(stored.options().start_at, None);
}

#[test]
fn configuration_round_trip_and_legacy_seconds() {
    let mut options = create(5.0);
    options.start_at = Some(utc(1));
    let restored = round_trip(&ScheduleConfiguration::try_from(options).unwrap());
    assert_eq!(restored.options().schedule_id(), "s1");
    assert_eq!(restored.options().interval(), Duration::from_secs(5));
    assert_eq!(restored.options().start_at, Some(utc(1)));

    let legacy: ScheduleConfiguration = from_value(json!({
        "schedule_id":"s1", "orchestration_name":"orch", "interval_seconds":5.0,
        "start_immediately_if_late":true
    }))
    .unwrap();
    assert_eq!(legacy.options().schedule_id(), "s1");
    assert_eq!(legacy.options().interval(), Duration::from_secs(5));
    assert!(legacy.options().start_immediately_if_late);
}

#[test]
fn dashboard_uses_pascal_case_and_constant_timespans() {
    let payload = to_value(config(3600.0)).unwrap();
    assert_eq!(payload["ScheduleId"], "s1");
    assert_eq!(payload["OrchestrationName"], "orch");
    assert_eq!(payload["Interval"], "01:00:00");
    assert_eq!(payload["StartImmediatelyIfLate"], false);
    assert!(payload.get("interval_seconds").is_none());

    for (millis, text) in [
        (1_000, "00:00:01"),
        (3_600_000, "01:00:00"),
        (93_784_000, "1.02:03:04"),
        (1_500, "00:00:01.5000000"),
        (93_784_123, "1.02:03:04.1230000"),
    ] {
        let interval = Duration::from_millis(millis);
        let stored = to_value(config(interval.as_secs_f64())).unwrap();
        assert_eq!(stored["Interval"], text);
        let decoded: ScheduleConfiguration = from_value(stored).unwrap();
        assert_eq!(decoded.options().interval(), interval);
    }
    for invalid in ["00:00:00.5000000", "12:00", "18446744073709551615.00:00:00"] {
        assert!(
            from_value::<ScheduleConfiguration>(json!({
                "ScheduleId":"s1", "OrchestrationName":"orch", "Interval":invalid
            }))
            .is_err()
        );
    }
}

#[test]
fn stored_input_is_encoded_once_and_null_stays_null() {
    for input in [Some(json!("hello")), Some(json!({"key":"value"})), None] {
        let mut options = create(5.0);
        options.orchestration_input = input.clone();
        let persisted = to_value(ScheduleConfiguration::try_from(options).unwrap()).unwrap();
        match &input {
            Some(Value::String(_)) => assert_eq!(persisted["OrchestrationInput"], r#""hello""#),
            Some(_) => assert!(persisted["OrchestrationInput"].is_string()),
            None => assert_eq!(persisted.get("OrchestrationInput"), Some(&Value::Null)),
        }
        let decoded: ScheduleConfiguration = from_value(persisted).unwrap();
        assert_eq!(decoded.options().orchestration_input, input);
    }
    let raw: ScheduleConfiguration = from_value(json!({
        "schedule_id":"s1", "orchestration_name":"orch", "interval_seconds":5,
        "orchestration_input":"42"
    }))
    .unwrap();
    assert_eq!(raw.options().orchestration_input, Some(json!("42")));
}

#[test]
fn active_state_round_trips_and_describes_the_configuration() {
    let state = ScheduleState {
        status: ScheduleStatus::Active,
        schedule_created_at: Some(utc(1)),
        schedule_configuration: Some(config(5.0)),
        ..Default::default()
    };
    let payload = to_value(&state).unwrap();
    assert_eq!(payload["Status"], 1);
    assert_eq!(payload["ExecutionToken"], state.execution_token);
    assert!(payload.get("status").is_none());

    let restored = round_trip(&state);
    assert_eq!(restored.status, ScheduleStatus::Active);
    assert_eq!(restored.schedule_created_at, Some(utc(1)));
    let nested = restored.schedule_configuration.as_ref().unwrap();
    assert_eq!(nested.options().interval(), Duration::from_secs(5));
    let description = restored.to_description();
    assert_eq!(description.schedule_id, "s1");
    assert_eq!(description.status, ScheduleStatus::Active);
    assert_eq!(description.interval, Some(Duration::from_secs(5)));
}

#[test]
fn nested_configuration_is_a_plain_dashboard_mapping() {
    let state = ScheduleState {
        schedule_configuration: Some(config(5.0)),
        ..Default::default()
    };
    let payload = to_value(&state).unwrap();
    let nested = payload["ScheduleConfiguration"].as_object().unwrap();
    assert_eq!(nested["ScheduleId"], "s1");
    assert_eq!(nested["OrchestrationName"], "orch");
    let wire = serde_json::to_string(&state).unwrap();
    for key in ["__class__", "__module__", "__data__"] {
        assert!(!wire.contains(key));
    }
}

#[test]
fn legacy_state_keeps_the_token_and_rebuilds_its_configuration() {
    let state: ScheduleState = from_value(json!({
        "status":"Active", "execution_token":"token-abc",
        "schedule_configuration":{"schedule_id":"s1","orchestration_name":"orch","interval_seconds":5.0}
    })).unwrap();
    assert_eq!(state.status, ScheduleStatus::Active);
    assert_eq!(state.execution_token, "token-abc");
    assert_eq!(
        state.schedule_configuration.unwrap().options().interval(),
        Duration::from_secs(5)
    );
}

#[test]
fn missing_and_refreshed_tokens_are_fresh() {
    let mut state = ScheduleState::default();
    let original = state.execution_token.clone();
    state.refresh_execution_token();
    assert_ne!(state.execution_token, original);
    let restored: ScheduleState = from_value(json!({"Status":1})).unwrap();
    assert!(!restored.execution_token.is_empty());
    assert_eq!(restored.execution_token.len(), 32);
}

#[test]
fn query_bounds_assume_utc_only_for_naive_times() {
    let bounds = ScheduleQuery::new(
        Some(ScheduleTime::Naive(midnight(1))),
        Some(ScheduleTime::Naive(midnight(2))),
    );
    let from = bounds.created_from.unwrap();
    let to = bounds.created_to.unwrap();
    assert_eq!(from, midnight(1).and_utc());
    assert_eq!(to, midnight(2).and_utc());
    assert_eq!(from.offset().local_minus_utc(), 0);
    assert_eq!(to.offset().local_minus_utc(), 0);

    let aware = ScheduleQuery::new(Some(utc(1)), None);
    assert_eq!(aware.created_from.unwrap(), midnight(1).and_utc());
    let absent = ScheduleQuery::default();
    assert_eq!(absent.created_from, None);
    assert_eq!(absent.created_to, None);
}
