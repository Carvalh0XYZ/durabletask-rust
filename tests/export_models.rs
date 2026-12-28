//! Port of durabletask-python tests/durabletask/extensions/history_export/test_models.py.

use chrono::{DateTime, NaiveDate, Utc};
use durabletask::{export_models::*, wire::OrchestrationStatus as Status};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, from_value, json, to_value};

fn utc(day: u32, hour: u32, minute: u32) -> DateTime<Utc> {
    NaiveDate::from_ymd_opt(2025, 1, day)
        .unwrap()
        .and_hms_opt(hour, minute, 0)
        .unwrap()
        .and_utc()
}

fn start() -> ExportTime {
    utc(1, 0, 0).into()
}

fn end() -> ExportTime {
    utc(2, 0, 0).into()
}

fn options() -> ExportJobCreationOptions {
    ExportJobCreationOptions::new(
        ExportMode::Batch,
        ExportFilter::new(start(), Some(end())),
        ExportDestination::new("exports", Some("run-1".into())).unwrap(),
    )
}

fn config() -> ExportJobConfiguration {
    options().try_into().unwrap()
}

fn round_trip<T: Serialize + DeserializeOwned>(model: &T) -> T {
    serde_json::from_str(&serde_json::to_string(model).unwrap()).unwrap()
}

fn rejects(options: ExportJobCreationOptions, reason: &str) {
    let wire = to_value(&options).unwrap();
    let error = ExportJobConfiguration::try_from(options).unwrap_err();
    assert!(error.to_string().contains(reason), "{error}");
    let error = from_value::<ExportJobConfiguration>(wire).unwrap_err();
    assert!(error.to_string().contains(reason), "{error}");
}

#[test]
fn destination_requires_a_nonempty_container() {
    assert!(ExportDestination::new("", None).is_err());
    assert!(from_value::<ExportDestination>(json!({"container":""})).is_err());
}

#[test]
fn batch_defaults_match_the_public_contract() {
    let cfg = config();
    let settings = cfg.options();
    assert_eq!(settings.mode, ExportMode::Batch);
    assert_eq!(settings.filter.completed_time_to, Some(end()));
    assert_eq!(settings.format.kind, ExportFormatKind::JsonlGzip);
    assert_eq!(settings.format.schema_version, "1.0");
    assert_eq!(settings.max_instances_per_batch, 100);
    assert_eq!(settings.max_parallel_exports, 32);

    let mut wire = to_value(&cfg).unwrap();
    assert_eq!(
        wire["format"],
        json!({"kind":"JsonlGzip", "schema_version":"1.0"})
    );
    wire["format"] = Value::Null;
    assert_eq!(
        from_value::<ExportJobConfiguration>(wire.clone()).unwrap(),
        cfg
    );
    wire["format"] = json!({});
    assert!(from_value::<ExportJobConfiguration>(wire).is_err());
}

#[test]
fn batch_and_continuous_windows_are_distinct() {
    let mut batch = options();
    batch.filter.completed_time_to = None;
    rejects(batch, "completed_time_to");

    let mut continuous = options();
    continuous.mode = ExportMode::Continuous;
    rejects(continuous.clone(), "continuous mode");
    continuous.filter.completed_time_to = None;
    let tail = ExportJobConfiguration::try_from(continuous).unwrap();
    assert_eq!(round_trip(&tail), tail);

    for (from, to) in [(end(), start()), (start(), start())] {
        let mut batch = options();
        batch.filter = ExportFilter::new(from, Some(to));
        rejects(batch, "strictly greater");
    }
}

#[test]
fn batch_limits_and_parallelism_are_checked_on_both_paths() {
    for count in [0, 1001] {
        let mut opts = options();
        opts.max_instances_per_batch = count;
        rejects(opts, "max_instances_per_batch");
    }
    for count in [1, 1000] {
        let mut opts = options();
        opts.max_instances_per_batch = count;
        assert!(ExportJobConfiguration::try_from(opts).is_ok());
    }
    let mut opts = options();
    opts.max_parallel_exports = 0;
    rejects(opts, "max_parallel_exports");
}

#[test]
fn default_and_explicit_terminal_filters_are_distinct() {
    let mut filter = ExportFilter::new(start(), Some(end()));
    assert_eq!(
        filter.effective_runtime_status(),
        &[Status::Completed, Status::Failed, Status::Terminated]
    );
    assert!(!filter.effective_runtime_status().contains(&Status::Running));
    assert_eq!(
        to_value(&filter).unwrap().get("runtime_status"),
        Some(&Value::Null)
    );

    filter.runtime_status = Some(vec![Status::Completed]);
    assert_eq!(filter.effective_runtime_status(), &[Status::Completed]);
    filter.runtime_status = Some(vec![]);
    assert!(round_trip(&filter).effective_runtime_status().is_empty());

    for status in [
        Status::Running,
        Status::Pending,
        Status::Suspended,
        Status::ContinuedAsNew,
    ] {
        let mut opts = options();
        opts.filter.runtime_status = Some(vec![status]);
        rejects(opts, "terminal statuses");
    }
}

#[test]
fn configuration_preserves_explicit_format_destination_and_limits() {
    let mut opts = options();
    opts.filter.runtime_status = Some(vec![Status::Completed, Status::Failed]);
    opts.destination = ExportDestination::new("c", Some("p".into())).unwrap();
    opts.format = ExportFormat {
        kind: ExportFormatKind::Json,
        schema_version: "1.0".into(),
    };
    opts.max_instances_per_batch = 25;
    let cfg = ExportJobConfiguration::try_from(opts).unwrap();
    assert_eq!(
        to_value(&cfg).unwrap(),
        json!({
            "mode":"Batch",
            "filter":{
                "completed_time_from":"2025-01-01T00:00:00+00:00",
                "completed_time_to":"2025-01-02T00:00:00+00:00",
                "runtime_status":[1,3]
            },
            "destination":{"container":"c","prefix":"p"},
            "format":{"kind":"Json","schema_version":"1.0"},
            "max_instances_per_batch":25,
            "max_parallel_exports":32
        })
    );
    assert_eq!(round_trip(&cfg), cfg);
}

#[test]
fn filter_assumes_utc_for_naive_values_and_converts_offsets() {
    let naive = NaiveDate::from_ymd_opt(2025, 1, 1)
        .unwrap()
        .and_hms_opt(12, 0, 0)
        .unwrap();
    let filter = ExportFilter::new(naive.into(), Some(end()));
    let restored = round_trip(&filter);
    assert_eq!(restored.completed_time_from.utc(), naive.and_utc());

    let offset: ExportFilter = from_value(json!({
        "completed_time_from":"2025-01-01T14:00:00+02:00",
        "completed_time_to":"2025-01-02T00:00:00.123Z"
    }))
    .unwrap();
    let wire = to_value(offset).unwrap();
    assert_eq!(wire["completed_time_from"], "2025-01-01T12:00:00+00:00");
    assert_eq!(
        wire["completed_time_to"],
        "2025-01-02T00:00:00.123000+00:00"
    );
}

#[test]
fn checkpoint_and_failure_preserve_cursor_attempt_and_reason() {
    let checkpoint = ExportCheckpoint {
        last_instance_key: Some("abc|xyz".into()),
    };
    assert_eq!(
        to_value(&checkpoint).unwrap(),
        json!({"last_instance_key":"abc|xyz"})
    );
    assert_eq!(round_trip(&checkpoint), checkpoint);

    let failure = ExportFailure {
        instance_id: "i1".into(),
        reason: "boom".into(),
        attempt_count: 3,
        last_attempt: end(),
    };
    assert_eq!(
        to_value(&failure).unwrap(),
        json!({
            "instance_id":"i1","reason":"boom","attempt_count":3,
            "last_attempt":"2025-01-02T00:00:00+00:00"
        })
    );
    assert_eq!(round_trip(&failure), failure);
}

#[test]
fn description_from_new_state_has_identity_and_empty_progress() {
    let created = utc(2, 0, 5);
    let state = ExportJobState::new(config(), created.into(), Some("orch-1".into()));
    let desc = ExportJobDescription::from_state_dict("job-1", to_value(state).unwrap()).unwrap();
    assert_eq!(desc.job_id, "job-1");
    assert_eq!(desc.status, ExportJobStatus::Active);
    assert_eq!(desc.created_at.utc(), created);
    assert_eq!(desc.last_modified_at.utc(), created);
    assert_eq!(desc.orchestrator_instance_id.as_deref(), Some("orch-1"));
    assert_eq!(desc.scanned_instances, 0);
    assert_eq!(desc.exported_instances, 0);
    assert_eq!(desc.failed_instances, 0);
    assert_eq!(desc.last_error, None);
    assert_eq!(desc.config.options().mode, ExportMode::Batch);
    assert_eq!(desc.checkpoint.last_instance_key, None);
    assert!(desc.failures.is_empty());
}

#[test]
fn state_checks_its_schema_without_type_metadata() {
    let state = ExportJobState::new(config(), end(), None);
    let mut wire = to_value(&state).unwrap();
    assert_eq!(wire["schema_version"], STATE_SCHEMA_VERSION);
    assert_eq!(wire["schema_version"], "1.0");
    assert_eq!(wire["status"], "Active");
    assert!(wire.get("__class__").is_none());
    assert!(wire.get("__type__").is_none());
    assert_eq!(from_value::<ExportJobState>(wire.clone()).unwrap(), state);

    wire["schema_version"] = json!("99.0");
    let error = from_value::<ExportJobState>(wire.clone()).unwrap_err();
    assert!(error.to_string().contains("schema_version"));
    wire.as_object_mut().unwrap().remove("schema_version");
    assert_eq!(from_value::<ExportJobState>(wire).unwrap(), state);
}

#[test]
fn state_keeps_failures_and_resumed_progress() {
    let failure = ExportFailure {
        instance_id: "i".into(),
        reason: "r".into(),
        attempt_count: 1,
        last_attempt: end(),
    };
    let mut state = ExportJobState::new(config(), end(), None);
    state.failures.push(failure.clone());
    assert_eq!(round_trip(&state).failures, vec![failure]);

    state.status = ExportJobStatus::Failed;
    state.scanned_instances = 7;
    state.exported_instances = 6;
    state.failed_instances = 1;
    state.checkpoint.last_instance_key = Some("abc|xyz".into());
    state.last_checkpoint_time = Some(end());
    state.last_error = Some("boom".into());
    assert_eq!(round_trip(&state), state);
}

#[test]
fn writes_protobuf_ordinals_and_accepts_legacy_names_in_current_state() {
    let mut opts = options();
    opts.filter.runtime_status = Some(vec![Status::Completed, Status::Failed]);
    let cfg = ExportJobConfiguration::try_from(opts).unwrap();
    let wire = to_value(cfg).unwrap();
    assert_eq!(wire["filter"]["runtime_status"], json!([1, 3]));
    let restored: ExportJobConfiguration = from_value(wire).unwrap();
    assert_eq!(
        restored.options().filter.runtime_status.as_deref(),
        Some([Status::Completed, Status::Failed].as_slice())
    );

    let mut opts = options();
    opts.filter.runtime_status = Some(vec![Status::Completed]);
    let state = ExportJobState::new(opts.try_into().unwrap(), end(), None);
    let mut data = to_value(state).unwrap();
    for labels in [json!(["COMPLETED"]), json!(["1"])] {
        data["config"]["filter"]["runtime_status"] = labels;
        let restored: ExportJobState = from_value(data.clone()).unwrap();
        assert_eq!(
            restored.config.options().filter.runtime_status.as_deref(),
            Some([Status::Completed].as_slice())
        );
    }
    data["config"]["filter"]["runtime_status"] = json!([999]);
    assert!(from_value::<ExportJobState>(data).is_err());
}
