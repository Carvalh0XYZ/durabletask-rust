//! Go export job options: windows, filters, defaults, wire shape and submission.
use anyhow::{Result, bail};
use chrono::{DateTime, TimeDelta, Utc};
use durabletask::{
    EntityId,
    export_client::{
        ExportBackend, ExportError, ExportHistoryClient, ExportJobQuery, ExportWorker,
        options::{
            GoExportDefaults, GoExportOptions, MAX_CREATION_CLOCK_SKEW, TERMINAL_STATUSES,
            is_terminal_status,
        },
        snapshot::GoExportFilter,
    },
    export_models::{
        ExportDestination, ExportFormat, ExportFormatKind, ExportJobStatus, ExportMode, ExportTime,
    },
    wire::{
        CreateInstanceRequest, EntityMetadata, OrchestrationState, OrchestrationStatus as Status,
        QueryEntitiesRequest, QueryEntitiesResponse,
    },
};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};

const NONTERMINAL: [Status; 5] = [
    Status::Running,
    Status::Pending,
    Status::Suspended,
    Status::ContinuedAsNew,
    Status::Canceled,
];

/// Accept every submission and serve one fixed entity row.
#[derive(Default)]
struct Hub {
    starts: Vec<CreateInstanceRequest>,
    row: Option<EntityMetadata>,
}

impl ExportBackend for Hub {
    async fn start_export(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.starts.push(request);
        Ok("operation".into())
    }
    async fn wait_export(&mut self, _: &str, _: Duration) -> Result<OrchestrationState> {
        Ok(OrchestrationState {
            orchestration_status: Status::Completed.into(),
            ..Default::default()
        })
    }
    async fn read_export(&mut self, _: &EntityId) -> Result<Option<EntityMetadata>> {
        Ok(self.row.clone())
    }
    async fn query_exports(&mut self, _: QueryEntitiesRequest) -> Result<QueryEntitiesResponse> {
        Ok(QueryEntitiesResponse {
            entities: self.row.iter().cloned().collect(),
            ..Default::default()
        })
    }
    async fn signal_export(&mut self, _: &EntityId, _: &str, _: Option<Value>) -> Result<()> {
        bail!("unexpected signal")
    }
    async fn terminate_export(&mut self, _: &str, _: Option<Value>) -> Result<()> {
        bail!("unexpected termination")
    }
    async fn purge_export(&mut self, _: &str) -> Result<()> {
        bail!("unexpected purge")
    }
}

fn at(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

/// A window with nanosecond bounds, which Go keeps and [ExportTime] truncates.
fn batch() -> GoExportOptions {
    GoExportOptions {
        job_id: "job-1".into(),
        mode: Some(ExportMode::Batch),
        completed_time_from: Some(at("2024-03-01T10:00:00.123456789Z")),
        completed_time_to: Some(at("2024-03-02T10:00:00.987654321Z")),
        ..Default::default()
    }
}

fn continuous() -> GoExportOptions {
    GoExportOptions {
        job_id: "job-1".into(),
        mode: Some(ExportMode::Continuous),
        ..Default::default()
    }
}

#[track_caller]
fn rejected<T: std::fmt::Debug>(result: Result<T, ExportError>, id: &str, text: &str) {
    match result.unwrap_err() {
        ExportError::Validation { job_id, message } => {
            assert_eq!(job_id, id, "{message}");
            assert!(message.contains(text), "{message:?} does not name {text:?}");
        }
        other => panic!("expected a validation error, got {other:?}"),
    }
}

#[track_caller]
fn rejected_any(error: &anyhow::Error, id: &str, text: &str) {
    match error.downcast_ref::<ExportError>() {
        Some(ExportError::Validation { job_id, message }) => {
            assert_eq!(job_id, id, "{message}");
            assert!(message.contains(text), "{message:?} does not name {text:?}");
        }
        other => panic!("expected a validation error, got {other:?}"),
    }
}

#[test]
fn a_batch_keeps_its_exact_window_and_receives_every_default() -> Result<()> {
    let mut options = batch();
    options.job_id.clear();
    options.destination = Some(ExportDestination::new("test-container", None)?);
    let job = options.normalize()?;
    assert!(!job.job_id.is_empty());
    assert_eq!(
        job.runtime_status,
        [Status::Completed, Status::Failed, Status::Terminated]
    );
    assert_eq!(job.mode, Some(ExportMode::Batch));
    assert_eq!(job.completed_time_from, options.completed_time_from);
    assert_eq!(job.completed_time_to, options.completed_time_to);
    assert_eq!(job.destination, options.destination);
    assert_eq!(job.max_instances_per_batch, 100);
    let format = job.format.unwrap();
    assert_eq!(format.kind, ExportFormatKind::JsonlGzip);
    assert_eq!(format.schema_version, "1.0");
    Ok(())
}

#[test]
fn reversed_empty_and_future_windows_are_rejected() {
    let mut reversed = batch();
    std::mem::swap(
        &mut reversed.completed_time_from,
        &mut reversed.completed_time_to,
    );
    rejected(
        reversed.normalize(),
        "job-1",
        "must be greater than CompletedTimeFrom (2024-03-02T10:00:00.987654321Z)",
    );
    let mut empty = batch();
    empty.completed_time_to = empty.completed_time_from;
    rejected(
        empty.normalize(),
        "job-1",
        "must be greater than CompletedTimeFrom",
    );
    let mut future = batch();
    let tomorrow = DateTime::<Utc>::from(SystemTime::now()) + TimeDelta::days(1);
    future.completed_time_to = Some(tomorrow);
    rejected(future.normalize(), "job-1", "cannot be in the future");
}

#[test]
fn the_clock_tolerance_is_bounded_and_only_relaxes_a_batch_end() -> Result<()> {
    assert_eq!(MAX_CREATION_CLOCK_SKEW, Duration::from_secs(300));
    let now = at("2024-04-01T12:00:00Z");
    let ending = |time| {
        let mut options = batch();
        options.completed_time_to = Some(time);
        options
    };
    // The bound itself is accepted, and the next instant is not.
    ending(now).normalize_at(now, Duration::ZERO)?;
    for ahead in [TimeDelta::nanoseconds(1), TimeDelta::seconds(1)] {
        rejected(
            ending(now + ahead).normalize_at(now, Duration::ZERO),
            "job-1",
            "cannot be in the future",
        );
    }
    for ahead in [1, 150, 300] {
        let end = now + TimeDelta::seconds(ahead);
        let job = ending(end).normalize_at(now, MAX_CREATION_CLOCK_SKEW)?;
        assert_eq!(job.completed_time_to, Some(end));
    }
    rejected(
        ending(now + TimeDelta::seconds(301)).normalize_at(now, MAX_CREATION_CLOCK_SKEW),
        "job-1",
        "cannot be in the future",
    );
    let job = continuous().normalize_at(now, MAX_CREATION_CLOCK_SKEW)?;
    assert_eq!(job.completed_time_from, Some(now));
    Ok(())
}

#[test]
fn a_continuous_job_starts_now_unless_told_and_never_has_an_end() -> Result<()> {
    let before = DateTime::<Utc>::from(SystemTime::now());
    let job = continuous().normalize()?;
    let after = DateTime::<Utc>::from(SystemTime::now());
    let start = job.completed_time_from.unwrap();
    assert!(before <= start && start <= after);
    assert_eq!(job.completed_time_to, None);

    let mut explicit = continuous();
    explicit.completed_time_from = batch().completed_time_from;
    assert_eq!(
        explicit.normalize()?.completed_time_from,
        batch().completed_time_from
    );
    explicit.completed_time_to = batch().completed_time_to;
    rejected(
        explicit.normalize(),
        "job-1",
        "CompletedTimeTo is not allowed for Continuous export mode",
    );
    Ok(())
}

#[test]
fn unset_and_unknown_modes_and_formats_never_become_a_default() {
    let mut unset = batch();
    unset.mode = None;
    rejected(unset.normalize(), "job-1", "invalid export mode 0");
    rejected(ExportMode::try_from(999_i64), "", "invalid export mode 999");
    rejected(
        ExportFormatKind::try_from(7_i64),
        "",
        "invalid export format kind 7",
    );
    for (field, value, text) in [
        ("Mode", json!(999), "invalid export mode 999"),
        (
            "Format",
            json!({"Kind":7,"SchemaVersion":"1.0"}),
            "invalid export format kind 7",
        ),
    ] {
        let mut wire = serde_json::to_value(batch()).unwrap();
        wire[field] = value;
        let error = serde_json::from_value::<GoExportOptions>(wire).unwrap_err();
        assert!(error.to_string().contains(text), "{error}");
    }
}

#[test]
fn format_names_ignore_case_and_ordinals_select_the_same_kinds() -> Result<()> {
    let decode = |kind: Value| {
        serde_json::from_value::<GoExportOptions>(json!({"Format":{"Kind":kind}}))
            .map(|options| options.format.unwrap().kind)
    };
    for kind in [json!("Jsonl"), json!("jsonl"), json!(0)] {
        assert_eq!(decode(kind)?, ExportFormatKind::JsonlGzip);
    }
    for kind in [json!("Json"), json!("JSON"), json!(1)] {
        assert_eq!(decode(kind)?, ExportFormatKind::Json);
    }
    for kind in [json!("csv"), json!(7), json!({}), Value::Null] {
        assert!(decode(kind.clone()).is_err(), "{kind}");
    }
    assert!(ExportFormatKind::try_from(9_i64).is_err());
    for (kind, name) in [
        (ExportFormatKind::JsonlGzip, "Jsonl"),
        (ExportFormatKind::Json, "Json"),
    ] {
        let mut options = batch();
        options.format = Some(ExportFormat {
            kind,
            schema_version: "1.0".into(),
        });
        assert_eq!(serde_json::to_value(options)?["Format"]["Kind"], name);
    }
    Ok(())
}

#[test]
fn a_custom_format_survives_and_only_a_blank_schema_is_filled() -> Result<()> {
    for (given, expected) in [("2.0", "2.0"), ("", "1.0")] {
        let mut options = batch();
        options.format = Some(ExportFormat {
            kind: ExportFormatKind::Json,
            schema_version: given.into(),
        });
        let format = options.normalize()?.format.unwrap();
        assert_eq!(format.kind, ExportFormatKind::Json);
        assert_eq!(format.schema_version, expected);
    }
    Ok(())
}

#[test]
fn batch_size_zero_means_one_hundred_and_other_values_stay_in_range() -> Result<()> {
    let sized = |size| {
        let mut options = batch();
        options.max_instances_per_batch = size;
        options.normalize()
    };
    for size in [i64::MIN, -1, 1001, 2000] {
        rejected(
            sized(size),
            "job-1",
            "MaxInstancesPerBatch must be between 1 and 1000",
        );
    }
    for size in [1, 100, 500, 1000] {
        assert_eq!(sized(size)?.max_instances_per_batch, size);
    }
    assert_eq!(sized(0)?.max_instances_per_batch, 100);
    Ok(())
}

#[test]
fn only_terminal_statuses_pass_and_an_empty_filter_selects_all_of_them() -> Result<()> {
    let terminal = [Status::Completed, Status::Failed, Status::Terminated];
    let filtered = |statuses: Vec<Status>| {
        let mut options = batch();
        options.runtime_status = statuses;
        options.normalize()
    };
    for status in NONTERMINAL {
        // A valid neighbour must not hide the rejected status.
        for statuses in [vec![status], vec![Status::Completed, status]] {
            rejected(
                filtered(statuses),
                "job-1",
                "terminal orchestration statuses only",
            );
        }
    }
    assert_eq!(filtered(terminal.to_vec())?.runtime_status, terminal);
    assert_eq!(filtered(Vec::new())?.runtime_status, terminal);
    // Go decodes a missing, a null and an empty list to the same defaults.
    for statuses in [Value::Null, json!([])] {
        let mut wire = serde_json::to_value(batch())?;
        wire["RuntimeStatus"] = statuses;
        let options: GoExportOptions = serde_json::from_value(wire)?;
        assert_eq!(options.normalize()?.runtime_status, terminal);
    }
    let mut wire = serde_json::to_value(batch())?;
    wire["RuntimeStatus"] = json!([42]);
    assert!(serde_json::from_value::<GoExportOptions>(wire).is_err());
    Ok(())
}

#[test]
fn a_normalized_filter_is_independent_of_its_source() -> Result<()> {
    let mut options = batch();
    options.runtime_status = vec![Status::Completed];
    let mut job = options.normalize()?;
    job.runtime_status[0] = Status::Failed;
    assert_eq!(options.runtime_status, [Status::Completed]);
    Ok(())
}

#[test]
fn terminal_statuses_use_protobuf_order_and_exclude_every_other_status() {
    assert_eq!(TERMINAL_STATUSES.map(i32::from), [1, 3, 5]);
    let mut copy = TERMINAL_STATUSES;
    copy[0] = Status::Failed;
    assert_ne!(copy[0], TERMINAL_STATUSES[0]);
    assert_eq!(TERMINAL_STATUSES[0], Status::Completed);
    assert!(TERMINAL_STATUSES.into_iter().all(is_terminal_status));
    assert!(!NONTERMINAL.into_iter().any(is_terminal_status));
}

#[test]
fn destinations_must_name_a_container_and_stay_inside_it() -> Result<()> {
    for (container, prefix) in [
        ("container", ""),
        ("my-container", "prefix"),
        ("abc", "a/b/c/"),
        ("a1-b2-c3", ""),
    ] {
        ExportDestination::for_blob(container, prefix)?;
    }
    for (container, prefix, text) in [
        ("", "", "container is required"),
        ("   ", "", "container is required"),
        ("ab", "", "not a valid Azure Blob container name"),
        ("UPPER", "", "not a valid Azure Blob container name"),
        ("-lead", "", "not a valid Azure Blob container name"),
        ("trail-", "", "not a valid Azure Blob container name"),
        ("double--dash", "", "not a valid Azure Blob container name"),
        ("under_score", "", "not a valid Azure Blob container name"),
        ("okc", "/leading", "must not start with '/'"),
        ("okc", "a//b", "must not contain '//'"),
        ("okc", "../escape", "relative path segments"),
        ("okc", "a/./b", "relative path segments"),
        ("okc", "bad\npath", "unsupported character"),
    ] {
        rejected(ExportDestination::for_blob(container, prefix), "", text);
    }
    assert!(ExportDestination::for_blob("a".repeat(63), "").is_ok());
    assert!(ExportDestination::for_blob("a".repeat(64), "").is_err());
    Ok(())
}

#[test]
fn blob_prefixes_have_a_length_limit_and_a_closed_character_set() -> Result<()> {
    let longest = "a".repeat(900);
    for prefix in ["", "a/b/", "..a/b..", longest.as_str()] {
        ExportDestination::for_blob("container", prefix)?;
    }
    let too_long = "a".repeat(901);
    for prefix in [
        "/a", "a//b", "../a", "a/../b", "a/./b", &too_long, "a\tb", "a\\b", "a\0b", "a\rb",
    ] {
        rejected(
            ExportDestination::for_blob("container", prefix),
            "",
            "export destination prefix",
        );
    }
    Ok(())
}

#[test]
fn invalid_identities_and_destinations_name_the_affected_job() -> Result<()> {
    let mut separator = batch();
    separator.job_id = "job@id".into();
    rejected(separator.normalize(), "job@id", "must not contain '@'");

    let mut container = batch();
    container.destination = Some(ExportDestination::new("Invalid_Container", None)?);
    rejected(
        container.normalize(),
        "job-1",
        "is not a valid Azure Blob container name",
    );
    let mut prefix = batch();
    prefix.destination = Some(ExportDestination::new("container", Some("a/../b".into()))?);
    rejected(prefix.normalize(), "job-1", "relative path segments");
    Ok(())
}

#[test]
fn attaching_a_job_id_keeps_an_existing_id_and_other_errors() {
    let failure = |id: &str| ExportError::Validation {
        job_id: id.into(),
        message: "bad".into(),
    };
    rejected::<()>(Err(failure("").with_job_id("job-1")), "job-1", "bad");
    rejected::<()>(
        Err(failure("original").with_job_id("job-1")),
        "original",
        "bad",
    );
    assert!(matches!(
        ExportError::TimedOut("other".into()).with_job_id("job-1"),
        ExportError::TimedOut(id) if id == "other"
    ));
}

#[test]
fn validation_applies_the_normalization_rules() {
    assert!(continuous().validate().is_ok());
    let blank = GoExportOptions::default().validate();
    assert!(matches!(blank, Err(ExportError::Validation { .. })));
}

#[test]
fn creation_options_round_trip_through_the_dotnet_shape() -> Result<()> {
    let mut options = batch();
    options.destination = Some(ExportDestination::for_blob("container", "batch-job-1/")?);
    options.format = Some(ExportFormat::default());
    options.runtime_status = TERMINAL_STATUSES.to_vec();
    options.max_instances_per_batch = 25;
    let wire = serde_json::to_value(&options)?;
    assert_eq!(
        wire,
        json!({
            "JobId":"job-1","Mode":1,
            "CompletedTimeFrom":"2024-03-01T10:00:00.123456789Z",
            "CompletedTimeTo":"2024-03-02T10:00:00.987654321Z",
            "Destination":{"Container":"container","Prefix":"batch-job-1/"},
            "Format":{"Kind":"Jsonl","SchemaVersion":"1.0"},
            "RuntimeStatus":[1,3,5],"MaxInstancesPerBatch":25
        })
    );
    assert_eq!(serde_json::from_value::<GoExportOptions>(wire)?, options);
    assert!(serde_json::from_value::<GoExportOptions>(json!(["job-1", 1])).is_err());
    Ok(())
}

#[test]
fn an_open_window_is_null_and_a_stored_zero_instant_is_unset() -> Result<()> {
    let job = continuous().normalize()?;
    let mut wire = serde_json::to_value(&job)?;
    assert_eq!(wire.get("CompletedTimeTo"), Some(&Value::Null));
    let open: GoExportOptions = serde_json::from_value(wire.clone())?;
    assert_eq!(open.completed_time_to, None);
    // An older writer can store Go's zero time instead of null.
    wire["CompletedTimeTo"] = json!("0001-01-01T00:00:00Z");
    let zero: GoExportOptions = serde_json::from_value(wire)?;
    assert_eq!(zero.normalize()?.completed_time_to, None);
    Ok(())
}

#[test]
fn any_supplied_field_distinguishes_options_from_a_missing_input() -> Result<()> {
    assert!(GoExportOptions::default().is_unset());
    let one = Some(DateTime::<Utc>::UNIX_EPOCH + TimeDelta::seconds(1));
    let base = GoExportOptions::default;
    let supplied = [
        GoExportOptions {
            mode: Some(ExportMode::Batch),
            ..base()
        },
        GoExportOptions {
            job_id: "x".into(),
            ..base()
        },
        GoExportOptions {
            max_instances_per_batch: 1,
            ..base()
        },
        GoExportOptions {
            runtime_status: TERMINAL_STATUSES.to_vec(),
            ..base()
        },
        GoExportOptions {
            format: Some(ExportFormat::default()),
            ..base()
        },
        GoExportOptions {
            destination: Some(ExportDestination::new("c", None)?),
            ..base()
        },
        GoExportOptions {
            completed_time_from: one,
            ..base()
        },
        GoExportOptions {
            completed_time_to: one,
            ..base()
        },
    ];
    for options in supplied {
        assert!(!options.is_unset(), "{options:?}");
    }
    let zero = GoExportOptions {
        completed_time_to: Some(at("0001-01-01T00:00:00Z")),
        ..base()
    };
    assert!(zero.is_unset());
    Ok(())
}

#[test]
fn configuration_needs_a_destination_and_carries_every_setting() -> Result<()> {
    rejected(
        batch().configuration(),
        "job-1",
        "export destination is required",
    );
    let mut options = batch();
    options.destination = Some(ExportDestination::new("container", None)?);
    options.max_instances_per_batch = 42;
    let config = options.normalize()?.configuration()?;
    assert_eq!(config.mode, Some(ExportMode::Batch));
    let filter = config.filter.unwrap();
    assert_eq!(filter.completed_time_from, options.completed_time_from);
    assert_eq!(filter.completed_time_to, options.completed_time_to);
    assert_eq!(filter.runtime_status, Some(vec![1, 3, 5]));
    let destination = config.destination.unwrap();
    assert_eq!(destination.container.as_deref(), Some("container"));
    let format = config.format.unwrap();
    assert_eq!(format.kind, Some(ExportFormatKind::JsonlGzip));
    assert_eq!(format.schema_version.as_deref(), Some("1.0"));
    assert_eq!(config.max_parallel_exports, Some(32));
    assert_eq!(config.max_instances_per_batch, Some(42));
    Ok(())
}

#[test]
fn a_stored_filter_round_trips_with_a_closed_or_open_end() -> Result<()> {
    let mut options = batch();
    options.destination = Some(ExportDestination::new("container", None)?);
    let mut filter = options.normalize()?.configuration()?.filter.unwrap();
    let wire = serde_json::to_value(&filter)?;
    assert_eq!(
        wire,
        json!({
            "CompletedTimeFrom":"2024-03-01T10:00:00.123456789Z",
            "CompletedTimeTo":"2024-03-02T10:00:00.987654321Z",
            "RuntimeStatus":[1,3,5]
        })
    );
    assert_eq!(serde_json::from_value::<GoExportFilter>(wire)?, filter);

    filter.completed_time_to = None;
    filter.runtime_status = None;
    let wire = serde_json::to_value(&filter)?;
    assert_eq!(
        wire,
        json!({
            "CompletedTimeFrom":"2024-03-01T10:00:00.123456789Z","CompletedTimeTo":null
        })
    );
    assert_eq!(serde_json::from_value::<GoExportFilter>(wire)?, filter);
    Ok(())
}

#[test]
fn job_keys_reject_separators_and_control_characters() -> Result<()> {
    let mut hub = Hub::default();
    let mut client = ExportHistoryClient::new(&mut hub);
    for id in ["", "  ", "a\0b", "a\nb", "a\tb", "a\rb", "a@b"] {
        let error = client.job(id).err().expect("an invalid job ID");
        assert!(
            matches!(
                error.downcast_ref::<ExportError>(),
                Some(ExportError::Validation { .. })
            ),
            "{id:?}"
        );
    }
    let long = "a".repeat(128);
    for id in ["job-1", long.as_str()] {
        assert_eq!(client.job(id)?.id(), id);
    }
    Ok(())
}

#[tokio::test]
async fn submission_prefers_explicit_then_client_then_derived_destinations() -> Result<()> {
    let plain = GoExportDefaults::new("container", "")?;
    let prefixed = GoExportDefaults::new(" container ", "client-prefix/")?;
    let explicit = ExportDestination::for_blob("other", "explicit/")?;
    for (mut options, defaults, destination, expected) in [
        (batch(), &plain, None, ("container", "batch-job-1/")),
        (
            continuous(),
            &plain,
            None,
            ("container", "continuous-job-1/"),
        ),
        (batch(), &prefixed, None, ("container", "client-prefix/")),
        (batch(), &prefixed, Some(explicit), ("other", "explicit/")),
    ] {
        options.job_id.clear();
        options.destination = destination;
        let mut hub = Hub::default();
        ExportHistoryClient::new(&mut hub)
            .job("job-1")?
            .create_go(&options, defaults)
            .await?;
        assert_eq!(hub.starts.len(), 1);
        let body: Value = serde_json::from_str(hub.starts[0].input.as_deref().unwrap())?;
        assert_eq!(body["OperationName"], "Create");
        let input = &body["Input"];
        assert_eq!(input["JobId"], "job-1");
        assert_eq!(input["MaxInstancesPerBatch"], 100);
        assert_eq!(
            input["Destination"],
            json!({"Container":expected.0,"Prefix":expected.1})
        );
    }
    Ok(())
}

#[tokio::test]
async fn unusable_defaults_and_mismatched_jobs_fail_before_submission() -> Result<()> {
    rejected(
        GoExportDefaults::new("Bad_Container", ""),
        "",
        "not a valid Azure Blob container name",
    );
    rejected(
        GoExportDefaults::new("container", "/bad"),
        "",
        "must not start with '/'",
    );
    let mut hub = Hub::default();
    let mut client = ExportHistoryClient::new(&mut hub);
    let none = GoExportDefaults::default();
    let error = client.job("job-1")?.create_go(&batch(), &none).await;
    rejected_any(&error.unwrap_err(), "job-1", "GoExportDefaults");
    let error = client.job("job-2")?.create_go(&batch(), &none).await;
    rejected_any(&error.unwrap_err(), "job-2", "does not match");
    let mut client = client.with_worker(ExportWorker::Python);
    let error = client.job("job-1")?.create_go(&batch(), &none).await;
    rejected_any(&error.unwrap_err(), "job-1", "Go worker");
    assert!(hub.starts.is_empty());
    Ok(())
}

fn stored(state: &Value) -> Hub {
    Hub {
        row: Some(EntityMetadata {
            instance_id: "@exportjob@x".into(),
            serialized_state: Some(state.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn job_queries_match_status_and_exclude_both_creation_bounds() -> Result<()> {
    let bound = |text: &str| Some(text.parse::<ExportTime>().unwrap());
    let mut hub = stored(&json!({"Status":1,"CreatedAt":"2024-07-15T12:00:00Z"}));
    let mut client = ExportHistoryClient::new(&mut hub);
    let any = ExportJobQuery::default;
    for (query, matches) in [
        (any(), true),
        (
            ExportJobQuery {
                status: vec![ExportJobStatus::Active],
                ..any()
            },
            true,
        ),
        (
            ExportJobQuery {
                status: vec![ExportJobStatus::Completed],
                ..any()
            },
            false,
        ),
        (
            ExportJobQuery {
                created_from: bound("2024-07-15T11:59:59Z"),
                ..any()
            },
            true,
        ),
        (
            ExportJobQuery {
                created_from: bound("2024-07-15T12:00:00Z"),
                ..any()
            },
            false,
        ),
        (
            ExportJobQuery {
                created_to: bound("2024-07-15T12:00:01Z"),
                ..any()
            },
            true,
        ),
        (
            ExportJobQuery {
                created_to: bound("2024-07-15T12:00:00Z"),
                ..any()
            },
            false,
        ),
    ] {
        let page = client.list_jobs(&query, None).await?;
        assert!(page.unreadable.is_empty());
        assert_eq!(page.jobs.len(), usize::from(matches), "{query:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_description_reports_progress_and_leaves_missing_times_unset() -> Result<()> {
    let time = "2024-06-01T00:00:00Z";
    let mut hub = stored(&json!({
        "Status":3,"CreatedAt":time,"LastModifiedAt":time,"LastCheckpointTime":time,
        "ScannedInstances":5,"ExportedInstances":4,"LastError":"err",
        "OrchestratorInstanceId":"ExportJob-x-run-a","Checkpoint":{"LastInstanceKey":"k"}
    }));
    let job = ExportHistoryClient::new(&mut hub).get_job("x").await?;
    let job = job.expect("a stored job");
    assert_eq!(job.job_id, "x");
    assert_eq!(job.status, ExportJobStatus::Completed);
    for reported in [
        job.created_at,
        job.last_modified_at,
        job.last_checkpoint_time,
    ] {
        assert_eq!(reported, Some(at(time)));
    }
    assert_eq!((job.scanned_instances, job.exported_instances), (5, 4));
    assert_eq!(job.last_error.as_deref(), Some("err"));
    assert_eq!(
        job.orchestrator_instance_id.as_deref(),
        Some("ExportJob-x-run-a")
    );
    let cursor = job.checkpoint.and_then(|c| c.last_instance_key);
    assert_eq!(cursor.as_deref(), Some("k"));

    let mut hub = stored(&json!({"Status":0,"ScannedInstances":0,"ExportedInstances":0}));
    let bare = ExportHistoryClient::new(&mut hub).get_job("x").await?;
    let bare = bare.expect("a sparse job");
    assert_eq!(bare.created_at, None);
    assert_eq!(bare.last_modified_at, None);
    assert_eq!(bare.last_checkpoint_time, None);
    Ok(())
}

#[test]
fn blank_ids_generate_distinct_compact_ids_and_explicit_ids_survive() -> Result<()> {
    for id in ["", "  "] {
        let mut options = batch();
        options.job_id = id.into();
        let first = options.normalize()?.job_id;
        assert_eq!(first.len(), 32);
        assert!(first.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(first, options.normalize()?.job_id);
        assert_eq!(options.job_id, id);
    }
    assert_eq!(batch().normalize()?.job_id, "job-1");
    Ok(())
}

#[test]
fn both_batch_bounds_are_required_even_with_a_valid_other_bound() {
    let mut no_start = batch();
    no_start.completed_time_from = None;
    rejected(
        no_start.normalize(),
        "job-1",
        "CompletedTimeFrom is required",
    );
    let mut no_end = batch();
    no_end.completed_time_to = None;
    rejected(no_end.normalize(), "job-1", "CompletedTimeTo is required");
}

#[test]
fn configuration_preserves_explicit_status_order_and_rechecks_the_destination() -> Result<()> {
    let mut options = batch();
    options.runtime_status = vec![Status::Terminated, Status::Failed, Status::Failed];
    options.destination = Some(ExportDestination::for_blob("container", "")?);
    let mut normalized = options.normalize()?;
    let filter = normalized.configuration()?.filter.unwrap();
    assert_eq!(filter.runtime_status, Some(vec![5, 3, 3]));
    normalized.destination.as_mut().unwrap().prefix = Some("a/../b".into());
    rejected(
        normalized.configuration(),
        "job-1",
        "relative path segments",
    );
    Ok(())
}

#[test]
fn nested_options_require_objects_and_sparse_format_uses_defaults() -> Result<()> {
    for wire in [
        json!({"Format":[1,"2"]}),
        json!({"Destination":["container"]}),
    ] {
        assert!(serde_json::from_value::<GoExportOptions>(wire).is_err());
    }
    let sparse: GoExportOptions = serde_json::from_value(json!({"Mode":2,"Format":{}}))?;
    assert_eq!(sparse.normalize()?.format, Some(ExportFormat::default()));
    Ok(())
}
