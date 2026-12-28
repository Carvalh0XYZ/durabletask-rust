//! Export history interoperability with durabletask-python.
use anyhow::Result;
use durabletask::{
    export_client::ExportError,
    export_encoding::{
        EXPORT_EXCEPTION_BASES, TRANSITIONS, assert_valid_transition, content_encoding_for,
        content_type_for, event_to_dict, file_extension_for, is_valid_transition,
        orchestration_state_to_dict, python_failure, serialize_history,
    },
    export_models::{
        ExportFormat, ExportFormatKind as Kind,
        ExportJobStatus::{Active, Completed, Failed, Pending},
    },
    wire::{
        ExecutionCompletedEvent, ExecutionStartedEvent, HistoryEvent, OrchestrationState,
        OrchestrationStatus, OrchestratorStartedEvent, TaskCompletedEvent, TaskFailureDetails,
        TaskScheduledEvent, history_event::EventType as Event,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Command, Stdio},
};

fn format(kind: Kind) -> ExportFormat {
    ExportFormat {
        kind,
        ..Default::default()
    }
}

fn time() -> Timestamp {
    Timestamp {
        seconds: 1_735_787_045,
        nanos: 0,
    }
}

fn event(event_id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(kind),
        timestamp: Some(time()),
    }
}

fn sample() -> Vec<HistoryEvent> {
    vec![
        event(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
        event(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "MyOrch".into(),
                input: Some(r#""hello""#.into()),
                ..Default::default()
            }),
        ),
        event(
            1,
            Event::TaskScheduled(TaskScheduledEvent {
                name: "MyActivity".into(),
                input: Some("42".into()),
                ..Default::default()
            }),
        ),
        event(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: 1,
                result: Some("43".into()),
            }),
        ),
        event(
            -1,
            Event::ExecutionCompleted(ExecutionCompletedEvent {
                orchestration_status: OrchestrationStatus::Completed.into(),
                result: Some(r#""done""#.into()),
                ..Default::default()
            }),
        ),
    ]
}

// An independent decoder checks both the deflate boundaries and the CRC trailer.
fn lines(bytes: &[u8]) -> Result<Vec<Value>> {
    let mut child = Command::new("gzip")
        .arg("-dc")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take().unwrap();
    let output = std::thread::scope(|scope| {
        let writer = scope.spawn(move || input.write_all(bytes));
        let output = child.wait_with_output();
        writer.join().unwrap()?;
        output
    })?;
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout)?;
    assert!(text.ends_with('\n'));
    Ok(text
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<_>>()?)
}

#[test]
fn export_headers_follow_the_python_archive_format() {
    let json = format(Kind::Json);
    let compressed = format(Kind::JsonlGzip);
    assert_eq!(content_type_for(&json), "application/json");
    assert_eq!(content_encoding_for(&json), None);
    assert_eq!(file_extension_for(&json), ".json");
    assert_eq!(content_type_for(&compressed), "application/x-ndjson");
    assert_eq!(content_encoding_for(&compressed), Some("gzip"));
    assert_eq!(file_extension_for(&compressed), ".jsonl.gz");
    assert!(serde_json::from_str::<ExportFormat>(r#"{"kind":"bogus"}"#).is_err());
}

#[test]
fn event_identity_and_nested_failure_fields_are_json_safe() -> Result<()> {
    let mut started = event(0, Event::OrchestratorStarted(OrchestratorStartedEvent {}));
    started.timestamp = Some(Timestamp {
        seconds: 1_735_689_600,
        nanos: 0,
    });
    assert_eq!(
        event_to_dict(&started)?,
        json!({
            "event_type": "OrchestratorStartedEvent", "event_id": 0, "timestamp":"2025-01-01T00:00:00+00:00"
        })
    );
    let mut failed = event(
        -1,
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Failed.into(),
            failure_details: Some(TaskFailureDetails {
                error_message: "boom".into(),
                error_type: "RuntimeError".into(),
                stack_trace: Some("trace".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    );
    failed.timestamp = started.timestamp;
    let row = event_to_dict(&failed)?;
    assert_eq!(
        row["failure_details"],
        json!({
            "message":"boom", "error_type":"RuntimeError","stack_trace":"trace","inner_failure":null,"properties":null
        })
    );
    let wire = serialize_history(&[failed], "fail-1", &format(Kind::Json), None)?;
    let doc: Value = serde_json::from_slice(&wire)?;
    assert_eq!(doc["events"][0], row);
    Ok(())
}

#[test]
fn ordered_history_round_trips_in_both_deterministic_envelopes() -> Result<()> {
    let events = sample();
    let json = format(Kind::Json);
    let compressed = format(Kind::JsonlGzip);
    let plain = serialize_history(&events, "inst-1", &json, None)?;
    assert_eq!(plain, serialize_history(&events, "inst-1", &json, None)?);
    let doc: Value = serde_json::from_slice(&plain)?;
    assert_eq!(doc["instance_id"], "inst-1");
    assert_eq!(doc["schema_version"], "1.0");
    assert!(doc.get("metadata").is_none());
    let rows = doc["events"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0]["event_type"], "OrchestratorStartedEvent");
    assert_eq!(rows[1]["input"], r#""hello""#);
    assert_eq!(rows[2]["name"], "MyActivity");
    assert_eq!(rows[3]["result"], "43");
    assert_eq!(rows[4]["event_type"], "ExecutionCompletedEvent");
    let gzip = serialize_history(&events, "inst-2", &compressed, None)?;
    assert_eq!(
        gzip,
        serialize_history(&events, "inst-2", &compressed, None)?
    );
    assert_eq!(&gzip[4..8], &[0; 4]);
    let records = lines(&gzip)?;
    assert_eq!(records.len(), 6);
    assert_eq!(
        records[0],
        json!({"instance_id":"inst-2","kind":"metadata","schema_version":"1.0"})
    );
    assert_eq!(&records[1..], rows.as_slice());
    Ok(())
}

fn state() -> OrchestrationState {
    OrchestrationState {
        instance_id: "inst-meta".into(),
        name: "MyOrch".into(),
        orchestration_status: OrchestrationStatus::Completed.into(),
        created_timestamp: Some(time()),
        last_updated_timestamp: Some(time()),
        input: Some(r#""hello""#.into()),
        output: Some(r#""done""#.into()),
        ..Default::default()
    }
}

#[test]
fn empty_history_keeps_literal_state_metadata_in_the_document_or_first_line() -> Result<()> {
    let md = orchestration_state_to_dict(&state())?;
    assert_eq!(
        md,
        json!({
            "instance_id":"inst-meta", "name":"MyOrch", "runtime_status":"COMPLETED",
            "created_at":"2025-01-02T03:04:05+00:00","last_updated_at":"2025-01-02T03:04:05+00:00",
            "serialized_input":r#""hello""#, "serialized_output":r#""done""#,
            "serialized_custom_status":null, "failure_details":null
        })
    );
    let metadata = md.as_object();
    let plain = serialize_history(&[], "inst-meta", &format(Kind::Json), metadata)?;
    let doc: Value = serde_json::from_slice(&plain)?;
    assert_eq!(doc["events"], json!([]));
    assert_eq!(doc["metadata"], md);
    let compressed = serialize_history(&[], "inst-meta", &format(Kind::JsonlGzip), metadata)?;
    let header = lines(&compressed)?;
    assert_eq!(header.len(), 1);
    assert_eq!(header[0]["kind"], "metadata");
    assert_eq!(header[0]["metadata"], md);
    Ok(())
}

#[test]
fn state_failure_properties_survive_all_three_levels() -> Result<()> {
    let frame = |message: &str, kind: &str, code: &str, inner: Option<TaskFailureDetails>| {
        TaskFailureDetails {
            error_message: message.into(),
            error_type: kind.into(),
            properties: [("code".into(), code.to_owned().into())].into(),
            inner_failure: inner.map(Box::new),
            ..Default::default()
        }
    };
    let inner = frame("inner", "KeyError", "INNER", None);
    let middle = frame("middle", "ValueError", "MIDDLE", Some(inner));
    let mut outer = frame("boom", "RuntimeError", "OUTER", Some(middle));
    outer.stack_trace = Some("trace".into());
    let mut value = state();
    value.failure_details = Some(outer);
    let metadata = orchestration_state_to_dict(&value)?;
    assert_eq!(
        metadata["failure_details"],
        json!({
            "message":"boom", "error_type":"RuntimeError","stack_trace":"trace","properties":{"code":"OUTER"},
            "inner_failure":{"message":"middle","error_type":"ValueError","stack_trace":null,"properties":{"code":"MIDDLE"},
                "inner_failure":{"message":"inner","error_type":"KeyError","stack_trace":null,"properties":{"code":"INNER"},"inner_failure":null}}
        })
    );
    Ok(())
}

#[test]
fn large_unicode_record_survives_gzip_boundaries_and_schema_override() -> Result<()> {
    let mut fmt = format(Kind::JsonlGzip);
    fmt.schema_version = "1.1".into();
    let payload = "a\n雪😀".repeat(20_000);
    let events = [event(
        3,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 1,
            result: Some(payload.clone()),
        }),
    )];
    let records = lines(&serialize_history(&events, "é", &fmt, None)?)?;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["schema_version"], "1.1");
    assert_eq!(records[1]["result"], payload);
    Ok(())
}

#[test]
fn python_lifecycle_allows_revival_and_repeated_failure_only_on_the_right_edges() -> Result<()> {
    assert_valid_transition("create", None, Active, None)?;
    for operation in [
        "create",
        "commit_checkpoint",
        "mark_completed",
        "mark_failed",
        "frobnicate",
    ] {
        for from in [
            None,
            Some(Active),
            Some(Completed),
            Some(Failed),
            Some(Pending),
        ] {
            for to in [Active, Completed, Failed, Pending] {
                let expected = matches!(
                    (operation, from, to),
                    ("create", None | Some(Completed | Failed), Active)
                        | ("commit_checkpoint", Some(Active), Active | Failed)
                        | ("mark_completed", Some(Active), Completed)
                        | ("mark_failed", Some(Active | Failed), Failed)
                );
                assert_eq!(
                    is_valid_transition(operation, from, to),
                    expected,
                    "{operation} {from:?} -> {to:?}"
                );
                assert_eq!(
                    assert_valid_transition(operation, from, to, Some("job-x")).is_ok(),
                    expected
                );
            }
        }
    }
    for &(operation, from, to) in TRANSITIONS {
        assert!(!operation.is_empty());
        assert!(is_valid_transition(operation, from, to));
    }
    Ok(())
}

fn matches_exception(failure: &TaskFailureDetails, name: &str) -> bool {
    failure.is_python_exception(name, EXPORT_EXCEPTION_BASES)
}

#[test]
fn invalid_transition_retains_job_and_both_statuses_across_the_failure_boundary() {
    let error = assert_valid_transition("mark_completed", Some(Failed), Completed, Some("job-x"))
        .unwrap_err();
    assert!(
        matches!(error, ExportError::InvalidTransition {ref job_id,ref operation,from:Some(Failed),to:Some(Completed)}
        if job_id=="job-x" && operation=="mark_completed")
    );
    let err = assert_valid_transition("create", Some(Active), Active, Some("j")).unwrap_err();
    assert!(err.to_string().contains("Active"));
    assert!(err.to_string().contains("create"));
    let failure = python_failure(&err);
    assert_eq!(failure.to_json_properties().unwrap()["job_id"], "j");
    assert!(matches_exception(&failure, "builtins.ValueError"));
    assert!(!matches_exception(&failure, "builtins.LookupError"));
    assert!(matches_exception(
        &failure,
        "durabletask.extensions.history_export.exceptions.ExportJobError"
    ));
}

#[test]
fn job_errors_preserve_lookup_and_base_identity() {
    let missing = python_failure(&ExportError::NotFound("j2".into()));
    assert!(missing.error_message.contains("j2"));
    assert_eq!(missing.to_json_properties().unwrap()["job_id"], "j2");
    assert!(matches_exception(&missing, "builtins.LookupError"));
    assert!(matches_exception(
        &missing,
        "durabletask.extensions.history_export.exceptions.ExportJobError"
    ));
    let base = python_failure(&ExportError::Validation {
        job_id: "abc".into(),
        message: "boom".into(),
    });
    assert_eq!(base.error_message, "boom");
    assert_eq!(base.to_json_properties().unwrap()["job_id"], "abc");
    assert!(base.is_error_type("ExportJobError"));
}
