// Microsoft durabletask-go/api/failure_test.go and durabletask-python/tests/durabletask/test_failure_details.py.
use durabletask::{failure_details::InvalidArgument, wire::TaskFailureDetails};
use prost::Message;
use serde_json::json;
use std::{error::Error, io, ptr};

fn failure(name: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: name.into(),
        error_message: "boom".into(),
        ..Default::default()
    }
}

#[test]
fn chain_lookup_keeps_display_and_retry_local() {
    let details = TaskFailureDetails {
        error_type: "Outer".into(),
        error_message: "outer failed".into(),
        inner_failure: Some(Box::new(TaskFailureDetails {
            error_type: "ActivityTaskNotFound".into(),
            error_message: "missing".into(),
            is_non_retriable: true,
            ..Default::default()
        })),
        ..Default::default()
    };

    let bytes = details.encode_to_vec();
    let decoded = TaskFailureDetails::decode(bytes.as_slice()).unwrap();

    assert_eq!(decoded.to_string(), "Outer: outer failed");
    assert!(decoded.is_caused_by(&["ActivityTaskNotFound"]));
    assert!(!decoded.is_non_retriable);
    assert!(decoded.inner_failure.as_ref().unwrap().is_non_retriable);
    assert!(!decoded.is_error_type("ActivityTaskNotFound"));
}

#[test]
fn invalid_argument_retains_original_cause() {
    let cause = anyhow::Error::new(io::Error::other("bad value"));
    let original = ptr::from_ref(cause.downcast_ref::<io::Error>().unwrap());

    let err: Box<dyn Error + Send + Sync> = Box::new(InvalidArgument::from(cause));

    assert!(err.is::<InvalidArgument>());
    let source = err.source().unwrap().downcast_ref::<io::Error>().unwrap();
    assert_eq!(ptr::from_ref(source), original);
    assert_eq!(source.to_string(), "bad value");
    assert_eq!(err.to_string(), "invalid argument: bad value");
}

#[test]
fn frame_matches_qualified_and_bare_names() {
    let details = failure("builtins.ValueError");

    assert!(details.is_error_type("builtins.ValueError"));
    assert!(details.is_error_type("ValueError"));
    assert!(!details.is_error_type("KeyError"));
    assert!(!details.is_caused_by(&["ValueError"]));
    assert!(failure("ValueError").is_error_type("builtins.ValueError"));
    assert!(!failure("pkg_a.Foo").is_error_type("pkg_b.Foo"));
}

#[test]
fn empty_name_never_matches_a_frame() {
    let details = failure("");

    assert!(!details.is_error_type("ValueError"));
    assert!(!details.is_error_type("builtins.ValueError"));
    assert!(!details.is_error_type(""));
    assert!(!failure("builtins.ValueError").is_error_type(""));
    assert_eq!(details.to_string(), "boom");
}

#[test]
fn properties_round_trip_for_each_cause() {
    let error = anyhow::Error::msg("inner").context("outer");
    let details = TaskFailureDetails::from_error_with_properties(
        &error,
        |cause| {
            Ok(json!({
                "message": cause.to_string(),
                "number": 1.5,
                "nested": {"enabled": true, "items": [null, 2]},
            }))
        },
        |warning| panic!("{warning}"),
    );

    let bytes = details.encode_to_vec();
    let result = TaskFailureDetails::decode(bytes.as_slice()).unwrap();

    assert_eq!(
        result.to_json_properties(),
        Some(json!({
            "message": "outer",
            "number": 1.5,
            "nested": {"enabled": true, "items": [null, 2.0]},
        }))
    );
    let inner = result.inner_failure.unwrap();
    assert_eq!(inner.error_message, "inner");
    assert_eq!(inner.to_json_properties().unwrap()["message"], "inner");
}

#[test]
fn provider_error_does_not_mask_failure() {
    let mut warnings = String::new();
    let details = TaskFailureDetails::from_error_with_properties(
        &anyhow::Error::msg("original"),
        |_| Err(anyhow::Error::msg("provider failed")),
        |warning| warnings.push_str(warning),
    );

    assert_eq!(details.error_message, "original");
    assert!(details.properties.is_empty());
    assert!(warnings.contains("ExceptionPropertiesProvider failed"));
}

#[test]
fn invalid_properties_do_not_mask_failure() {
    let mut warnings = String::new();
    let details = TaskFailureDetails::from_error_with_properties(
        &anyhow::Error::msg("original"),
        |_| Ok(json!(["invalid"])),
        |warning| warnings.push_str(warning),
    );

    assert_eq!(details.error_message, "original");
    assert!(details.properties.is_empty());
    assert!(warnings.contains("ExceptionPropertiesProvider returned invalid properties"));
}

// Python workers can supply their already loaded exception hierarchy. Names
// carried in failure messages must never trigger module imports.
#[test]
fn python_exception_types_follow_only_known_subclasses() {
    let types = [
        ("builtins.Exception", "builtins.ValueError"),
        ("builtins.Exception", "builtins.OSError"),
        ("builtins.OSError", "builtins.FileNotFoundError"),
        (
            "builtins.ValueError",
            "durabletask.worker.OrchestratorNotRegisteredError",
        ),
        ("builtins.Exception", "example.BaseError"),
        ("example.BaseError", "example.DerivedError"),
    ];
    let value = "builtins.ValueError";
    let os = "builtins.OSError";
    let file = "builtins.FileNotFoundError";
    let missing = "durabletask.worker.OrchestratorNotRegisteredError";
    let derived = failure("example.DerivedError");
    for name in [
        "example.DerivedError",
        "example.BaseError",
        "builtins.Exception",
    ] {
        assert!(derived.is_python_exception(name, &types));
    }
    assert!(!derived.is_python_exception("builtins.KeyError", &types));
    assert!(!failure("example.BaseError").is_python_exception("example.DerivedError", &types));
    assert!(failure(value).is_python_exception(value, &types));
    assert!(failure(file).is_python_exception(file, &types));
    assert!(failure(file).is_python_exception(os, &types));
    assert!(!failure(file).is_python_exception(value, &types));
    assert!(failure(missing).is_python_exception(missing, &types));
    assert!(failure(missing).is_python_exception(value, &types));
    assert!(failure("ValueError").is_python_exception(value, &types));
    assert!(failure("FileNotFoundError").is_python_exception(os, &types));
    for stored in ["", "other.ValueError"] {
        assert!(!failure(stored).is_python_exception(value, &types));
        assert!(!failure(stored).is_error_type(value));
    }
    assert!(!failure("").is_error_type("ValueError"));
    let mut outer = failure("other.ValueError");
    outer.inner_failure = Some(Box::new(failure(value)));
    assert!(!outer.is_python_exception(value, &[(value, os), (os, value)]));
    assert!(!outer.is_python_exception("ValueError", &types));
}

fn round_trip_failure(details: TaskFailureDetails) -> TaskFailureDetails {
    let state = durabletask::wire::OrchestrationState {
        failure_details: Some(details),
        ..Default::default()
    };
    durabletask::wire::OrchestrationState::decode(state.encode_to_vec().as_slice())
        .unwrap()
        .failure_details
        .unwrap()
}

#[test]
fn python_failure_properties_survive_task_and_state() {
    use durabletask::failure_properties::DurableError;
    let captured = TaskFailureDetails::from_error_with_properties(
        &anyhow::anyhow!("boom"),
        |error| {
            Ok(
                json!({"message":error.to_string(),"number":1.5,"nested":{"enabled":true,"items":[null,2]}}),
            )
        },
        |error| panic!("{error}"),
    );
    let task = DurableError::TaskFailed {
        name: "child".into(),
        id: 7,
        details: Box::new(captured.clone()),
    };
    let DurableError::TaskFailed { details, .. } = task else {
        unreachable!()
    };
    let props = details.to_json_properties().unwrap();
    assert_eq!(props["message"], "boom");
    assert_eq!(
        round_trip_failure(captured).to_json_properties().unwrap(),
        props
    );
}

use durabletask::dispatch_recovery::Exception;

fn child(base: bool, message: String, note: String) -> Exception {
    if base {
        Exception::unexpected("builtins.BaseException", &message, "")
    } else {
        Exception::ordinary("builtins.ValueError", &message, "")
    }
    .with_note(&note)
}

fn diagnostic(group: Exception, base: bool) -> String {
    let details = group
        .with_note("group note")
        .details_with(|_| Ok(serde_json::Value::Null));
    assert_eq!(
        details.error_type,
        if base {
            "builtins.BaseExceptionGroup"
        } else {
            "builtins.ExceptionGroup"
        }
    );
    assert!(details.inner_failure.is_none());
    let trace = details.stack_trace.as_ref().unwrap().clone();
    assert!(trace.contains("group note"));
    assert_eq!(
        round_trip_failure(details).stack_trace.as_deref(),
        Some(trace.as_str())
    );
    trace
}

#[test]
fn python_failure_group_limits_siblings_and_their_notes() {
    for base in [false, true] {
        for count in [15, 20] {
            let children = (0..count)
                .map(|i| {
                    child(
                        base && i == 0,
                        format!("child-{i:02}"),
                        format!("note-{i:02}"),
                    )
                })
                .collect();
            let group = Exception::group("wide group", children);
            let trace = diagnostic(group, base);
            for i in 0..count {
                for prefix in ["child", "note"] {
                    assert_eq!(trace.contains(&format!("{prefix}-{i:02}")), i < 15);
                }
            }
            assert_eq!(trace.contains("more exceptions"), count > 15);
            assert_eq!(trace.contains("and 5 more exceptions"), count > 15);
        }
    }
}

#[test]
fn python_failure_group_keeps_leaf_at_depth_limit() {
    for base in [false, true] {
        for depth in [10, 11, 13] {
            let mut node = child(base, "deep leaf".into(), "leaf note".into());
            for i in (1..depth).rev() {
                node = Exception::group(&format!("level-{i:02}"), vec![node]);
            }
            let trace = diagnostic(Exception::group("deep group", vec![node]), base);
            assert!(trace.contains("level-09"));
            assert!(!trace.contains("level-10"));
            assert_eq!(trace.contains("max_group_depth is 10"), depth > 10);
            assert_eq!(trace.contains("deep leaf"), depth == 10);
            assert_eq!(trace.contains("leaf note"), depth == 10);
        }
    }
}
