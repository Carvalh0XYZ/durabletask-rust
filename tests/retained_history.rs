//! Behavioral cases from durabletask-go/internal/historyconv/query_test.go.

use durabletask::{
    HistoryError, HistoryQuery,
    retained_history::{add_size, approximate_event_size, multiply_size},
    wire::{self, HistoryEvent, TaskFailureDetails as Failure, history_event::EventType as Event},
};
use prost_types::{ListValue, Struct, Value, value::Kind};
use std::ops::ControlFlow;

fn event(kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(kind),
        ..Default::default()
    }
}

fn start(id: &str) -> wire::ExecutionStartedEvent {
    wire::ExecutionStartedEvent {
        orchestration_instance: Some(wire::OrchestrationInstance {
            instance_id: "instance".into(),
            execution_id: Some(id.into()),
        }),
        ..Default::default()
    }
}

fn started(id: &str) -> HistoryEvent {
    event(Event::ExecutionStarted(start(id)))
}

fn generic(data: &str) -> HistoryEvent {
    event(Event::GenericEvent(wire::GenericEvent {
        data: Some(data.into()),
    }))
}

fn state(metadata: wire::OrchestrationState) -> HistoryEvent {
    event(Event::HistoryState(wire::HistoryStateEvent {
        orchestration_state: Some(metadata),
    }))
}

fn task(failure: Failure) -> HistoryEvent {
    event(Event::TaskFailed(wire::TaskFailedEvent {
        failure_details: Some(failure),
        ..Default::default()
    }))
}

fn completed(failure: Failure) -> HistoryEvent {
    event(Event::ExecutionCompleted(wire::ExecutionCompletedEvent {
        failure_details: Some(failure),
        ..Default::default()
    }))
}

fn value(kind: Kind) -> Value {
    Value { kind: Some(kind) }
}

fn object(key: &str, item: Value) -> Value {
    value(Kind::StructValue(Struct {
        fields: [(key.into(), item)].into(),
    }))
}

fn list(values: Vec<Value>) -> Value {
    value(Kind::ListValue(ListValue { values }))
}

fn nested(key: &str, data: &str) -> Value {
    list(vec![
        value(Kind::NullValue(0)),
        value(Kind::BoolValue(true)),
        value(Kind::NumberValue(1.0)),
        object(key, value(Kind::StringValue(data.into()))),
    ])
}

#[track_caller]
fn rejects(query: &HistoryQuery, events: impl IntoIterator<Item = HistoryEvent>) {
    let error = query.collect_retained("instance", events).unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
}

#[track_caller]
fn oversized(event: HistoryEvent) {
    assert!(approximate_event_size(&event) > 4096);
    rejects(&HistoryQuery::new("", 0, 1024).unwrap(), [event]);
}

fn failure_cases() -> [Failure; 6] {
    let large = "x".repeat(4096);
    [
        Failure {
            error_type: large.clone(),
            ..Default::default()
        },
        Failure {
            error_message: large.clone(),
            ..Default::default()
        },
        Failure {
            stack_trace: Some(large.clone()),
            ..Default::default()
        },
        Failure {
            inner_failure: Some(Box::new(Failure {
                stack_trace: Some(large.clone()),
                ..Default::default()
            })),
            ..Default::default()
        },
        Failure {
            properties: [(large.clone(), value(Kind::NullValue(0)))].into(),
            ..Default::default()
        },
        Failure {
            properties: [("nested".into(), nested("value", &large))].into(),
            ..Default::default()
        },
    ]
}

#[test]
fn execution_failure_content() {
    for failure in failure_cases() {
        oversized(completed(failure));
    }
}

#[test]
fn task_failure_content() {
    for failure in failure_cases() {
        oversized(task(failure));
    }
}

#[test]
fn sub_orchestration_failure_content() {
    for failure in failure_cases() {
        oversized(event(Event::SubOrchestrationInstanceFailed(
            wire::SubOrchestrationInstanceFailedEvent {
                failure_details: Some(failure),
                ..Default::default()
            },
        )));
    }
}

#[test]
fn entity_failure_content() {
    for failure in failure_cases() {
        oversized(event(Event::EntityOperationFailed(
            wire::EntityOperationFailedEvent {
                request_id: String::new(),
                failure_details: Some(failure),
            },
        )));
    }
}

#[test]
fn history_state_failure_content() {
    for failure in failure_cases() {
        oversized(state(wire::OrchestrationState {
            failure_details: Some(failure),
            ..Default::default()
        }));
    }
}

#[test]
fn history_state_content() {
    let large = || "x".repeat(4096);
    for record in [
        wire::OrchestrationState {
            input: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            output: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            custom_status: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            name: large(),
            ..Default::default()
        },
        wire::OrchestrationState {
            version: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            instance_id: large(),
            ..Default::default()
        },
        wire::OrchestrationState {
            execution_id: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            parent_instance_id: Some(large()),
            ..Default::default()
        },
        wire::OrchestrationState {
            tags: [(large(), "value".into())].into(),
            ..Default::default()
        },
        wire::OrchestrationState {
            tags: [("key".into(), large())].into(),
            ..Default::default()
        },
    ] {
        oversized(state(record));
    }
}

#[test]
fn parent_identity_content() {
    let large = || "x".repeat(4096);
    for parent in [
        wire::ParentInstanceInfo {
            name: Some(large()),
            ..Default::default()
        },
        wire::ParentInstanceInfo {
            version: Some(large()),
            ..Default::default()
        },
        wire::ParentInstanceInfo {
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: large(),
                execution_id: None,
            }),
            ..Default::default()
        },
        wire::ParentInstanceInfo {
            orchestration_instance: Some(wire::OrchestrationInstance {
                instance_id: String::new(),
                execution_id: Some(large()),
            }),
            ..Default::default()
        },
    ] {
        oversized(event(Event::ExecutionStarted(
            wire::ExecutionStartedEvent {
                parent_instance: Some(parent.clone()),
                ..start("execution")
            },
        )));
        oversized(event(Event::ExecutionRewound(
            wire::ExecutionRewoundEvent {
                parent_instance: Some(parent),
                ..Default::default()
            },
        )));
    }
}

#[test]
#[allow(deprecated)] // Older histories retain the span ID.
fn trace_content() {
    let large = || "x".repeat(4096);
    for trace in [
        wire::TraceContext {
            trace_parent: large(),
            ..Default::default()
        },
        wire::TraceContext {
            trace_state: Some(large()),
            ..Default::default()
        },
        wire::TraceContext {
            span_id: large(),
            ..Default::default()
        },
    ] {
        oversized(event(Event::ExecutionStarted(
            wire::ExecutionStartedEvent {
                parent_trace_context: Some(trace.clone()),
                ..start("execution")
            },
        )));
        oversized(event(Event::TaskScheduled(wire::TaskScheduledEvent {
            parent_trace_context: Some(trace.clone()),
            ..Default::default()
        })));
        oversized(event(Event::SubOrchestrationInstanceCreated(
            wire::SubOrchestrationInstanceCreatedEvent {
                parent_trace_context: Some(trace.clone()),
                ..Default::default()
            },
        )));
        oversized(event(Event::ExecutionRewound(
            wire::ExecutionRewoundEvent {
                parent_trace_context: Some(trace),
                ..Default::default()
            },
        )));
    }
}

const GIB: usize = 1_073_741_824;

#[test]
fn retained_size_arithmetic_saturates() {
    let cap = GIB + 1;
    let max = usize::MAX;
    assert_eq!(add_size(cap, max), cap);
    assert_eq!(add_size(max, max), cap);
    assert_eq!(add_size(512, max), cap);
    assert_eq!(add_size(GIB, 1), cap);
    assert_eq!(add_size(GIB - 1, 1), GIB);
    assert_eq!(multiply_size(max, max), cap);
    assert_eq!(multiply_size(max, 16), cap);
    assert_eq!(multiply_size(max, 0), 0);
    assert_eq!(multiply_size(0, max), 0);
    assert_eq!(multiply_size(4, 16), 64);
}

fn chain(depth: usize) -> Failure {
    (1..depth).fold(Failure::default(), |inner, _| Failure {
        inner_failure: Some(Box::new(inner)),
        ..Default::default()
    })
}

#[test]
fn maximum_failure_depth() {
    let events = [task(chain(32))];
    let history = HistoryQuery::new("", 0, 4096)
        .unwrap()
        .collect_retained("instance", events.clone())
        .unwrap();
    assert_eq!(history.events, events);
}

fn rejects_at_maximum(failure: Failure) {
    let failed = task(failure);
    assert_eq!(approximate_event_size(&failed), GIB + 1);
    let query = HistoryQuery::new("", 0, 1_073_741_824).unwrap();
    rejects(&query, [generic("small"), failed]);
}

#[test]
fn deep_failure() {
    rejects_at_maximum(chain(33));
}

#[test]
fn deep_property() {
    let mut item = value(Kind::StringValue("value".into()));
    for _ in 0..128 {
        item = object("nested", list(vec![item]));
    }
    rejects_at_maximum(Failure {
        properties: [("value".into(), item)].into(),
        ..Default::default()
    });
}

#[test]
fn empty_list_still_owns_reserved_storage() {
    oversized(task(Failure {
        properties: [("value".into(), list(Vec::with_capacity(4096)))].into(),
        ..Default::default()
    }));
}

#[test]
fn exact_budget_and_event_count() {
    let events = [
        started("execution"),
        completed(Failure {
            error_type: "failure".into(),
            error_message: "message".into(),
            inner_failure: Some(Box::new(Failure {
                stack_trace: Some("stack".into()),
                ..Default::default()
            })),
            properties: [("nested".into(), nested("key", "value"))].into(),
            ..Default::default()
        }),
        state(wire::OrchestrationState {
            input: Some("input".into()),
            output: Some("output".into()),
            custom_status: Some("status".into()),
            ..Default::default()
        }),
    ];
    let size = i64::try_from(events.iter().map(approximate_event_size).sum::<usize>()).unwrap();
    assert!(size < 4096);
    let history = HistoryQuery::new("", 0, size)
        .unwrap()
        .collect_retained("instance", events.clone())
        .unwrap();
    assert_eq!(history.events, events);
    assert_eq!(history.execution_id.as_deref(), Some("execution"));
    rejects(&HistoryQuery::new("", 0, size - 1).unwrap(), events.clone());
    rejects(&HistoryQuery::new("", 2, 0).unwrap(), events);
}

#[test]
fn successful_execution_selection() {
    for (requested, events, observed) in [
        ("A", vec![started("A")], Some("A")),
        ("A", vec![started("A"), started("A")], Some("A")),
        ("", vec![], None),
        ("", vec![generic("value")], None),
        ("", vec![generic("value"), started("A")], Some("A")),
    ] {
        let history = HistoryQuery::new(requested, 0, 0)
            .unwrap()
            .collect_retained("instance", events.clone())
            .unwrap();
        assert_eq!(history.execution_id.as_deref(), observed);
        assert_eq!(history.events, events);
    }
}

#[test]
fn execution_mismatch_and_messages() {
    let mismatch = r#"history execution ID "B" does not match requested execution "A""#;
    let conflict = r#"history contains conflicting execution IDs "A" and "B""#;
    let missing = "history ExecutionStarted event is missing an execution ID";
    let absent = r#"history is missing an ExecutionStarted event for requested execution "A""#;
    for (requested, events, message) in [
        ("A", vec![started("B")], mismatch),
        ("A", vec![started("A"), started("B")], mismatch),
        ("", vec![started("A"), started("B")], conflict),
        ("A", vec![], absent),
        ("A", vec![generic("value")], absent),
        ("A", vec![started("")], missing),
        ("", vec![started("")], missing),
        (
            "A",
            vec![event(Event::ExecutionStarted(Default::default()))],
            missing,
        ),
        ("A", vec![started("A"), started("")], missing),
    ] {
        let error = HistoryQuery::new(requested, 0, 0)
            .unwrap()
            .collect_retained("instance", events)
            .unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&HistoryError::ExecutionMismatch));
        assert_eq!(error.to_string(), message);
    }
}

#[test]
fn rejects_nil_event() {
    let error = HistoryQuery::new("", 0, 0)
        .unwrap()
        .collect_retained("instance", [None::<HistoryEvent>])
        .unwrap_err();
    assert!(error.to_string().contains("nil"));
}

#[test]
fn handler_failure_survives_ignored_stop() {
    let mut calls = 0;
    let error = HistoryQuery::new("execution", 0, 0)
        .unwrap()
        .stream_retained(
            "instance",
            |send| {
                for _ in 0..2 {
                    assert_eq!(send(Some(started("execution"))), ControlFlow::Break(()));
                }
                Ok(())
            },
            |_| {
                calls += 1;
                Err(std::io::Error::other("destination failed").into())
            },
        )
        .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().to_string(),
        "destination failed"
    );
}

#[test]
fn check_for_missing_start_after_delivery() {
    let mut called = false;
    let error = HistoryQuery::new("execution", 0, 0)
        .unwrap()
        .stream_retained(
            "instance",
            |send| {
                let first = event(Event::OrchestratorStarted(Default::default()));
                assert_eq!(send(Some(first)), ControlFlow::Continue(()));
                Ok(())
            },
            |_| {
                called = true;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(called);
    assert_eq!(error.downcast_ref(), Some(&HistoryError::ExecutionMismatch));
    assert_eq!(
        error.to_string(),
        r#"history is missing an ExecutionStarted event for requested execution "execution""#
    );
}

#[test]
fn retained_budget_includes_the_envelope() {
    let payload = generic(&"x".repeat(4096));
    assert_eq!(approximate_event_size(&payload), 4615);
    rejects(&HistoryQuery::new("", 0, 4614).unwrap(), [payload]);
}

#[test]
fn source_failure_precedes_final_identity_check() {
    let error = HistoryQuery::new("execution", 0, 0)
        .unwrap()
        .stream_retained("instance", |_| anyhow::bail!("source failed"), |_| Ok(()))
        .unwrap_err();
    assert_eq!(error.to_string(), "source failed");
}

struct Responses(std::vec::IntoIter<Result<wire::HistoryChunk, tonic::Status>>);

impl durabletask::streamed_history::HistoryStream for Responses {
    async fn next_chunk(&mut self) -> Result<Option<wire::HistoryChunk>, tonic::Status> {
        self.0.next().transpose()
    }
}

fn chunk(event: HistoryEvent) -> wire::HistoryChunk {
    wire::HistoryChunk {
        events: vec![event],
    }
}

#[tokio::test]
async fn retained_client_accounts_for_nested_failures_and_state() -> anyhow::Result<()> {
    let large = "x".repeat(4096);
    let failure = Failure {
        inner_failure: Some(Box::new(Failure {
            properties: [("nested".into(), nested("value", &large))].into(),
            ..Default::default()
        })),
        ..Default::default()
    };
    let query = HistoryQuery::new("", 0, 1024)?;
    for item in [
        completed(failure.clone()),
        task(failure.clone()),
        event(Event::SubOrchestrationInstanceFailed(
            wire::SubOrchestrationInstanceFailedEvent {
                failure_details: Some(failure.clone()),
                ..Default::default()
            },
        )),
        event(Event::EntityOperationFailed(
            wire::EntityOperationFailedEvent {
                request_id: String::new(),
                failure_details: Some(failure.clone()),
            },
        )),
        state(wire::OrchestrationState {
            failure_details: Some(failure),
            ..Default::default()
        }),
        state(wire::OrchestrationState {
            input: Some(large.clone()),
            ..Default::default()
        }),
        state(wire::OrchestrationState {
            output: Some(large.clone()),
            ..Default::default()
        }),
        state(wire::OrchestrationState {
            custom_status: Some(large),
            ..Default::default()
        }),
    ] {
        let error = query
            .read_retained_with("instance", async |request| {
                assert!(!request.for_work_item_processing);
                assert_eq!(request.instance_id, "instance");
                Ok(Responses(vec![Ok(chunk(item))].into_iter()))
            })
            .await
            .unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
    }
    Ok(())
}

#[tokio::test]
async fn retained_client_limits_across_chunks_and_requires_successful_eof() -> anyhow::Result<()> {
    let first = started("A");
    let second = generic("body");
    let budget = (approximate_event_size(&first) + approximate_event_size(&second)) as i64;
    let read = async |events, bytes| {
        HistoryQuery::new("A", events, bytes)?
            .read_retained_with("instance", async |request| {
                assert_eq!(request.execution_id.as_deref(), Some("A"));
                Ok(Responses(
                    vec![Ok(chunk(first.clone())), Ok(chunk(second.clone()))].into_iter(),
                ))
            })
            .await
    };
    for result in [read(1, budget).await, read(2, budget - 1).await] {
        assert_eq!(
            result.unwrap_err().downcast_ref(),
            Some(&HistoryError::LimitExceeded)
        );
    }
    let snapshot = read(2, budget).await?;
    assert_eq!(snapshot.execution_id.as_deref(), Some("A"));
    assert_eq!(snapshot.events, [first.clone(), second]);
    let error = HistoryQuery::new("A", 2, budget)?
        .read_retained_with("instance", async |_| {
            Ok(Responses(
                vec![
                    Ok(chunk(first)),
                    Err(tonic::Status::aborted("stream interrupted")),
                ]
                .into_iter(),
            ))
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Aborted
    );
    Ok(())
}
