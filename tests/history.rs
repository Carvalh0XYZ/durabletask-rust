// Microsoft durabletask-go/api/history_test.go and client/client_grpc_history_test.go.
use durabletask::{
    HistoryError, HistoryQuery,
    wire::{history_event::EventType as Event, *},
};

#[test]
fn limits() {
    let q = HistoryQuery::new("", 0, 0).unwrap();
    assert_eq!(q.max_events(), 100_000);
    assert_eq!(q.max_bytes(), 64 * 1024 * 1024);
    for (count, bytes) in [(-1, 0), (1_000_001, 0), (0, -1), (0, 1_073_741_825)] {
        assert!(matches!(
            HistoryQuery::new("", count, bytes),
            Err(HistoryError::InvalidArgument)
        ));
    }
}

fn started(id: Option<&str>) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(Event::ExecutionStarted(ExecutionStartedEvent {
            orchestration_instance: id.map(|key| OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some(key.into()),
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn data() -> HistoryEvent {
    HistoryEvent {
        event_type: Some(Event::GenericEvent(GenericEvent {
            data: Some("value".into()),
        })),
        ..Default::default()
    }
}

#[test]
fn identity() {
    let a = || started(Some("A"));
    let b = || started(Some("B"));
    for (requested, events, expected) in [
        ("A", vec![a()], Some("A")),
        ("A", vec![b()], None),
        ("A", vec![a(), b()], None),
        ("", vec![a(), b()], None),
        ("A", vec![a(), a()], Some("A")),
        ("A", vec![], None),
        ("A", vec![data()], None),
        ("A", vec![started(Some(""))], None),
        ("A", vec![started(None)], None),
        ("", vec![started(Some(""))], None),
        ("", vec![], Some("")),
        ("", vec![data()], Some("")),
        ("", vec![a()], Some("A")),
    ] {
        let q = HistoryQuery::new(requested, 0, 0).unwrap();
        assert_eq!(
            q.request("instance")
                .unwrap()
                .execution_id
                .as_deref()
                .unwrap_or_default(),
            requested
        );
        let chunks = events.iter().cloned().map(|event| HistoryChunk {
            events: vec![event],
        });
        let snapshot = q.collect(chunks);
        if let Some(id) = expected {
            let snapshot = snapshot.unwrap();
            assert_eq!(snapshot.execution_id.as_deref().unwrap_or_default(), id);
            assert_eq!(snapshot.events, events);
        } else {
            assert!(matches!(snapshot, Err(HistoryError::ExecutionMismatch)));
        }
    }
}

#[test]
fn limit_before_mismatch() {
    let q = HistoryQuery::new("A", 1, 0).unwrap();
    let result = q.collect([HistoryChunk {
        events: vec![data(), started(Some("B"))],
    }]);
    assert!(matches!(result, Err(HistoryError::LimitExceeded)));
}

#[test]
fn byte_limit() {
    let q = HistoryQuery::new("", 0, 1).unwrap();
    assert!(matches!(
        q.collect([HistoryChunk {
            events: vec![data()]
        }]),
        Err(HistoryError::LimitExceeded)
    ));
}
