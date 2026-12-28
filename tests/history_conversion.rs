//! Retained history checks through the public failure provider and protobuf decoder.
use durabletask::{
    HistoryError, HistoryQuery,
    retained_history::approximate_event_size,
    wire::{
        self, HistoryChunk, HistoryEvent, TaskFailureDetails as Failure,
        history_event::EventType as Event,
    },
};
use prost::Message;
use serde_json::{Value, json};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::BTreeMap,
    hint::black_box,
};

#[test]
fn typed_maps_in_failure_lists() {
    check_properties(|n| {
        let maps = vec![BTreeMap::from([("value", "x".repeat(n))])];
        json!({"nested": maps})
    });
}

#[test]
fn fixed_string_array_in_failures() {
    check_properties(|n| {
        let array = ["x".repeat(n)];
        json!({"value": array})
    });
}

#[test]
fn byte_vector_in_failures() {
    check_properties(|n| {
        let bytes = vec![b'x'; n];
        json!({"value": bytes})
    });
}

#[test]
fn generic_payload_estimate_does_not_allocate() {
    let event = decoded(Event::GenericEvent(wire::GenericEvent {
        data: Some("x".repeat(4096)),
    }));
    let (_, control) = measure(|| black_box(event.clone()));
    assert!(control > 0);
    let (size, allocations) = measure(|| {
        let mut size = 0;
        for _ in 0..100 {
            size = black_box(approximate_event_size(black_box(&event)));
        }
        size
    });
    assert!(size > 4096);
    assert_eq!(allocations, 0);
}

fn decoded(kind: Event) -> HistoryEvent {
    let chunk = HistoryChunk {
        events: vec![HistoryEvent {
            event_type: Some(kind),
            ..Default::default()
        }],
    };
    let mut decoded = HistoryChunk::decode(chunk.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, chunk);
    decoded.events.pop().unwrap()
}

fn carriers(properties: Value) -> [HistoryEvent; 5] {
    let failure = Failure::from_error_with_properties(
        &anyhow::anyhow!("failed"),
        |_| Ok(properties.clone()),
        |warning| panic!("{warning}"),
    );
    // Protobuf numbers are doubles, including list elements supplied as bytes.
    if let Some(bytes) = properties["value"]
        .as_array()
        .filter(|items| items.first().is_some_and(Value::is_number))
    {
        let actual = failure.to_json_properties().unwrap();
        let numbers = actual["value"].as_array().unwrap();
        assert_eq!(numbers.len(), bytes.len());
        for (actual, expected) in numbers.iter().zip(bytes) {
            assert_eq!(actual.as_f64(), expected.as_f64());
        }
    } else {
        assert_eq!(failure.to_json_properties(), Some(properties));
    }
    [
        Event::ExecutionCompleted(wire::ExecutionCompletedEvent {
            failure_details: Some(failure.clone()),
            ..Default::default()
        }),
        Event::TaskFailed(wire::TaskFailedEvent {
            failure_details: Some(failure.clone()),
            ..Default::default()
        }),
        Event::SubOrchestrationInstanceFailed(wire::SubOrchestrationInstanceFailedEvent {
            failure_details: Some(failure.clone()),
            ..Default::default()
        }),
        Event::EntityOperationFailed(wire::EntityOperationFailedEvent {
            request_id: "request".into(),
            failure_details: Some(failure.clone()),
        }),
        Event::HistoryState(wire::HistoryStateEvent {
            orchestration_state: Some(wire::OrchestrationState {
                failure_details: Some(failure),
                ..Default::default()
            }),
        }),
    ]
    .map(decoded)
}

fn check_properties(make: impl Fn(usize) -> Value) {
    let control = HistoryQuery::new("", 0, 2048).unwrap();
    let generous = HistoryQuery::new("", 0, 1_048_576).unwrap();
    for (small, large) in carriers(make(1)).into_iter().zip(carriers(make(4096))) {
        assert!(approximate_event_size(&large) >= approximate_event_size(&small) + 4095);
        let accepted = control
            .collect_retained("instance", [small.clone()])
            .unwrap();
        assert_eq!(accepted.events, [small]);
        for bytes in [1024, 2048] {
            let error = HistoryQuery::new("", 0, bytes)
                .unwrap()
                .collect_retained("instance", [large.clone()])
                .unwrap_err();
            assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
        }
        let accepted = generous
            .collect_retained("instance", [large.clone()])
            .unwrap();
        assert_eq!(accepted.events, [large]);
    }
}

// Only this integration binary uses the counter. Other harness threads cannot
// contribute to a measurement. Constant, destructor-free TLS avoids recursion.
thread_local! {
    static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) };
}

struct CountingSystem;
#[global_allocator]
static ALLOCATOR: CountingSystem = CountingSystem;

// SAFETY: All memory operations delegate to System with the original layout.
// Default realloc and alloc_zeroed use these same methods. Counting cannot unwind.
unsafe impl GlobalAlloc for CountingSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| {
            if let Some(n) = count.get() {
                count.set(Some(n.saturating_add(1)));
            }
        });
        // SAFETY: The caller supplies the valid nonzero layout required by GlobalAlloc.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: System allocated this block with the same layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn measure<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    ALLOCATIONS.set(Some(0));
    let result = operation();
    (result, ALLOCATIONS.replace(None).unwrap())
}
