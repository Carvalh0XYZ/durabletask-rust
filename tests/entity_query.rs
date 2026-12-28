// Adapted from durabletask-go/client/entity_client_test.go and the pinned
// Python client and internal/client_helpers.py pagination contracts.
use anyhow::Result;
use durabletask::{
    EntityState,
    entity_query::{CleanEntityStorageOptions, CleanupMode, EntityQuery},
    wire::{
        CleanEntityStorageResponse, EntityMetadata, QueryEntitiesRequest, QueryEntitiesResponse,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::json;
use std::future::pending;

fn row(id: &str, state: Option<&str>) -> EntityMetadata {
    EntityMetadata {
        instance_id: id.into(),
        serialized_state: state.map(str::to_owned),
        ..Default::default()
    }
}

fn page(entities: Vec<EntityMetadata>, token: Option<&str>) -> QueryEntitiesResponse {
    QueryEntitiesResponse {
        entities,
        continuation_token: token.map(str::to_owned),
    }
}

fn cleanup(removed: i32, released: i32, token: Option<&str>) -> CleanEntityStorageResponse {
    CleanEntityStorageResponse {
        empty_entities_removed: removed,
        orphaned_locks_released: released,
        continuation_token: token.map(str::to_owned),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn normalizes_only_the_entity_name_and_includes_state_by_default() -> Result<()> {
    for (input, expected) in [
        ("Counter", "@counter"),
        ("@Counter", "@counter"),
        ("Counter@Key", "@counter@Key"),
        ("@Counter@Key", "@counter@Key"),
        ("@İTEM@Key@X", "@İtem@Key@X"),
    ] {
        let query = EntityQuery {
            instance_id_starts_with: Some(input.into()),
            page_size: Some(0),
            ..Default::default()
        };
        query
            .execute(async |req| {
                let wire = QueryEntitiesRequest::decode(req.encode_to_vec().as_slice())?
                    .query
                    .unwrap();
                assert_eq!(wire.instance_id_starts_with.as_deref(), Some(expected));
                assert!(wire.include_state);
                assert!(!wire.include_transient);
                assert_eq!(wire.page_size, None);
                assert_eq!(wire.continuation_token, None);
                Ok(page(vec![], None))
            })
            .await?;
    }
    let query = EntityQuery {
        exclude_state: true,
        ..Default::default()
    };
    let result = query
        .execute(async |req| {
            assert!(!req.query.unwrap().include_state);
            Ok(page(vec![row("@counter@Key", Some("5"))], None))
        })
        .await?;
    let item = &result.entities[0];
    assert_eq!(item.serialized_state, None);
    assert_eq!(item.read_state(false)?, EntityState::Excluded);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_query_fails_before_dispatch() {
    let start = Timestamp {
        seconds: 16,
        nanos: 2,
    };
    for (size, end, message) in [
        (Some(-1), None, "page size"),
        (
            None,
            Some(Timestamp {
                seconds: 15,
                nanos: 2,
            }),
            "start time must not be after end time",
        ),
        (
            None,
            Some(Timestamp { nanos: 1, ..start }),
            "start time must not be after end time",
        ),
        (
            None,
            Some(Timestamp {
                nanos: 1_000_000_000,
                ..start
            }),
            "timestamp",
        ),
        (
            None,
            Some(Timestamp {
                seconds: 253_402_300_800,
                nanos: 0,
            }),
            "timestamp",
        ),
    ] {
        let query = EntityQuery {
            page_size: size,
            last_modified_from: Some(start),
            last_modified_to: end,
            ..Default::default()
        };
        let error = query
            .execute(async |_| panic!("invalid filter dispatched"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn one_page_preserves_opaque_cursor_and_entity_metadata() -> Result<()> {
    let time = Timestamp {
        seconds: 77,
        nanos: 123,
    };
    let query = EntityQuery {
        last_modified_from: Some(time),
        last_modified_to: Some(time),
        include_transient: true,
        page_size: Some(4096),
        continuation_token: Some("  opaque+/= ".into()),
        ..Default::default()
    };
    let result = query
        .execute(async |req| {
            let wire = req.query.unwrap();
            assert_eq!(wire.last_modified_from, Some(time));
            assert_eq!(wire.last_modified_to, Some(time));
            assert_eq!(wire.continuation_token.as_deref(), Some("  opaque+/= "));
            assert_eq!(wire.page_size, Some(4096));
            assert!(wire.include_transient);
            let locked = EntityMetadata {
                locked_by: Some("owner".into()),
                backlog_queue_size: 3,
                last_modified_time: Some(time),
                ..row("@counter@Key@A", Some("0"))
            };
            Ok(page(vec![locked, row("@counter@", None)], Some("0")))
        })
        .await?;
    assert_eq!(result.continuation_token.as_deref(), Some("0"));
    let locked = &result.entities[0];
    assert_eq!(locked.instance_id, "@counter@Key@A");
    assert_eq!(locked.locked_by.as_deref(), Some("owner"));
    assert_eq!(locked.backlog_queue_size, 3);
    assert_eq!(locked.last_modified_time, Some(time));
    assert_eq!(locked.read_state(true)?, EntityState::Value(json!(0)));
    assert_eq!(result.entities[1].read_state(true)?, EntityState::Absent);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn collection_keeps_python_filters_across_empty_and_short_pages() -> Result<()> {
    let from = Timestamp {
        seconds: 41,
        nanos: 10,
    };
    let to = Timestamp {
        seconds: 42,
        nanos: 20,
    };
    let query = EntityQuery {
        instance_id_starts_with: Some("@Example@Key".into()),
        last_modified_from: Some(from),
        last_modified_to: Some(to),
        include_transient: true,
        page_size: Some(2),
        ..Default::default()
    };
    let mut script = [
        (
            None,
            page(vec![row("@example@Key1", Some("false"))], Some("1")),
        ),
        (Some("1"), page(vec![], Some(" +/= "))),
        (
            Some(" +/= "),
            page(vec![row("@example@Key2", Some("null"))], Some("0")),
        ),
    ]
    .into_iter();
    let rows = query
        .execute_all(async |req| {
            let (expected, response) = script.next().expect("read after terminal cursor");
            let wire = req.query.unwrap();
            assert_eq!(
                wire.instance_id_starts_with.as_deref(),
                Some("@Example@Key")
            );
            assert_eq!(wire.continuation_token.as_deref(), expected);
            assert_eq!(wire.page_size, Some(2));
            assert_eq!(wire.last_modified_from, Some(from));
            assert_eq!(wire.last_modified_to, Some(to));
            assert!(wire.include_transient && wire.include_state);
            Ok(response)
        })
        .await?;
    assert_eq!(script.len(), 0);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].read_state(true)?, EntityState::Value(json!(false)));
    assert_eq!(rows[1].read_state(true)?, EntityState::Value(json!(null)));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn collection_rejects_bad_metadata_and_propagates_late_cancellation() {
    for cancel in [false, true] {
        let mut calls = 0;
        let result = EntityQuery::default()
            .execute_all(async |_| {
                calls += 1;
                match calls {
                    1 => Ok(page(vec![row("@counter@a", Some("1"))], Some("b"))),
                    2 if cancel => Err(tonic::Status::cancelled("cancelled by caller").into()),
                    2 => Ok(page(vec![row("invalid", None)], None)),
                    _ => panic!("retried failed query"),
                }
            })
            .await;
        let error = result.unwrap_err();
        assert_eq!(calls, 2);
        if cancel {
            assert_eq!(
                error.downcast_ref::<tonic::Status>().unwrap().code(),
                tonic::Code::Cancelled
            );
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn python_collection_includes_the_last_echoed_page_but_rejects_a_cycle() -> Result<()> {
    let query = EntityQuery::default();
    let mut tokens = ["a", "a"].into_iter();
    let rows = query
        .execute_all(async |_| {
            let token = tokens.next().unwrap();
            Ok(page(vec![row("@counter@x", None)], Some(token)))
        })
        .await?;
    assert_eq!(rows.len(), 2);
    let mut cycle = ["a", "b", "a"].into_iter();
    assert!(
        query
            .execute_all(async |_| Ok(page(vec![], Some(cycle.next().unwrap()))))
            .await
            .is_err()
    );
    assert_eq!(cycle.len(), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_defaults_enable_both_actions_and_sum_each_page_once() -> Result<()> {
    let mut script = [
        (None, cleanup(2, 3, Some("next"))),
        (Some("next"), cleanup(5, 7, None)),
    ]
    .into_iter();
    let result = CleanEntityStorageOptions::default()
        .execute(async |req| {
            let (token, response) = script.next().expect("excess cleanup call");
            assert_eq!(req.continuation_token.as_deref(), token);
            assert!(req.remove_empty_entities);
            assert!(req.release_orphaned_locks);
            Ok(response)
        })
        .await?;
    assert_eq!(script.len(), 0);
    assert_eq!(result.empty_entities_removed, 7);
    assert_eq!(result.orphaned_locks_released, 10);
    assert_eq!(result.continuation_token, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn single_page_returns_cursor_and_automatic_cleanup_rejects_resume_echo() -> Result<()> {
    let single = CleanEntityStorageOptions {
        mode: CleanupMode::SinglePage,
        ..Default::default()
    };
    let mut calls = 0;
    let result = single
        .execute(async |_| {
            calls += 1;
            assert_eq!(calls, 1);
            Ok(cleanup(0, 0, Some("next")))
        })
        .await?;
    assert_eq!(calls, 1);
    assert_eq!(result.continuation_token.as_deref(), Some("next"));

    let resume = CleanEntityStorageOptions {
        continuation_token: Some("same".into()),
        ..Default::default()
    };
    let error = resume
        .execute(async |req| {
            calls += 1;
            assert_eq!(calls, 2);
            assert_eq!(req.continuation_token.as_deref(), Some("same"));
            Ok(cleanup(1, 0, Some("same")))
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("repeated continuation token"));

    let echoed = CleanEntityStorageOptions {
        mode: CleanupMode::SinglePage,
        ..resume
    };
    let result = echoed
        .execute(async |_| Ok(cleanup(1, 0, Some("same"))))
        .await?;
    assert_eq!(result.continuation_token.as_deref(), Some("same"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_preserves_flags_and_uses_wide_totals_across_zero_cursor() -> Result<()> {
    for preserve in [false, true] {
        let options = CleanEntityStorageOptions {
            preserve_empty_entities: preserve,
            preserve_orphaned_locks: !preserve,
            continuation_token: Some(" start ".into()),
            ..Default::default()
        };
        let mut calls = 0;
        let result = options
            .execute(async |req| {
                calls += 1;
                assert_eq!(req.remove_empty_entities, !preserve);
                assert_eq!(req.release_orphaned_locks, preserve);
                let (key, next) = match calls {
                    1 => (" start ", Some("0")),
                    2 => ("0", Some("")),
                    _ => panic!("read past empty cursor"),
                };
                assert_eq!(req.continuation_token.as_deref(), Some(key));
                Ok(if preserve {
                    cleanup(0, i32::MAX, next)
                } else {
                    cleanup(i32::MAX, 0, next)
                })
            })
            .await?;
        assert_eq!(calls, 2);
        let counts = (
            result.empty_entities_removed,
            result.orphaned_locks_released,
        );
        assert_eq!(
            counts,
            if preserve {
                (0, 4_294_967_294)
            } else {
                (4_294_967_294, 0)
            }
        );
        assert_eq!(result.continuation_token, None);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn python_cleanup_counts_final_zero_or_echo_response_before_stopping() -> Result<()> {
    let options = CleanEntityStorageOptions {
        mode: CleanupMode::Python,
        ..Default::default()
    };
    for last in ["0", "next"] {
        let mut script = [cleanup(0, 1, Some("next")), cleanup(4, 2, Some(last))].into_iter();
        let result = options
            .execute(async |_| Ok(script.next().unwrap()))
            .await?;
        assert_eq!(result.empty_entities_removed, 4);
        assert_eq!(result.orphaned_locks_released, 3);
        assert_eq!(result.continuation_token, None);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_stops_on_cycles_invalid_counts_or_cancellation() {
    for failure in ["cycle", "removed", "locks", "cancelled"] {
        let mut calls = 0;
        let error = CleanEntityStorageOptions::default()
            .execute(async |_| {
                calls += 1;
                match calls {
                    1 => Ok(cleanup(1, 2, Some("a"))),
                    2 => Ok(cleanup(2, 3, Some("b"))),
                    3 if failure == "cycle" => Ok(cleanup(1, 2, Some("a"))),
                    3 if failure == "removed" => Ok(cleanup(-1, 2, None)),
                    3 if failure == "locks" => Ok(cleanup(1, -2, None)),
                    3 => Err(tonic::Status::cancelled("interrupted").into()),
                    _ => panic!("cleanup continued after failure"),
                }
            })
            .await
            .unwrap_err();
        assert_eq!(calls, 3);
        if failure == "cancelled" {
            assert_eq!(
                error.downcast_ref::<tonic::Status>().unwrap().code(),
                tonic::Code::Cancelled
            );
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_cleanup_cancels_the_pending_request_and_preserves_caller_options() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    };
    struct PendingRequest(Arc<AtomicBool>);
    impl Drop for PendingRequest {
        fn drop(&mut self) {
            self.0.store(true, Relaxed);
        }
    }
    fn require_send<T: Send>(value: T) -> T {
        value
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let signal = dropped.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let options = CleanEntityStorageOptions::default();
    tokio::select! {
        biased;
        _ = require_send(options.execute(async move |req| {
            if count.fetch_add(1, Relaxed) == 0 {
                return Ok(cleanup(3, 1, Some("pending")));
            }
            assert_eq!(req.continuation_token.as_deref(), Some("pending"));
            let _request = PendingRequest(signal.clone());
            pending().await
        })) => panic!("cleanup completed with a pending RPC"),
        () = std::future::ready(()) => {}
    }
    assert!(dropped.load(Relaxed));
    assert_eq!(calls.load(Relaxed), 2);
    assert_eq!(options.continuation_token, None);
}
