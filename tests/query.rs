// Behavioral cases from durabletask-go/client/client_grpc_tag_query_test.go
// and durabletask-python/tests/durabletask/test_batch_actions.py.
use anyhow::Result;
use durabletask::{
    InstanceIdQuery, OrchestrationQuery,
    wire::{
        InstanceQuery, ListInstanceIdsResponse, OrchestrationState, OrchestrationStatus as Status,
        QueryInstancesRequest, QueryInstancesResponse,
    },
};
use prost::Message;
use prost_types::Timestamp;

fn state(id: &str, tags: &[(&str, &str)]) -> OrchestrationState {
    OrchestrationState {
        instance_id: id.into(),
        name: "Paged".into(),
        orchestration_status: Status::Completed.into(),
        tags: tags.iter().map(|&(k, v)| (k.into(), v.into())).collect(),
        ..Default::default()
    }
}

fn page(rows: Vec<OrchestrationState>, token: Option<&str>) -> QueryInstancesResponse {
    QueryInstancesResponse {
        orchestration_state: rows,
        continuation_token: token.map(str::to_owned),
    }
}

fn wire_query(request: QueryInstancesRequest) -> InstanceQuery {
    QueryInstancesRequest::decode(request.encode_to_vec().as_slice())
        .unwrap()
        .query
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn serializes_hubs_and_prefix_independently_and_together() -> Result<()> {
    for (prefix, hubs) in [
        (Some("prefix-"), vec![]),
        (None, vec!["hub1", "hub2"]),
        (Some("prefix-"), vec!["hub1"]),
    ] {
        let query = OrchestrationQuery {
            instance_id_prefix: prefix.map(str::to_owned),
            task_hub_names: hubs.iter().copied().map(str::to_owned).collect(),
            ..Default::default()
        };
        let result = query
            .execute(async |req| {
                let wire = wire_query(req);
                assert_eq!(wire.instance_id_prefix.as_deref(), prefix);
                assert_eq!(wire.task_hub_names, hubs);
                assert_eq!(wire.max_instance_count, 100);
                assert!(!wire.fetch_inputs_and_outputs);
                assert_eq!(wire.continuation_token, None);
                Ok(page(vec![], None))
            })
            .await?;
        assert!(result.orchestration_state.is_empty());
        assert_eq!(result.continuation_token, None);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn all_states_follows_short_and_empty_pages_until_python_end_marker() -> Result<()> {
    let start = Timestamp {
        seconds: 1,
        nanos: 1,
    };
    let end = Timestamp {
        seconds: 2,
        nanos: 2,
    };
    let query = OrchestrationQuery {
        runtime_status: vec![Status::Completed, Status::Failed],
        created_time_from: Some(start),
        created_time_to: Some(end),
        task_hub_names: vec!["hub".into()],
        instance_id_prefix: Some("job-".into()),
        page_size: 2,
        fetch_inputs_and_outputs: true,
        ..Default::default()
    };
    let mut failed = state("job-3", &[]);
    failed.orchestration_status = Status::Failed.into();
    failed.failure_details = Some(Default::default());
    failed.custom_status = Some("42".into());
    let mut script = [
        (None, page(vec![state("job-1", &[])], Some("  +/= "))),
        (Some("  +/= "), page(vec![], Some("next"))),
        (
            Some("next"),
            page(vec![state("job-2", &[]), failed], Some("0")),
        ),
    ]
    .into_iter();
    let rows = query
        .execute_all(async |req| {
            let (token, response) = script.next().expect("read past the end marker");
            let wire = wire_query(req);
            assert_eq!(wire.max_instance_count, 2);
            assert_eq!(wire.continuation_token.as_deref(), token);
            assert_eq!(wire.runtime_status, [1, 3]);
            assert_eq!(wire.created_time_from, Some(start));
            assert_eq!(wire.created_time_to, Some(end));
            assert_eq!(wire.task_hub_names, ["hub"]);
            assert_eq!(wire.instance_id_prefix.as_deref(), Some("job-"));
            assert!(wire.fetch_inputs_and_outputs);
            Ok(response)
        })
        .await?;
    assert_eq!(script.len(), 0);
    assert_eq!(
        rows.iter()
            .map(|r| r.instance_id.as_str())
            .collect::<Vec<_>>(),
        ["job-1", "job-2", "job-3"]
    );
    assert!(rows[2].failure_details.is_some());
    assert_eq!(rows[2].decode_custom_status::<i32>()?, Some(42));
    Ok(())
}

fn tagged(size: i32) -> OrchestrationQuery {
    OrchestrationQuery {
        page_size: size,
        tags: [("group".into(), "wanted".into())].into(),
        ..Default::default()
    }
}

// Serve exactly one state per request, with a deterministic token and bounded fixture.
async fn scan(
    query: &OrchestrationQuery,
    every: usize,
    end: Option<usize>,
    expected: usize,
) -> Result<QueryInstancesResponse> {
    let mut calls = 0_usize;
    let result = query
        .execute(async |req| {
            calls += 1;
            assert!(
                calls <= expected,
                "scan exceeded expected service page count"
            );
            let wire = wire_query(req);
            if calls == 1 {
                assert_eq!(wire.continuation_token, query.continuation_token);
            } else {
                assert_eq!(
                    wire.continuation_token,
                    Some(format!("token-{:04}", calls - 1))
                );
            }
            let group = if every != 0 && calls.is_multiple_of(every) {
                "wanted"
            } else {
                "other"
            };
            let row = state(&format!("instance-{calls:04}"), &[("group", group)]);
            let token = (end != Some(calls)).then(|| format!("token-{calls:04}"));
            Ok(page(vec![row], token.as_deref()))
        })
        .await?;
    assert_eq!(calls, expected);
    Ok(result)
}

#[tokio::test(flavor = "current_thread")]
async fn sparse_and_dense_scans_stop_at_page_or_scan_limit() -> Result<()> {
    for (every, matches, requests) in [(0, 0, 100), (50, 2, 100), (1, 5, 5)] {
        let result = scan(&tagged(5), every, None, requests).await?;
        assert_eq!(result.orchestration_state.len(), matches);
        assert_eq!(
            result.continuation_token,
            Some(format!("token-{requests:04}"))
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn empty_capped_page_resumes_from_the_last_scanned_token() -> Result<()> {
    let mut query = tagged(5);
    let mut calls = 0_usize;
    for expected in [100, 200] {
        let result = query
            .execute(async |req| {
                assert!(calls < expected);
                let token = (calls > 0).then(|| format!("token-{calls:04}"));
                assert_eq!(wire_query(req).continuation_token, token);
                calls += 1;
                Ok(page(
                    vec![state("other", &[("group", "other")])],
                    Some(&format!("token-{calls:04}")),
                ))
            })
            .await?;
        assert_eq!(calls, expected);
        assert!(result.orchestration_state.is_empty());
        assert_eq!(
            result.continuation_token,
            Some(format!("token-{expected:04}"))
        );
        query.continuation_token = result.continuation_token;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unfiltered_page_can_span_more_than_one_hundred_requests() -> Result<()> {
    let query = OrchestrationQuery {
        page_size: 107,
        ..Default::default()
    };
    let result = scan(&query, 0, None, 107).await?;
    assert_eq!(result.orchestration_state.len(), 107);
    assert_eq!(result.continuation_token.as_deref(), Some("token-0107"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_tag_scan_returns_only_matching_rows_without_a_cursor() -> Result<()> {
    let result = scan(&tagged(50), 3, Some(10), 10).await?;
    assert_eq!(result.orchestration_state.len(), 3);
    assert_eq!(result.orchestration_state[2].instance_id, "instance-0009");
    assert_eq!(result.continuation_token, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn empty_tag_requires_a_present_empty_value_across_pages() -> Result<()> {
    let mut query = OrchestrationQuery {
        tags: [("flag".into(), String::new())].into(),
        page_size: 1,
        ..Default::default()
    };
    let mut script = [
        (None, page(vec![state("absent", &[])], Some("a"))),
        (
            Some("a"),
            page(vec![state("empty", &[("flag", "")])], Some("b")),
        ),
        (
            Some("b"),
            page(vec![state("set", &[("flag", "set")])], None),
        ),
    ]
    .into_iter();
    let mut send = async |req| {
        let (token, response) = script.next().unwrap();
        assert_eq!(wire_query(req).continuation_token.as_deref(), token);
        Ok(response)
    };
    let first = query.execute(&mut send).await?;
    assert_eq!(first.orchestration_state.len(), 1);
    assert_eq!(first.orchestration_state[0].instance_id, "empty");
    assert_eq!(first.continuation_token.as_deref(), Some("b"));
    query.continuation_token = first.continuation_token;
    let second = query.execute(send).await?;
    assert!(second.orchestration_state.is_empty());
    assert_eq!(second.continuation_token, None);
    assert_eq!(script.len(), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn matches_all_user_tags_and_requests_only_remaining_capacity() -> Result<()> {
    let mut query = tagged(3);
    query.tags.insert("region".into(), "W".into());
    let mut script = [
        (
            None,
            3,
            page(
                vec![
                    state(
                        "context",
                        &[
                            ("__durabletask.context.field.group", "wanted"),
                            ("region", "W"),
                        ],
                    ),
                    state("partial", &[("group", "wanted")]),
                    state(
                        "encoded",
                        &[("__durabletask.tags.group", "wanted"), ("region", "W")],
                    ),
                ],
                Some("0"),
            ),
        ),
        (
            Some("0"),
            2,
            page(
                vec![state("plain", &[("group", "wanted"), ("region", "W")])],
                Some("more"),
            ),
        ),
        (
            Some("more"),
            1,
            page(
                vec![state("last", &[("group", "wanted"), ("region", "W")])],
                Some("resume"),
            ),
        ),
    ]
    .into_iter();
    let result = query
        .execute(async |req| {
            let (token, remaining, response) = script.next().unwrap();
            let wire = wire_query(req);
            assert_eq!(wire.continuation_token.as_deref(), token);
            assert_eq!(wire.max_instance_count, remaining);
            Ok(response)
        })
        .await?;
    assert_eq!(
        result
            .orchestration_state
            .iter()
            .map(|r| r.instance_id.as_str())
            .collect::<Vec<_>>(),
        ["encoded", "plain", "last"]
    );
    assert_eq!(result.continuation_token.as_deref(), Some("resume"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn rejects_a_non_advancing_cursor_even_on_an_empty_page() {
    let query = OrchestrationQuery {
        page_size: 5,
        continuation_token: Some("stuck".into()),
        ..Default::default()
    };
    let mut calls = 0_usize;
    let error = query
        .execute(async |req| {
            calls += 1;
            assert_eq!(calls, 1);
            assert_eq!(wire_query(req).continuation_token.as_deref(), Some("stuck"));
            Ok(page(vec![], Some("stuck")))
        })
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("non-advancing continuation token")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cycle_or_transport_failure_discards_partial_results() {
    for fail in [false, true] {
        let mut tokens = ["a", "b", "a"].into_iter();
        let result = OrchestrationQuery::default()
            .execute_all(async |_| {
                let token = tokens.next().unwrap();
                if fail && tokens.as_slice().is_empty() {
                    return Err(tonic::Status::unavailable("interrupted").into());
                }
                Ok(page(vec![state("partial", &[])], Some(token)))
            })
            .await;
        assert_eq!(tokens.len(), 0);
        let error = result.unwrap_err();
        if fail {
            assert_eq!(
                error.downcast_ref::<tonic::Status>().unwrap().code(),
                tonic::Code::Unavailable
            );
        } else {
            assert!(error.to_string().contains("continuation token"));
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_sizes_and_timestamps_fail_before_dispatch() {
    let bound = Timestamp {
        seconds: 7,
        nanos: 8,
    };
    for (page_size, from, to) in [
        (-1, None, None),
        (1001, None, None),
        (1, Some(bound), Some(Timestamp { nanos: 7, ..bound })),
        (1, Some(Timestamp { nanos: -1, ..bound }), None),
        (
            1,
            None,
            Some(Timestamp {
                seconds: 253_402_300_800,
                nanos: 0,
            }),
        ),
    ] {
        let query = OrchestrationQuery {
            page_size,
            created_time_from: from,
            created_time_to: to,
            ..Default::default()
        };
        assert!(
            query
                .execute(async |_| panic!("invalid state query dispatched"))
                .await
                .is_err()
        );
        let ids = InstanceIdQuery {
            page_size,
            completed_time_from: from,
            completed_time_to: to,
            ..Default::default()
        };
        assert!(
            ids.execute(async |_| panic!("invalid ID query dispatched"))
                .await
                .is_err()
        );
    }
    let query = OrchestrationQuery {
        page_size: 1000,
        created_time_from: Some(bound),
        created_time_to: Some(bound),
        ..Default::default()
    };
    let result = query
        .execute(async |req| {
            assert_eq!(wire_query(req).max_instance_count, 1000);
            Ok(page(vec![], Some("")))
        })
        .await
        .unwrap();
    assert_eq!(result.continuation_token, None);
}

#[tokio::test(flavor = "current_thread")]
async fn rejects_invalid_rows_before_filtering_and_overfull_responses() {
    for rows in [
        vec![OrchestrationState::default()],
        vec![state("one", &[]), state("two", &[])],
    ] {
        let mut response = Some(page(rows, None));
        assert!(
            tagged(1)
                .execute(async |_| Ok(response.take().unwrap()))
                .await
                .is_err()
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn id_pages_keep_completion_filters_and_last_instance_key() -> Result<()> {
    let from = Timestamp {
        seconds: 100,
        nanos: 123,
    };
    let to = Timestamp {
        seconds: 200,
        nanos: 0,
    };
    let mut query = InstanceIdQuery {
        runtime_status: vec![Status::Completed, Status::Failed],
        completed_time_from: Some(from),
        completed_time_to: Some(to),
        page_size: 1,
        continuation_token: None,
    };
    let mut ids = Vec::new();
    for (key, id, next) in [
        (None, "done", Some("time|done")),
        (Some("time|done"), "failed", None),
    ] {
        let result = query
            .execute(async |req| {
                assert_eq!(req.last_instance_key.as_deref(), key);
                assert_eq!(req.page_size, 1);
                assert_eq!(req.runtime_status, [1, 3]);
                assert_eq!(req.completed_time_from, Some(from));
                assert_eq!(req.completed_time_to, Some(to));
                Ok(ListInstanceIdsResponse {
                    instance_ids: vec![id.into()],
                    last_instance_key: next.map(str::to_owned),
                })
            })
            .await?;
        ids.extend(result.instance_ids);
        query.continuation_token = result.last_instance_key;
    }
    assert_eq!(ids, ["done", "failed"]);
    assert_eq!(query.continuation_token, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn id_query_rejects_echoed_key_and_preserves_rpc_status() {
    let query = InstanceIdQuery {
        continuation_token: Some("key".into()),
        ..Default::default()
    };
    let result = query
        .execute(async |req| {
            assert_eq!(req.page_size, 100);
            Ok(ListInstanceIdsResponse {
                instance_ids: vec![],
                last_instance_key: req.last_instance_key,
            })
        })
        .await;
    assert!(result.is_err());
    let error = query
        .execute(async |_| Err(tonic::Status::unimplemented("IDs").into()))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Unimplemented
    );
}

#[tokio::test(flavor = "current_thread")]
async fn all_states_uses_python_default_and_stops_on_absent_cursor() -> Result<()> {
    fn require_send<T: Send>(value: T) -> T {
        value
    }

    let query = OrchestrationQuery::default();
    let mut calls = 0;
    let rows = require_send(query.execute_all(async move |req| {
        calls += 1;
        assert_eq!(calls, 1);
        let wire = wire_query(req);
        assert_eq!(wire.max_instance_count, i32::MAX);
        assert_eq!(wire.continuation_token, None);
        assert!(!wire.fetch_inputs_and_outputs);
        Ok(page(vec![state("only", &[])], None))
    }))
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].instance_id, "only");
    Ok(())
}
