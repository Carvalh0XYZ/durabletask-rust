//! Adapted from Microsoft durabletask-go/internal/inmemory/{query,entity,work}_test.go (Apache-2.0).
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use durabletask::{
    InstanceIdQuery, OrchestrationQuery,
    entity_query::EntityQuery as ClientEntityQuery,
    memory_query::{
        list_instance_ids, query_entities, query_instances, scheduler_routing, take_entity,
    },
    wire::{self, OrchestrationStatus as Status, history_event::EventType as Event, *},
};
use prost::Message;
use prost_types::Timestamp;
use std::collections::VecDeque;
use tonic::Code;

fn time(offset: i64) -> Timestamp {
    Timestamp {
        seconds: 1_767_225_600 + offset,
        nanos: 0,
    }
}

fn instances() -> Vec<OrchestrationState> {
    [("c", 2), ("a", 0), ("b", 1)]
        .into_iter()
        .map(|(id, offset)| OrchestrationState {
            instance_id: id.into(),
            created_timestamp: Some(time(offset)),
            completed_timestamp: Some(time(offset)),
            orchestration_status: Status::Completed.into(),
            input: Some("input".into()),
            output: Some("output".into()),
            custom_status: Some("status".into()),
            ..Default::default()
        })
        .collect()
}

#[tokio::test]
async fn creation_cursor_survives_purge_and_restart() -> anyhow::Result<()> {
    for restart in [false, true] {
        let mut rows = instances();
        let mut query = OrchestrationQuery {
            page_size: 1,
            ..Default::default()
        };
        let first = query
            .execute(async |req| query_instances(&rows, req))
            .await?;
        assert_eq!(first.orchestration_state.len(), 1);
        let state = &first.orchestration_state[0];
        assert_eq!(state.instance_id, "a");
        assert!(state.input.is_none() && state.output.is_none());
        assert_eq!(state.custom_status.as_deref(), Some("status"));
        assert_eq!(
            first.continuation_token.as_deref(),
            Some("1767225600000000000:YQ")
        );
        query.continuation_token = first.continuation_token;
        if restart {
            rows[1].created_timestamp = Some(time(4));
        } else {
            rows.remove(1);
        }
        let next = query
            .execute(async |req| query_instances(&rows, req))
            .await?;
        assert_eq!(next.orchestration_state.len(), 1);
        assert_eq!(next.orchestration_state[0].instance_id, "b");
        query.continuation_token = next.continuation_token;
        let rest = query
            .execute_all(async |req| query_instances(&rows, req))
            .await?;
        let ids: Vec<_> = rest.iter().map(|r| r.instance_id.as_str()).collect();
        assert_eq!(ids, if restart { vec!["c", "a"] } else { vec!["c"] });
    }
    Ok(())
}

#[tokio::test]
async fn completion_cursor_survives_purge_and_restart() -> anyhow::Result<()> {
    for restart in [false, true] {
        let mut rows = instances();
        let mut query = InstanceIdQuery {
            page_size: 1,
            ..Default::default()
        };
        let first = query
            .execute(async |req| list_instance_ids(&rows, req))
            .await?;
        assert_eq!(first.instance_ids, ["a"]);
        assert_eq!(
            first.last_instance_key.as_deref(),
            Some("1767225600000000000:YQ")
        );
        query.continuation_token = first.last_instance_key;
        if restart {
            rows[1].completed_timestamp = Some(time(4));
        } else {
            rows.remove(1);
        }
        let next = query
            .execute(async |req| list_instance_ids(&rows, req))
            .await?;
        assert_eq!(next.instance_ids, ["b"]);
        query.continuation_token = next.last_instance_key;
        query.page_size = 10;
        let rest = query
            .execute(async |req| list_instance_ids(&rows, req))
            .await?;
        assert_eq!(
            rest.instance_ids,
            if restart { vec!["c", "a"] } else { vec!["c"] }
        );
        assert!(rest.last_instance_key.is_none());
    }
    Ok(())
}

fn code(error: anyhow::Error) -> Code {
    error.downcast_ref::<tonic::Status>().unwrap().code()
}

#[test]
fn independent_time_windows_ties_status_and_invalid_cursors() {
    let mut rows = instances();
    rows[0].completed_timestamp = Some(time(0));
    rows[1].completed_timestamp = Some(time(2));
    rows[2].orchestration_status = Status::Running.into();
    rows[0].created_timestamp = Some(time(0));
    let mut q = InstanceQuery {
        created_time_from: Some(time(0)),
        created_time_to: Some(time(0)),
        runtime_status: vec![Status::Completed.into()],
        max_instance_count: 1,
        fetch_inputs_and_outputs: true,
        ..Default::default()
    };
    let read = |query| query_instances(&rows, QueryInstancesRequest { query: Some(query) });
    let first = read(q.clone()).unwrap();
    assert_eq!(first.orchestration_state, [rows[1].clone()]);
    q.continuation_token = first.continuation_token;
    assert_eq!(
        read(q.clone()).unwrap().orchestration_state,
        [rows[0].clone()]
    );
    q.instance_id_prefix = Some("a".into());
    assert!(read(q.clone()).unwrap().orchestration_state.is_empty());
    let listed = list_instance_ids(&rows, Default::default()).unwrap();
    assert_eq!(listed.instance_ids, ["c", "a"]);
    let list = ListInstanceIdsRequest {
        completed_time_to: Some(time(0)),
        ..Default::default()
    };
    assert_eq!(list_instance_ids(&rows, list).unwrap().instance_ids, ["c"]);
    for bad in ["1", "1:", "x:YQ", "1:!"] {
        q.continuation_token = Some(bad.into());
        assert_eq!(code(read(q.clone()).unwrap_err()), Code::InvalidArgument);
        let list = ListInstanceIdsRequest {
            last_instance_key: Some(bad.into()),
            ..Default::default()
        };
        assert_eq!(
            code(list_instance_ids(&rows, list).unwrap_err()),
            Code::InvalidArgument
        );
    }
    q.task_hub_names.push("hub".into());
    assert_eq!(code(read(q).unwrap_err()), Code::Unimplemented);
}

fn entity(key: &str, size: usize) -> EntityMetadata {
    EntityMetadata {
        instance_id: format!("@counter@{key}"),
        serialized_state: Some("x".repeat(size)),
        last_modified_time: Some(time(0)),
        ..Default::default()
    }
}

fn page(
    rows: &[EntityMetadata],
    query: wire::EntityQuery,
) -> anyhow::Result<QueryEntitiesResponse> {
    query_entities(rows, QueryEntitiesRequest { query: Some(query) })
}

#[test]
fn entity_window_excludes_upper_nanosecond() {
    let mut rows = [entity("a", 1), entity("b", 1), entity("c", 1)];
    rows[1].serialized_state = None;
    rows[2].instance_id = "@other@c".into();
    let mut query = wire::EntityQuery {
        last_modified_from: Some(time(0)),
        last_modified_to: Some(time(0)),
        instance_id_starts_with: Some("@counter@".into()),
        ..Default::default()
    };
    assert!(page(&rows, query.clone()).unwrap().entities.is_empty());
    query.last_modified_to = Some(Timestamp {
        nanos: 1,
        ..time(0)
    });
    let result = page(&rows, query.clone()).unwrap();
    assert_eq!(result.entities.len(), 1);
    assert_eq!(result.entities[0].instance_id, "@counter@a");
    assert!(result.entities[0].serialized_state.is_none());
    query.include_transient = true;
    query.include_state = true;
    assert_eq!(page(&rows, query).unwrap().entities, rows[..2]);
}

#[tokio::test]
async fn entity_resume_after_deletion_and_invalid_tokens() -> anyhow::Result<()> {
    let mut rows = vec![entity("c", 1), entity("a", 1), entity("b", 1)];
    let mut query = ClientEntityQuery {
        page_size: Some(1),
        ..Default::default()
    };
    for key in ["a", "b", "c"] {
        let result = query
            .execute(async |req| query_entities(&rows, req))
            .await?;
        assert_eq!(result.entities, [entity(key, 1)]);
        query.continuation_token = result.continuation_token;
        if key == "a" {
            rows.remove(1);
        }
    }
    assert!(query.continuation_token.is_none());
    for bad in [
        "1".into(),
        "not base64!".into(),
        URL_SAFE_NO_PAD.encode("not-an-entity"),
        URL_SAFE_NO_PAD.encode("@Counter@a"),
    ] {
        query.continuation_token = Some(bad);
        let error = query
            .execute(async |req| query_entities(&rows, req))
            .await
            .unwrap_err();
        assert_eq!(code(error), Code::InvalidArgument);
    }
    Ok(())
}

fn bounded(count: usize, size: usize, limit: i32, first: usize) {
    let rows: Vec<_> = (1000..1000 + count)
        .map(|id| entity(&id.to_string(), size))
        .collect();
    let mut query = wire::EntityQuery {
        include_state: true,
        page_size: Some(limit),
        ..Default::default()
    };
    let mut seen = 0;
    loop {
        let response = page(&rows, query.clone()).unwrap();
        assert!((1..=100).contains(&response.entities.len()));
        assert!(response.encoded_len() <= 64 << 20);
        if seen == 0 {
            assert_eq!(response.entities.len(), first);
        }
        let end = seen + response.entities.len();
        assert!(
            response.entities == rows[seen..end],
            "wrong metadata or state on page starting at {seen}"
        );
        seen = end;
        let Some(token) = response.continuation_token else {
            break;
        };
        assert_eq!(
            URL_SAFE_NO_PAD.decode(&token).unwrap(),
            rows[seen - 1].instance_id.as_bytes()
        );
        query.continuation_token = Some(token);
    }
    assert_eq!(seen, count);
}

#[test]
fn entity_page_bounds() {
    bounded(22, 3 << 20, 0, 21);
    bounded(3, 32 << 20, 0, 1);
    bounded(102, 1, 10_000, 100);
    let query = wire::EntityQuery {
        include_state: true,
        ..Default::default()
    };
    assert_eq!(
        code(page(&[entity("too-large", 64 << 20)], query).unwrap_err()),
        Code::ResourceExhausted
    );
}

const DENY: &str = "\0__durabletask_reject_all__";

#[test]
fn scheduler_task_filters_are_kind_specific() {
    let only_activity = WorkItemFilters {
        activities: vec![ActivityFilter::new("myactivity", &["v1"])],
        ..Default::default()
    };
    let only_workflow = WorkItemFilters {
        orchestrations: vec![OrchestrationFilter::new("myorchestrator", &["v1"])],
        ..Default::default()
    };
    let both = scheduler_routing(Some(Default::default())).unwrap();
    assert!(both.orchestration("MyOrchestrator", "V1"));
    assert!(both.activity("MyActivity", "V1"));
    let tasks = scheduler_routing(Some(only_activity)).unwrap();
    assert!(tasks.activity("MyActivity", "V1"));
    assert!(!tasks.activity("MyActivity", "V2"));
    assert!(!tasks.orchestration("MyOrchestrator", "V1"));
    let workflows = scheduler_routing(Some(only_workflow.clone())).unwrap();
    assert!(workflows.orchestration("MyOrchestrator", "V1"));
    assert!(!workflows.activity("MyActivity", "V1"));
    let mut denied = only_workflow;
    denied
        .orchestrations
        .push(OrchestrationFilter::new(DENY, &[]));
    assert!(
        !scheduler_routing(Some(denied))
            .unwrap()
            .orchestration("MyOrchestrator", "V1")
    );
}

#[test]
fn entity_signal_selection_preserves_unmatched_work() {
    let named = |name: &str| {
        Some(WorkItemFilters {
            entities: vec![EntityFilter { name: name.into() }],
            ..Default::default()
        })
    };
    let other = WorkItemFilters {
        orchestrations: vec![OrchestrationFilter::new("orchestration", &[])],
        activities: vec![ActivityFilter::new("activity", &[])],
        ..Default::default()
    };
    let batch = EntityRequest {
        instance_id: "@counter@a".into(),
        operation_requests: vec![HistoryEvent {
            event_type: Some(Event::EntityOperationSignaled(
                EntityOperationSignaledEvent {
                    operation: "add".into(),
                    request_id: "request".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
        ..Default::default()
    };
    for (filters, want) in [
        (None, true),
        (Some(Default::default()), true),
        (Some(other), false),
        (named("Counter"), true),
        (named("other"), false),
        (named(DENY), false),
    ] {
        let mut queue = VecDeque::from([batch.clone()]);
        let routing = scheduler_routing(filters).unwrap();
        let selected = take_entity(&mut queue, &routing);
        assert_eq!(selected.as_ref(), want.then_some(&batch));
        if !want {
            assert_eq!(queue.pop_front(), Some(batch.clone()));
        }
        assert!(queue.is_empty());
    }
}
