//! Queries over caller-owned, current in-memory snapshots for local scheduler tests.
//! Adapted from Microsoft durabletask-go/internal/inmemory/{query,entity,work}.go (Apache-2.0).
//!
//! Supply one full record per instance ID. Each call observes the current slice.
//! Tokens record the last returned sort key and survive deletion of that row.
//! This module supplies neither persistence nor work-item leases.
use crate::{
    EntityId,
    wire::{
        EntityMetadata, EntityRequest, ListInstanceIdsRequest, ListInstanceIdsResponse,
        OrchestrationState, OrchestrationStatus, QueryEntitiesRequest, QueryEntitiesResponse,
        QueryInstancesRequest, QueryInstancesResponse, WorkItemFilters,
    },
    worker::REJECT_ALL,
    worker_options::{Filters, Routing},
};
use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use prost::encoding::message;
use prost_types::Timestamp;
use std::{borrow::Cow, collections::VecDeque};
use tonic::Status;

const DEFAULT_PAGE: usize = 100;
const ENTITY_BYTES: usize = 64 << 20;

fn limit(size: i32) -> usize {
    if size > 0 {
        size as usize
    } else {
        DEFAULT_PAGE
    }
}

fn nanos(t: Timestamp) -> i128 {
    i128::from(t.seconds) * 1_000_000_000 + i128::from(t.nanos)
}

fn invalid_token() -> Status {
    Status::invalid_argument("invalid continuation token")
}

fn decode_id(token: &str) -> Result<String> {
    let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| invalid_token())?;
    if bytes.is_empty() {
        return Err(invalid_token().into());
    }
    Ok(String::from_utf8(bytes).map_err(|_| invalid_token())?)
}

fn instance_cursor(token: &str) -> Result<(i128, String)> {
    let (time, id) = token.split_once(':').ok_or_else(invalid_token)?;
    let time = time.parse::<i64>().map_err(|_| invalid_token())?;
    Ok((i128::from(time), decode_id(id)?))
}

struct Window<'a> {
    statuses: &'a [i32],
    from: Option<Timestamp>,
    to: Option<Timestamp>,
    cursor: Option<&'a str>,
    size: i32,
}

fn instance_page<'a>(
    rows: &'a [OrchestrationState],
    window: Window<'_>,
    select: impl Fn(&OrchestrationState) -> Option<Timestamp>,
) -> Result<(Vec<&'a OrchestrationState>, Option<String>)> {
    let cursor = window
        .cursor
        .filter(|s| !s.is_empty())
        .map(instance_cursor)
        .transpose()?;
    let mut matches = Vec::new();
    for row in rows {
        if !window.statuses.is_empty() && !window.statuses.contains(&row.orchestration_status) {
            continue;
        }
        let Some(time) = select(row).map(nanos) else {
            continue;
        };
        let key = (time, row.instance_id.as_str());
        if window.from.is_some_and(|t| time < nanos(t))
            || window.to.is_some_and(|t| time > nanos(t))
            || cursor
                .as_ref()
                .is_some_and(|(t, id)| key <= (*t, id.as_str()))
        {
            continue;
        }
        matches.push((key, row));
    }
    matches.sort_unstable_by_key(|(key, _)| *key);
    let size = limit(window.size);
    let token = if matches.len() > size {
        let (time, id) = matches[size - 1].0;
        let time = i64::try_from(time)
            .map_err(|_| Status::out_of_range("cursor exceeds Unix nanoseconds"))?;
        Some(format!("{time}:{}", URL_SAFE_NO_PAD.encode(id)))
    } else {
        None
    };
    Ok((
        matches.into_iter().take(size).map(|(_, row)| row).collect(),
        token,
    ))
}

/// Page by creation time and instance ID, with inclusive time bounds.
///
/// # Errors
/// Rejects hub scoping, invalid cursors and cursor times outside signed Unix nanoseconds.
pub fn query_instances(
    rows: &[OrchestrationState],
    request: QueryInstancesRequest,
) -> Result<QueryInstancesResponse> {
    let q = request.query.unwrap_or_default();
    if !q.task_hub_names.is_empty() {
        return Err(Status::unimplemented("in-memory queries have no task hub identity").into());
    }
    let window = Window {
        statuses: &q.runtime_status,
        from: q.created_time_from,
        to: q.created_time_to,
        cursor: q.continuation_token.as_deref(),
        size: q.max_instance_count,
    };
    let prefix = q.instance_id_prefix.as_deref().unwrap_or_default();
    let (page, continuation_token) = instance_page(rows, window, |r| {
        r.created_timestamp
            .filter(|_| r.instance_id.starts_with(prefix))
    })?;
    let orchestration_state = page
        .into_iter()
        .map(|r| {
            if q.fetch_inputs_and_outputs {
                return r.clone();
            }
            OrchestrationState {
                instance_id: r.instance_id.clone(),
                name: r.name.clone(),
                version: r.version.clone(),
                orchestration_status: r.orchestration_status,
                scheduled_start_timestamp: r.scheduled_start_timestamp,
                created_timestamp: r.created_timestamp,
                last_updated_timestamp: r.last_updated_timestamp,
                input: None,
                output: None,
                custom_status: r.custom_status.clone(),
                failure_details: r.failure_details.clone(),
                execution_id: r.execution_id.clone(),
                completed_timestamp: r.completed_timestamp,
                parent_instance_id: r.parent_instance_id.clone(),
                tags: r.tags.clone(),
            }
        })
        .collect();
    Ok(QueryInstancesResponse {
        orchestration_state,
        continuation_token,
    })
}

/// List terminal IDs by completion time and ID, with inclusive time bounds.
///
/// # Errors
/// Rejects invalid cursors and cursor times outside signed Unix nanoseconds.
pub fn list_instance_ids(
    rows: &[OrchestrationState],
    request: ListInstanceIdsRequest,
) -> Result<ListInstanceIdsResponse> {
    let window = Window {
        statuses: &request.runtime_status,
        from: request.completed_time_from,
        to: request.completed_time_to,
        cursor: request.last_instance_key.as_deref(),
        size: request.page_size,
    };
    let (page, last_instance_key) = instance_page(rows, window, |r| {
        r.completed_timestamp.filter(|_| {
            OrchestrationStatus::try_from(r.orchestration_status)
                .is_ok_and(OrchestrationStatus::is_complete)
        })
    })?;
    Ok(ListInstanceIdsResponse {
        instance_ids: page.into_iter().map(|r| r.instance_id.clone()).collect(),
        last_instance_key,
    })
}

fn entity_cursor(token: &str) -> Result<String> {
    let id = decode_id(token)?;
    if id
        .parse::<EntityId>()
        .is_ok_and(|parsed| parsed.to_string() == id)
    {
        Ok(id)
    } else {
        Err(invalid_token().into())
    }
}

/// Page canonical entity IDs in lexical order, excluding the upper time bound.
/// Supply stored records with their state present unless transient.
///
/// # Errors
/// Returns invalid argument for malformed cursors or resource exhausted when
/// a single entry and its required continuation cannot fit in 64 MiB.
pub fn query_entities(
    rows: &[EntityMetadata],
    request: QueryEntitiesRequest,
) -> Result<QueryEntitiesResponse> {
    let q = request.query.unwrap_or_default();
    let cursor = q
        .continuation_token
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(entity_cursor)
        .transpose()?;
    let prefix = q.instance_id_starts_with.as_deref().unwrap_or_default();
    let size = limit(q.page_size.unwrap_or_default()).min(DEFAULT_PAGE);
    let mut matches: Vec<_> = rows
        .iter()
        .filter(|row| {
            let modified = row.last_modified_time.map(nanos);
            cursor
                .as_ref()
                .is_none_or(|id| row.instance_id.as_str() > id.as_str())
                && (q.include_transient || row.serialized_state.is_some())
                && row.instance_id.starts_with(prefix)
                && q.last_modified_from
                    .is_none_or(|t| modified.is_some_and(|v| v >= nanos(t)))
                && q.last_modified_to
                    .is_none_or(|t| modified.is_some_and(|v| v < nanos(t)))
        })
        .collect();
    matches.sort_unstable_by(|a, b| a.instance_id.cmp(&b.instance_id));
    let mut response = QueryEntitiesResponse::default();
    let mut used = 0;
    for (index, &row) in matches.iter().take(size).enumerate() {
        let metadata = if q.include_state {
            Cow::Borrowed(row)
        } else {
            Cow::Owned(EntityMetadata {
                instance_id: row.instance_id.clone(),
                last_modified_time: row.last_modified_time,
                backlog_queue_size: row.backlog_queue_size,
                locked_by: row.locked_by.clone(),
                serialized_state: None,
            })
        };
        // Repeated metadata is field 1. Only the final StringValue (field 2) survives.
        let entry = message::encoded_len(1, metadata.as_ref());
        let token = (index + 1 < matches.len()).then(|| URL_SAFE_NO_PAD.encode(&row.instance_id));
        let overhead = token.as_ref().map_or(0, |s| message::encoded_len(2, s));
        if used + entry + overhead > ENTITY_BYTES {
            if response.entities.is_empty() {
                return Err(Status::resource_exhausted(
                    "entity exceeds the query response size limit",
                )
                .into());
            }
            break;
        }
        used += entry;
        response.entities.push(metadata.into_owned());
        response.continuation_token = token;
    }
    Ok(response)
}

/// Translate scheduler filters to local routing. Once one kind is filtered,
/// an empty list rejects every item of that kind.
///
/// # Errors
/// Rejects invalid or duplicate registration names during routing compilation.
pub fn scheduler_routing(filters: Option<WorkItemFilters>) -> Result<Routing> {
    let mut named = filters.unwrap_or_default();
    if named.orchestrations.is_empty() && named.activities.is_empty() && named.entities.is_empty() {
        return Ok(Routing::default());
    }
    if named
        .orchestrations
        .iter()
        .any(|f| f.name.eq_ignore_ascii_case(REJECT_ALL))
    {
        named.orchestrations.clear();
    }
    if named
        .activities
        .iter()
        .any(|f| f.name.eq_ignore_ascii_case(REJECT_ALL))
    {
        named.activities.clear();
    }
    named
        .entities
        .retain(|f| !f.name.eq_ignore_ascii_case(REJECT_ALL));
    Filters {
        reject_orchestrations: named.orchestrations.is_empty(),
        reject_activities: named.activities.is_empty(),
        reject_entities: named.entities.is_empty(),
        named,
    }
    .compile()
}

/// Remove the first compatible queued entity batch. Leave other batches in order.
pub fn take_entity(
    queue: &mut VecDeque<EntityRequest>,
    routing: &Routing,
) -> Option<EntityRequest> {
    let index = queue.iter().position(|batch| {
        !batch.operation_requests.is_empty()
            && batch
                .instance_id
                .parse::<EntityId>()
                .is_ok_and(|id| routing.entity(id.name()))
    })?;
    queue.remove(index)
}
