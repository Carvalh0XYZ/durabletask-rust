//! Bounded Go queries and Python-style collection of all orchestration states.
// Adapted from durabletask-go/{api/management,client/client_grpc_management}.go
// and durabletask-python/durabletask/{client,internal/client_helpers}.py.
use crate::{
    Client, user_tags,
    wire::{
        InstanceQuery, ListInstanceIdsRequest, ListInstanceIdsResponse, OrchestrationState,
        OrchestrationStatus, QueryInstancesRequest, QueryInstancesResponse,
    },
};
use anyhow::{Result, ensure};
use prost_types::Timestamp;
use std::collections::{HashMap, HashSet};

const DEFAULT_PAGE_SIZE: i32 = 100;
const MAX_PAGE_SIZE: i32 = 1_000;
const MAX_TAG_SCAN_PAGES: usize = 100;

/// Filters for orchestration state queries.
///
/// # Examples
///
/// Resume a bounded scan with the same filters, including after an empty page.
///
/// ```no_run
/// # use durabletask::{Client, OrchestrationQuery};
/// # async fn example(client: &mut Client) -> anyhow::Result<()> {
/// let mut query = OrchestrationQuery {
///     instance_id_prefix: Some("job-".into()),
///     page_size: 25,
///     ..Default::default()
/// };
/// loop {
///     let page = client.query_instances(&query).await?;
///     for state in page.orchestration_state {
///         println!("{}", state.instance_id);
///     }
///     let Some(token) = page.continuation_token else { break };
///     query.continuation_token = Some(token);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrchestrationQuery {
    /// Accepted statuses. An empty list leaves status unrestricted.
    pub runtime_status: Vec<OrchestrationStatus>,
    /// Lower bound on creation time.
    pub created_time_from: Option<Timestamp>,
    /// Upper bound on creation time.
    pub created_time_to: Option<Timestamp>,
    /// Task hubs to request from services that support this filter.
    pub task_hub_names: Vec<String>,
    /// Instance ID prefix to match on the service.
    pub instance_id_prefix: Option<String>,
    /// Ask the scheduler to include serialized inputs and outputs.
    pub fetch_inputs_and_outputs: bool,
    /// Requested row count. Zero selects the default for the chosen method.
    pub page_size: i32,
    /// Opaque cursor from the same query, or `None` to start.
    pub continuation_token: Option<String>,
    /// Exact user tags. The client checks every pair locally.
    pub tags: HashMap<String, String>,
}

/// Filters for one page of terminal orchestration IDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstanceIdQuery {
    /// Accepted statuses. An empty list leaves status unrestricted.
    pub runtime_status: Vec<OrchestrationStatus>,
    /// Lower bound on completion time.
    pub completed_time_from: Option<Timestamp>,
    /// Upper bound on completion time.
    pub completed_time_to: Option<Timestamp>,
    /// Maximum number of IDs, up to 1,000. Zero requests 100.
    pub page_size: i32,
    /// The previous page's `last_instance_key`, reused with the same filters.
    pub continuation_token: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Page,
    All,
}

fn page_size(size: i32, scope: Scope) -> Result<i32> {
    ensure!(size >= 0, "page size cannot be negative");
    match scope {
        Scope::Page => {
            ensure!(
                size <= MAX_PAGE_SIZE,
                "page size cannot exceed {MAX_PAGE_SIZE}"
            );
            Ok(if size == 0 { DEFAULT_PAGE_SIZE } else { size })
        }
        Scope::All => Ok(if size == 0 { i32::MAX } else { size }),
    }
}

pub(crate) fn validate_window(from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
    for time in [from, to].into_iter().flatten() {
        ensure!(
            (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
                && (0..1_000_000_000).contains(&time.nanos),
            "invalid query timestamp"
        );
    }
    if let (Some(start), Some(end)) = (from, to) {
        ensure!(
            (start.seconds, start.nanos) <= (end.seconds, end.nanos),
            "start time must not be after end time"
        );
    }
    Ok(())
}

impl OrchestrationQuery {
    /// Fetch one bounded page using a caller-provided transport.
    ///
    /// # Errors
    /// Returns invalid filter, transport, malformed response and repeated cursor errors.
    pub async fn execute(
        &self,
        send: impl AsyncFnMut(QueryInstancesRequest) -> Result<QueryInstancesResponse>,
    ) -> Result<QueryInstancesResponse> {
        self.scan(Scope::Page, send).await
    }

    /// Collect all remaining states using a caller-provided transport.
    ///
    /// # Errors
    /// Returns invalid filter, transport, malformed response and repeated cursor errors.
    pub async fn execute_all(
        &self,
        send: impl AsyncFnMut(QueryInstancesRequest) -> Result<QueryInstancesResponse>,
    ) -> Result<Vec<OrchestrationState>> {
        Ok(self.scan(Scope::All, send).await?.orchestration_state)
    }

    fn matches(&self, state: &OrchestrationState) -> bool {
        if self.tags.is_empty() {
            return true;
        }
        let tags = user_tags(&state.tags);
        self.tags
            .iter()
            .all(|(key, value)| tags.get(key) == Some(value))
    }

    async fn scan(
        &self,
        scope: Scope,
        mut send: impl AsyncFnMut(QueryInstancesRequest) -> Result<QueryInstancesResponse>,
    ) -> Result<QueryInstancesResponse> {
        let size = page_size(self.page_size, scope)?;
        validate_window(self.created_time_from, self.created_time_to)?;
        let mut rows = match scope {
            Scope::Page => Vec::with_capacity(usize::try_from(size)?),
            Scope::All => Vec::new(),
        };
        let mut cursor = self
            .continuation_token
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut seen = HashSet::new();
        let mut remaining_scans = MAX_TAG_SCAN_PAGES;
        loop {
            if let Some(token) = &cursor {
                seen.insert(token.clone());
            }
            let limit = match scope {
                Scope::Page => size - i32::try_from(rows.len())?,
                Scope::All => size,
            };
            let query = InstanceQuery {
                runtime_status: self.runtime_status.iter().copied().map(i32::from).collect(),
                created_time_from: self.created_time_from,
                created_time_to: self.created_time_to,
                task_hub_names: self.task_hub_names.clone(),
                max_instance_count: limit,
                continuation_token: cursor,
                instance_id_prefix: self.instance_id_prefix.clone(),
                fetch_inputs_and_outputs: self.fetch_inputs_and_outputs,
            };
            let response = send(QueryInstancesRequest { query: Some(query) }).await?;
            ensure!(
                response.orchestration_state.len() <= usize::try_from(limit)?,
                "query service exceeded the requested page size"
            );
            for state in response.orchestration_state {
                ensure!(
                    !state.instance_id.is_empty(),
                    "query returned a state without an instance ID"
                );
                if self.matches(&state) {
                    rows.push(state);
                }
            }

            cursor = response
                .continuation_token
                .filter(|s| !s.is_empty() && (scope == Scope::Page || s != "0"));
            let Some(next) = &cursor else { break };
            ensure!(
                !seen.contains(next),
                "query service returned a non-advancing continuation token"
            );
            if scope == Scope::Page {
                if rows.len() == usize::try_from(size)? {
                    break;
                }
                if !self.tags.is_empty() {
                    remaining_scans -= 1;
                    if remaining_scans == 0 {
                        break;
                    }
                }
            }
        }
        Ok(QueryInstancesResponse {
            orchestration_state: rows,
            continuation_token: cursor,
        })
    }
}

impl InstanceIdQuery {
    /// Request a single ID page using a caller-provided transport.
    ///
    /// # Errors
    /// Returns invalid filter, transport, malformed response and repeated cursor errors.
    pub async fn execute(
        &self,
        send: impl AsyncFnOnce(ListInstanceIdsRequest) -> Result<ListInstanceIdsResponse>,
    ) -> Result<ListInstanceIdsResponse> {
        let page_size = page_size(self.page_size, Scope::Page)?;
        validate_window(self.completed_time_from, self.completed_time_to)?;
        let key = self.continuation_token.as_deref().filter(|s| !s.is_empty());
        let mut response = send(ListInstanceIdsRequest {
            runtime_status: self.runtime_status.iter().copied().map(i32::from).collect(),
            completed_time_from: self.completed_time_from,
            completed_time_to: self.completed_time_to,
            page_size,
            last_instance_key: key.map(str::to_owned),
        })
        .await?;
        ensure!(
            response.instance_ids.len() <= usize::try_from(page_size)?,
            "instance ID service exceeded the requested page size"
        );
        ensure!(
            response.instance_ids.iter().all(|id| !id.is_empty()),
            "instance ID service returned an empty instance ID"
        );
        response.last_instance_key = response.last_instance_key.filter(|s| !s.is_empty());
        ensure!(
            key.is_none() || response.last_instance_key.as_deref() != key,
            "instance ID service returned a non-advancing continuation token"
        );
        Ok(response)
    }
}

impl Client {
    async fn send_query(&mut self, body: QueryInstancesRequest) -> Result<QueryInstancesResponse> {
        let request = self.request(body).await?;
        let result = self.rpc.query_instances(request).await;
        self.finish("/TaskHubSidecarService/QueryInstances", result)
            .map_err(|e| crate::ClientError::service("query instances", e))
    }

    /// Fetch up to 1,000 states, defaulting to 100.
    ///
    /// Tagged queries stop after 100 service pages. An empty page with a
    /// continuation token can have more matches. See [`OrchestrationQuery`].
    ///
    /// # Errors
    /// Returns invalid filter, authentication, RPC, malformed response and repeated cursor errors.
    pub async fn query_instances(
        &mut self,
        query: &OrchestrationQuery,
    ) -> Result<QueryInstancesResponse> {
        query
            .execute(async |body| self.send_query(body).await)
            .await
    }

    /// Collect every remaining state in service order, retaining all results in memory.
    ///
    /// As in Python, the page size limits each request and defaults to [`i32::MAX`].
    /// An absent, empty or `"0"` cursor ends collection. To limit the number of returned rows,
    /// use [`Self::query_instances`].
    ///
    /// # Errors
    /// Returns invalid filter, authentication, RPC, malformed response and repeated cursor errors.
    pub async fn get_all_orchestration_states(
        &mut self,
        query: &OrchestrationQuery,
    ) -> Result<Vec<OrchestrationState>> {
        query
            .execute_all(async |body| self.send_query(body).await)
            .await
    }

    /// Fetch one service page of IDs and its optional last instance key.
    ///
    /// # Errors
    /// Returns invalid filter, authentication, RPC, malformed response and repeated cursor errors.
    pub async fn list_instance_ids(
        &mut self,
        query: &InstanceIdQuery,
    ) -> Result<ListInstanceIdsResponse> {
        query
            .execute(async |body| {
                let request = self.request(body).await?;
                let result = self.rpc.list_instance_ids(request).await;
                self.finish("/TaskHubSidecarService/ListInstanceIds", result)
                    .map_err(|e| crate::ClientError::service("list instance IDs", e))
            })
            .await
    }
}
