//! Query entity metadata and maintain entity storage.
//!
//! # Examples
//!
//! Fetch one page, then resume with its opaque cursor.
//!
//! ```no_run
//! # use durabletask::{Client, entity_query::EntityQuery};
//! # async fn example(client: &mut Client) -> anyhow::Result<()> {
//! let mut query = EntityQuery {
//!     instance_id_starts_with: Some("Counter@Key".into()),
//!     page_size: Some(25),
//!     ..Default::default()
//! };
//! let page = client.query_entities(&query).await?;
//! if let Some(token) = page.continuation_token {
//!     query.continuation_token = Some(token);
//!     let next = client.query_entities(&query).await?;
//!     # let _ = next;
//! }
//! # Ok(())
//! # }
//! ```
// Adapted from durabletask-go/client/client_grpc.go and
// durabletask-python/durabletask/{client,internal/client_helpers}.py.

use crate::{
    Client, EntityId, lower_invariant,
    wire::{
        CleanEntityStorageRequest, CleanEntityStorageResponse, EntityMetadata,
        EntityQuery as WireQuery, QueryEntitiesRequest, QueryEntitiesResponse,
    },
};
use anyhow::{Context as _, Result, ensure};
use prost_types::Timestamp;
use std::collections::HashSet;

/// Server-side entity filters. State is included by default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntityQuery {
    /// A name or compact ID prefix for one page. Collection uses a literal prefix.
    pub instance_id_starts_with: Option<String>,
    /// Inclusive lower bound on the modification time.
    pub last_modified_from: Option<Timestamp>,
    /// Exclusive upper bound on the modification time.
    pub last_modified_to: Option<Timestamp>,
    /// Omit serialized state even if a server includes it.
    pub exclude_state: bool,
    /// Include transient records in the service query.
    pub include_transient: bool,
    /// Maximum rows per service request. Omit for the service default.
    pub page_size: Option<i32>,
    /// Resume with the cursor issued for these filters.
    pub continuation_token: Option<String>,
}

/// How to interpret cleanup responses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CleanupMode {
    /// Follow every nonempty cursor. A repeated cursor is an error.
    #[default]
    AllPages,
    /// Send one request and return the service cursor, even if unchanged.
    SinglePage,
    /// Stop after counting the page returning an empty cursor, "0" or an echo.
    Python,
}

/// Both cleanup actions run by default, across all service pages.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CleanEntityStorageOptions {
    /// Resume with the cursor from an earlier cleanup.
    pub continuation_token: Option<String>,
    /// Keep empty entities.
    pub preserve_empty_entities: bool,
    /// Leave orphaned locks in place.
    pub preserve_orphaned_locks: bool,
    /// Select one page, Go automatic traversal or Python traversal.
    pub mode: CleanupMode,
}

/// Counts reported by all successful cleanup requests in this call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CleanEntityStorageResult {
    /// Number of empty entities removed.
    pub empty_entities_removed: u64,
    /// Number of orphaned locks released.
    pub orphaned_locks_released: u64,
    /// Resume cursor for [`CleanupMode::SinglePage`], if supplied.
    pub continuation_token: Option<String>,
}

fn normalized_prefix(value: &str) -> String {
    let value = value.strip_prefix('@').unwrap_or(value);
    let end = value.find('@').unwrap_or(value.len());
    let (name, suffix) = value.split_at(end);
    format!("@{}{suffix}", lower_invariant(name))
}

fn nonempty(token: Option<&str>) -> Option<&str> {
    token.filter(|value| !value.is_empty())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Compatibility {
    Go,
    Python,
}

// Both clients consume the current page before interpreting its cursor.
struct Cursor {
    current: Option<String>,
    previous: HashSet<String>,
}

impl Cursor {
    fn new(start: Option<&str>) -> Self {
        Self {
            current: nonempty(start).map(str::to_owned),
            previous: HashSet::new(),
        }
    }

    fn advance(&mut self, next: Option<String>, compat: Compatibility) -> Result<bool> {
        let Some(next) = next.filter(|s| !s.is_empty()) else {
            return Ok(false);
        };
        if compat == Compatibility::Python
            && (next == "0" || self.current.as_deref() == Some(next.as_str()))
        {
            return Ok(false);
        }
        if let Some(old) = self.current.take() {
            self.previous.insert(old);
        }
        ensure!(
            !self.previous.contains(&next),
            "repeated continuation token"
        );
        self.current = Some(next);
        Ok(true)
    }
}

impl EntityQuery {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.page_size.is_none_or(|size| size >= 0),
            "entity query page size must not be negative"
        );
        for time in [self.last_modified_from, self.last_modified_to]
            .into_iter()
            .flatten()
        {
            ensure!(
                (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
                    && (0..1_000_000_000).contains(&time.nanos),
                "invalid entity query timestamp"
            );
        }
        if let (Some(start), Some(end)) = (self.last_modified_from, self.last_modified_to) {
            ensure!(
                (start.seconds, start.nanos) <= (end.seconds, end.nanos),
                "start time must not be after end time"
            );
        }
        Ok(())
    }

    fn request(&self, token: Option<&str>, compat: Compatibility) -> QueryEntitiesRequest {
        let prefix = if compat == Compatibility::Python {
            self.instance_id_starts_with.clone()
        } else {
            nonempty(self.instance_id_starts_with.as_deref()).map(normalized_prefix)
        };
        QueryEntitiesRequest {
            query: Some(WireQuery {
                instance_id_starts_with: prefix,
                last_modified_from: self.last_modified_from,
                last_modified_to: self.last_modified_to,
                include_state: !self.exclude_state,
                include_transient: self.include_transient,
                page_size: self
                    .page_size
                    .filter(|size| compat == Compatibility::Python || *size > 0),
                continuation_token: nonempty(token).map(str::to_owned),
            }),
        }
    }

    fn prepare(&self, rows: &mut [EntityMetadata], compat: Compatibility) -> Result<()> {
        for row in rows {
            let id = if compat == Compatibility::Python {
                EntityId::parse_python(&row.instance_id)
            } else {
                row.instance_id.parse::<EntityId>()
            }
            .context("invalid entity metadata instance ID")?;
            row.instance_id = id.to_string();
            if self.exclude_state {
                row.serialized_state = None;
            }
        }
        Ok(())
    }

    /// Fetch one Go-compatible page using a caller-provided transport.
    ///
    /// # Errors
    /// Returns invalid filter, transport and invalid entity ID errors.
    pub async fn execute(
        &self,
        send: impl AsyncFnOnce(QueryEntitiesRequest) -> Result<QueryEntitiesResponse>,
    ) -> Result<QueryEntitiesResponse> {
        self.validate()?;
        let mut response =
            send(self.request(self.continuation_token.as_deref(), Compatibility::Go)).await?;
        self.prepare(&mut response.entities, Compatibility::Go)?;
        response.continuation_token = response.continuation_token.filter(|s| !s.is_empty());
        Ok(response)
    }

    /// Collect Python-compatible entity pages using a caller-provided transport.
    ///
    /// # Errors
    /// Returns invalid filter, transport, invalid ID and cursor cycle errors.
    pub async fn execute_all(
        &self,
        mut send: impl AsyncFnMut(QueryEntitiesRequest) -> Result<QueryEntitiesResponse>,
    ) -> Result<Vec<EntityMetadata>> {
        self.validate()?;
        let mut cursor = Cursor::new(self.continuation_token.as_deref());
        let mut rows = Vec::new();
        loop {
            let mut response =
                send(self.request(cursor.current.as_deref(), Compatibility::Python)).await?;
            self.prepare(&mut response.entities, Compatibility::Python)?;
            rows.extend(response.entities);
            if !cursor.advance(response.continuation_token, Compatibility::Python)? {
                return Ok(rows);
            }
        }
    }
}

fn add_count(total: u64, value: i32) -> Result<u64> {
    total
        .checked_add(u64::try_from(value).context("negative entity cleanup count")?)
        .context("entity cleanup count overflow")
}

impl CleanEntityStorageOptions {
    /// Execute cleanup through a caller-provided transport, without retrying any page.
    ///
    /// # Errors
    /// Returns transport, negative count, count overflow and cursor cycle errors.
    pub async fn execute(
        &self,
        mut send: impl AsyncFnMut(CleanEntityStorageRequest) -> Result<CleanEntityStorageResponse>,
    ) -> Result<CleanEntityStorageResult> {
        let mut cursor = Cursor::new(self.continuation_token.as_deref());
        let mut result = CleanEntityStorageResult::default();
        loop {
            let response = send(CleanEntityStorageRequest {
                continuation_token: cursor.current.clone(),
                remove_empty_entities: !self.preserve_empty_entities,
                release_orphaned_locks: !self.preserve_orphaned_locks,
            })
            .await?;
            result.empty_entities_removed = add_count(
                result.empty_entities_removed,
                response.empty_entities_removed,
            )?;
            result.orphaned_locks_released = add_count(
                result.orphaned_locks_released,
                response.orphaned_locks_released,
            )?;
            let compat = match self.mode {
                CleanupMode::SinglePage => {
                    result.continuation_token =
                        response.continuation_token.filter(|s| !s.is_empty());
                    return Ok(result);
                }
                CleanupMode::AllPages => Compatibility::Go,
                CleanupMode::Python => Compatibility::Python,
            };
            if !cursor.advance(response.continuation_token, compat)? {
                return Ok(result);
            }
        }
    }
}

impl Client {
    async fn send_entity_query(
        &mut self,
        body: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        let request = self.request(body).await?;
        let result = self.rpc.query_entities(request).await;
        self.finish("/TaskHubSidecarService/QueryEntities", result)
    }

    /// Fetch one page with Go prefix normalization and opaque continuation tokens.
    ///
    /// Zero omits the page size. Only the entity name is lowercased.
    /// Use [`EntityMetadata::read_state`] with the inverse of `query.exclude_state`.
    ///
    /// # Errors
    /// Returns filter validation, authentication, RPC and malformed ID errors.
    pub async fn query_entities(&mut self, query: &EntityQuery) -> Result<QueryEntitiesResponse> {
        query
            .execute(async |body| self.send_entity_query(body).await)
            .await
    }

    /// Collect all matching entities in service order using Python cursor semantics.
    ///
    /// Supply a literal compact prefix such as `@counter@Key`. An empty token,
    /// "0" or an immediate echo ends collection after the current page.
    /// Use [`Self::query_entities`] for Go keys containing @ or empty keys.
    ///
    /// # Errors
    /// Returns validation, authentication, RPC, invalid Python ID and cursor cycle errors.
    pub async fn get_all_entities(&mut self, query: &EntityQuery) -> Result<Vec<EntityMetadata>> {
        query
            .execute_all(async |body| self.send_entity_query(body).await)
            .await
    }

    /// Remove empty entities and release orphaned locks according to the options.
    ///
    /// Dropping this future stops further requests. The service may already
    /// have applied changes, including work from an in-flight request.
    ///
    /// # Errors
    /// Returns authentication, RPC, invalid count, overflow and cursor cycle errors.
    /// Failures do not return partial totals or retry a cleanup request.
    pub async fn clean_entity_storage(
        &mut self,
        options: &CleanEntityStorageOptions,
    ) -> Result<CleanEntityStorageResult> {
        options
            .execute(async |body| {
                let request = self.request(body).await?;
                let result = self.rpc.clean_entity_storage(request).await;
                self.finish("/TaskHubSidecarService/CleanEntityStorage", result)
            })
            .await
    }
}
