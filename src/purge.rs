// Adapted from durabletask-python/durabletask/internal/client_helpers.py.
use crate::{
    Client, purge_request,
    wire::{
        PurgeInstanceFilter, PurgeInstancesRequest, PurgeInstancesResponse,
        purge_instances_request::Request,
    },
};
use anyhow::{Result, ensure};

/// Creation time and status constraints for a filtered purge.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PurgeFilter {
    /// Earliest creation time.
    pub created_time_from: Option<prost_types::Timestamp>,
    /// Latest creation time.
    pub created_time_to: Option<prost_types::Timestamp>,
    /// Accepted statuses. An empty list applies no status restriction.
    pub runtime_status: Vec<crate::wire::OrchestrationStatus>,
}

/// Select a single instance or apply a filter to the current hub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Purge {
    /// One orchestration, optionally including descendants.
    Instance { id: String, recursive: bool },
    /// A filtered operation with an optional server-side time budget.
    Filtered {
        filter: PurgeFilter,
        recursive: bool,
        timeout_micros: Option<i64>,
    },
}

/// The deletion count and optional service completion indicator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PurgeResult {
    /// Instances deleted by this call.
    pub deleted_instance_count: i32,
    /// Older services may omit this flag. Absence does not imply completion.
    pub is_complete: Option<bool>,
}

impl From<PurgeInstancesResponse> for PurgeResult {
    fn from(value: PurgeInstancesResponse) -> Self {
        Self {
            deleted_instance_count: value.deleted_instance_count,
            is_complete: value.is_complete,
        }
    }
}

impl Purge {
    /// Python defaults to recursive deletion for a single orchestration.
    pub fn instance(id: &str, recursive: Option<bool>) -> Self {
        Self::Instance {
            id: id.into(),
            recursive: recursive.unwrap_or(true),
        }
    }

    /// An empty filter selects all eligible orchestrations in the hub.
    pub fn filtered(filter: PurgeFilter, recursive: bool, timeout_micros: Option<i64>) -> Self {
        Self::Filtered {
            filter,
            recursive,
            timeout_micros,
        }
    }

    /// Convert the selection into a validated wire request.
    ///
    /// # Errors
    /// Rejects an empty instance ID or a nonpositive or out-of-range duration.
    pub fn into_request(self) -> Result<PurgeInstancesRequest> {
        match self {
            Self::Instance { id, recursive } => {
                ensure!(!id.is_empty(), "instance ID required");
                Ok(purge_request(&id, recursive))
            }
            Self::Filtered {
                filter,
                recursive,
                timeout_micros,
            } => {
                let timeout = if let Some(us) = timeout_micros {
                    ensure!(us > 0, "timeout must be greater than zero");
                    ensure!(
                        us <= 315_576_000_000_000_000,
                        "timeout exceeds protobuf range"
                    );
                    Some(prost_types::Duration {
                        seconds: us / 1_000_000,
                        nanos: i32::try_from((us % 1_000_000) * 1000)?,
                    })
                } else {
                    None
                };
                Ok(PurgeInstancesRequest {
                    request: Some(Request::PurgeInstanceFilter(PurgeInstanceFilter {
                        created_time_from: filter.created_time_from,
                        created_time_to: filter.created_time_to,
                        runtime_status: filter.runtime_status.into_iter().map(i32::from).collect(),
                        timeout,
                    })),
                    recursive,
                    is_orchestration: false,
                })
            }
        }
    }

    /// Send a single validated request through a caller-provided transport.
    ///
    /// # Errors
    /// Propagates validation and transport errors without retrying the purge.
    pub async fn execute(
        self,
        send: impl AsyncFnOnce(PurgeInstancesRequest) -> Result<PurgeInstancesResponse>,
    ) -> Result<PurgeResult> {
        Ok(send(self.into_request()?).await?.into())
    }
}

impl Client {
    /// Purge the selected orchestrations in this client's hub.
    ///
    /// # Errors
    /// Returns request validation, authentication and service errors.
    pub async fn purge_instances(&mut self, purge: Purge) -> Result<PurgeResult> {
        purge.execute(async |req| self.send_purge(req).await).await
    }
}

impl Client {
    /// Delete one orchestration. Unlike [Purge::instance], the Go API defaults
    /// to leaving descendants intact.
    ///
    /// # Errors
    /// Propagates service errors and reports [crate::ClientError::InstanceNotFound]
    /// when the service deleted no instances.
    pub async fn purge_orchestration_state(
        &mut self,
        id: &str,
        recursive: Option<bool>,
    ) -> Result<()> {
        self.purge_orchestration_state_with(id, |include_descendants| {
            if let Some(value) = recursive {
                *include_descendants = value;
            }
            Ok(())
        })
        .await
    }

    /// Configure recursion before sending a single-instance purge. Options
    /// cannot change the purge target.
    ///
    /// # Errors
    /// In addition to [Self::purge_orchestration_state] errors, an invalid
    /// option retains its cause under [crate::failure_details::InvalidArgument].
    pub async fn purge_orchestration_state_with(
        &mut self,
        id: &str,
        configure: impl FnOnce(&mut bool) -> Result<()> + Send,
    ) -> Result<()> {
        let mut recursive = false;
        configure(&mut recursive).map_err(crate::failure_details::InvalidArgument::from)?;
        let result = self.purge(id, recursive).await?;
        ensure!(
            result.deleted_instance_count != 0,
            crate::ClientError::InstanceNotFound
        );
        Ok(())
    }
}
