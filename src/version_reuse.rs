//! Go-compatible defaults for top-level orchestration starts.
//!
//! See durabletask-go/client/client_grpc.go and api/orchestration.go.
//! Apply the policy to a generated request before submitting it through
//! [Client::with_default_version]. Reuse decisions remain with the service.
//!
//! # Examples
//!
//! ```
//! # use durabletask::{Client, wire::{CreateInstanceRequest, OrchestrationStatus}};
//! # async fn submit(client: &mut Client) -> anyhow::Result<String> {
//! let mut request = CreateInstanceRequest {
//!     name: "import".into(),
//!     instance_id: "batch-42".into(),
//!     ..Default::default()
//! };
//! request.set_dedupe_statuses(Some(&[
//!     OrchestrationStatus::Running.into(),
//!     OrchestrationStatus::Pending.into(),
//! ]))?;
//! let mut starts = client.with_default_version("v2");
//! starts.schedule(request).await
//! # }
//! ```

use crate::{Client, reuse_policy, wire::CreateInstanceRequest};
use anyhow::{Result, anyhow, ensure};
use ring::rand::{SecureRandom, SystemRandom};
use std::time::SystemTime;
use uuid::{Builder, Uuid};

impl CreateInstanceRequest {
    /// Apply the Go SDK's deduplication list to this start request.
    ///
    /// `None` clears any policy and restores the service default. An empty slice
    /// allows replacement in every stable status. Listing every stable status
    /// sends a present policy with no replaceable statuses.
    ///
    /// # Errors
    /// [reuse_policy] rejects unknown and transient status codes. On failure,
    /// the previous policy remains intact.
    pub fn set_dedupe_statuses(&mut self, statuses: Option<&[i32]>) -> Result<()> {
        self.orchestration_id_reuse_policy = statuses.map(reuse_policy).transpose()?;
        Ok(())
    }
}

/// A borrowed client for top-level starts with a common version default.
#[must_use]
#[non_exhaustive]
pub struct StartClient<'a> {
    client: &'a mut Client,
    default_version: &'a str,
}

impl Client {
    /// Borrow the client for starts that inherit a default version.
    ///
    /// An empty default leaves omitted versions absent. An explicit version,
    /// including an empty string, always wins. This does not change the
    /// underlying client's [Client::schedule] behavior.
    pub fn with_default_version<'a>(&'a mut self, version: &'a str) -> StartClient<'a> {
        StartClient {
            client: self,
            default_version: version,
        }
    }
}

impl StartClient<'_> {
    /// Submit one start with the scoped default and return the service's instance ID.
    ///
    /// Empty instance IDs request a generated UUID. Supply an explicit stable ID
    /// when later submissions must use the same deduplication policy and identity.
    ///
    /// # Errors
    /// Returns identity validation or ID generation errors and propagates
    /// authentication, transport and service errors from [Client::schedule].
    pub async fn schedule(&mut self, mut request: CreateInstanceRequest) -> Result<String> {
        ensure!(!request.name.is_empty(), "orchestration name required");
        if request.version.is_none() && !self.default_version.is_empty() {
            request.version = Some(self.default_version.to_owned());
        }
        if request.instance_id.is_empty() {
            request.instance_id = new_instance_id()?.to_string();
        }
        self.client.schedule(request).await
    }
}

// Client-side only. The pinned uuid crate exposes its v7 builder without the v7 feature.
fn new_instance_id() -> Result<Uuid> {
    let rng = SystemRandom::new();
    let mut entropy = [0; 10];
    if let Ok(elapsed) = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)
        && let Ok(millis) = u64::try_from(elapsed.as_millis())
        && millis < (1_u64 << 48)
        && rng.fill(&mut entropy).is_ok()
    {
        return Ok(Builder::from_unix_timestamp_millis(millis, &entropy).into_uuid());
    }
    // Go falls back to a random UUID when a time-ordered UUID is unavailable.
    let mut random = [0; 16];
    rng.fill(&mut random)
        .map_err(|_| anyhow!("could not generate an orchestration instance ID"))?;
    Ok(Builder::from_random_bytes(random).into_uuid())
}
