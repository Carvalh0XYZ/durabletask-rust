// Adapted from Microsoft durabletask-go/api/orchestration.go.
use crate::{
    Client, EntityId,
    wire::{OrchestrationStatus as Status, *},
};
use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Build a start request that distinguishes omitted input from JSON null.
///
/// # Errors
/// Rejects empty names, empty IDs and reserved entity IDs.
pub fn start_request(
    id: &str,
    name: &str,
    version: Option<&str>,
    input: Option<Value>,
) -> Result<CreateInstanceRequest> {
    ensure!(
        !id.is_empty() && !name.is_empty(),
        "instance ID and orchestration name required"
    );
    ensure!(id.parse::<EntityId>().is_err(), "reserved entity ID");
    Ok(CreateInstanceRequest {
        instance_id: id.into(),
        name: name.into(),
        version: version.map(str::to_owned),
        input: input.map(|v| v.to_string()),
        ..Default::default()
    })
}

/// Allow replacement only for stable statuses outside the deduplication list.
///
/// # Errors
/// Rejects transient or unknown statuses.
pub fn reuse_policy(dedupe: &[i32]) -> Result<OrchestrationIdReusePolicy> {
    const STABLE: [Status; 7] = [
        Status::Running,
        Status::Completed,
        Status::Failed,
        Status::Canceled,
        Status::Terminated,
        Status::Pending,
        Status::Suspended,
    ];
    let stable = STABLE.map(i32::from);
    ensure!(
        dedupe.iter().all(|v| stable.contains(v)),
        "invalid orchestration dedupe status"
    );
    Ok(OrchestrationIdReusePolicy {
        replaceable_status: stable.into_iter().filter(|v| !dedupe.contains(v)).collect(),
    })
}

impl Status {
    /// Return whether the orchestration has reached a terminal status.
    pub fn is_complete(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Terminated
        )
    }
    /// Return whether the orchestration is still pending, active or suspended.
    pub fn is_running(self) -> bool {
        !self.is_complete()
    }
}

/// Compact status for cross-SDK JSON. Preserve unknown numeric values.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Metadata {
    /// Orchestration instance ID.
    pub id: String,
    /// Runtime status code, including codes unknown to this SDK.
    #[serde(with = "status_json")]
    pub status: i32,
}
mod status_json {
    use super::*;
    use serde::{Deserializer, Serializer, de::Error};
    pub fn serialize<S: Serializer>(code: &i32, s: S) -> Result<S::Ok, S::Error> {
        match Status::try_from(*code) {
            Ok(v) => s.serialize_str(v.as_str_name().trim_start_matches("ORCHESTRATION_STATUS_")),
            Err(_) => s.serialize_str(&code.to_string()),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
        let v = String::deserialize(d)?;
        Status::from_str_name(&format!("ORCHESTRATION_STATUS_{v}"))
            .map(i32::from)
            .or_else(|| v.parse().ok())
            .ok_or_else(|| D::Error::custom("invalid orchestration status"))
    }
}

/// Build a termination request with optional output.
pub fn terminate_request(id: &str, output: Option<Value>, recursive: bool) -> TerminateRequest {
    TerminateRequest {
        instance_id: id.into(),
        output: output.map(|v| v.to_string()),
        recursive,
    }
}
/// Select a single orchestration and optionally its descendants.
pub fn purge_request(id: &str, recursive: bool) -> PurgeInstancesRequest {
    PurgeInstancesRequest {
        request: Some(purge_instances_request::Request::InstanceId(id.into())),
        is_orchestration: true,
        recursive,
    }
}

impl Client {
    /// Submit a start request to the scheduler.
    ///
    /// # Errors
    /// Returns identity validation, authentication and service errors.
    pub async fn schedule(&mut self, mut req: CreateInstanceRequest) -> Result<String> {
        ensure!(
            !req.instance_id.is_empty()
                && !req.name.is_empty()
                && req.instance_id.parse::<EntityId>().is_err(),
            "invalid workflow identity"
        );
        let span = self.tracer.trace_request(&mut req);
        crate::tracing::Tracer::rpc(span, self.submit_start(req)).await
    }

    pub(crate) async fn submit_start(&mut self, req: CreateInstanceRequest) -> Result<String> {
        let result = self.rpc.start_instance(self.request(req).await?).await;
        Ok(self
            .finish("/TaskHubSidecarService/StartInstance", result)
            .map_err(|e| crate::ClientError::service("schedule orchestration", e))?
            .instance_id)
    }
    /// Return the current state, or None when the instance does not exist.
    ///
    /// # Errors
    /// Returns authentication, transport, service and malformed response errors.
    pub async fn get(&mut self, id: &str, payloads: bool) -> Result<Option<OrchestrationState>> {
        let req = self
            .request(GetInstanceRequest {
                instance_id: id.into(),
                get_inputs_and_outputs: payloads,
            })
            .await?;
        let result = self.rpc.get_instance(req).await;
        let res = self.finish("/TaskHubSidecarService/GetInstance", result)?;
        if !res.exists {
            return Ok(None);
        }
        Ok(Some(
            res.orchestration_state
                .context("missing orchestration state")?,
        ))
    }
    /// Send a named event to an orchestration.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn raise_event(&mut self, id: &str, name: &str, input: Option<Value>) -> Result<()> {
        self.send_event_request(RaiseEventRequest {
            instance_id: id.into(),
            name: name.into(),
            input: input.map(|v| v.to_string()),
        })
        .await
    }

    pub(crate) async fn send_event_request(&mut self, body: RaiseEventRequest) -> Result<()> {
        let span = self.tracer.start_event(&body.name, &body.instance_id);
        crate::tracing::Tracer::rpc(span, self.submit_event(body)).await
    }

    pub(crate) async fn submit_event(&mut self, body: RaiseEventRequest) -> Result<()> {
        let req = self.request(body).await?;
        let result = self.rpc.raise_event(req).await;
        self.finish("/TaskHubSidecarService/RaiseEvent", result)?;
        Ok(())
    }
    /// Request termination, optionally including descendants.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn terminate(
        &mut self,
        id: &str,
        output: Option<Value>,
        recursive: bool,
    ) -> Result<()> {
        let result = self
            .rpc
            .terminate_instance(
                self.request(terminate_request(id, output, recursive))
                    .await?,
            )
            .await;
        self.finish("/TaskHubSidecarService/TerminateInstance", result)?;
        Ok(())
    }
    /// Purge an instance and return the wire response.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn purge(&mut self, id: &str, recursive: bool) -> Result<PurgeInstancesResponse> {
        self.send_purge(purge_request(id, recursive)).await
    }

    pub(crate) async fn send_purge(
        &mut self,
        req: PurgeInstancesRequest,
    ) -> Result<PurgeInstancesResponse> {
        let result = self.rpc.purge_instances(self.request(req).await?).await;
        self.finish("/TaskHubSidecarService/PurgeInstances", result)
            .map_err(|e| crate::ClientError::service("purge instances", e))
    }
    /// Suspend an orchestration until a resume request.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn suspend(&mut self, id: &str, reason: Option<String>) -> Result<()> {
        let result = self
            .rpc
            .suspend_instance(
                self.request(SuspendRequest {
                    instance_id: id.into(),
                    reason,
                })
                .await?,
            )
            .await;
        self.finish("/TaskHubSidecarService/SuspendInstance", result)?;
        Ok(())
    }
    /// Resume a suspended orchestration.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn resume(&mut self, id: &str, reason: Option<String>) -> Result<()> {
        let result = self
            .rpc
            .resume_instance(
                self.request(ResumeRequest {
                    instance_id: id.into(),
                    reason,
                })
                .await?,
            )
            .await;
        self.finish("/TaskHubSidecarService/ResumeInstance", result)?;
        Ok(())
    }
    /// Restart an orchestration and return its assigned instance ID.
    ///
    /// # Errors
    /// Propagates authentication, transport and service errors.
    pub async fn restart(&mut self, id: &str, new_id: bool) -> Result<String> {
        let req = self
            .request(RestartInstanceRequest {
                instance_id: id.into(),
                restart_with_new_instance_id: new_id,
            })
            .await?;
        let result = self.rpc.restart_instance(req).await;
        Ok(self
            .finish("/TaskHubSidecarService/RestartInstance", result)
            .map_err(|e| crate::ClientError::service("restart instance", e))?
            .instance_id)
    }
}

impl Client {
    /// Wait for an orchestration to start and return its state.
    ///
    /// # Errors
    /// Returns authentication, timeout, transport and missing state errors.
    pub async fn wait_started(
        &mut self,
        id: &str,
        timeout: std::time::Duration,
    ) -> Result<OrchestrationState> {
        self.wait_until(id, timeout, true).await
    }
}

// Python OrchestrationState accessors use the configured type's decoder.
impl OrchestrationState {
    /// Deserialize the optional input.
    ///
    /// # Errors
    /// Returns a JSON error for malformed or incompatible input.
    pub fn decode_input<'a, T: Deserialize<'a>>(&'a self) -> serde_json::Result<Option<T>> {
        self.input.as_deref().map(serde_json::from_str).transpose()
    }
    /// Deserialize the optional output.
    ///
    /// # Errors
    /// Returns a JSON error for malformed or incompatible output.
    pub fn decode_output<'a, T: Deserialize<'a>>(&'a self) -> serde_json::Result<Option<T>> {
        self.output.as_deref().map(serde_json::from_str).transpose()
    }
    /// Deserialize the optional custom status.
    ///
    /// # Errors
    /// Returns a JSON error for malformed or incompatible custom status.
    pub fn decode_custom_status<'a, T: Deserialize<'a>>(&'a self) -> serde_json::Result<Option<T>> {
        self.custom_status
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }
}
