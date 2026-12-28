//! A sequential, inline-history subset of Azure Durable Task Scheduler.
#[allow(clippy::doc_lazy_continuation)] // Preserve upstream protobuf comments.
pub mod wire {
    tonic::include_proto!("_");
}
pub mod blob_options;
pub mod session_recovery;
pub use memory_rewind::local_host;
pub mod archive_delivery;
pub mod channel_selection;
pub mod channels;
mod client_error;
pub mod client_lifecycle;
pub mod client_propagation;
pub mod codec_formats;
pub mod converter_types;
pub mod delivery_tracing;
pub mod export_delivery;
pub mod export_encoding;
pub mod export_stream;
pub mod go_tracing;
pub mod local_lifecycle;
pub mod managed_options;
pub mod managed_transport;
pub mod memory_query;
pub mod memory_rewind;
pub mod payload_failures;
pub mod payload_transport;
pub mod python_runtime;
pub mod python_schedules;
pub mod python_workflows;
pub mod retained_content;
pub mod sandbox_profile;
pub mod scheduler_client;
pub mod task_runtime;
pub mod typed_conversion;
pub mod worker_completion;
pub mod worker_filters;
pub mod worker_sessions;
pub use client_error::{ClientError, ClientError as RewindError, retryable_wait_rpc_error};
pub mod connection_options;
mod entity;
pub mod failure_details;
pub mod failure_properties;
mod filters;
pub use filters::VersionMatch;
mod history;
pub mod history_events;
mod history_serialization;
pub use history::{HistoryError, HistoryQuery, HistorySnapshot};
mod management;
pub use entity::{EntityId, EntityState, SignalEntityOptions, lower_invariant};
pub use management::{Metadata, purge_request, reuse_policy, start_request, terminate_request};
mod purge;
mod query;
pub use purge::{Purge, PurgeFilter, PurgeResult};
pub use query::{InstanceIdQuery, OrchestrationQuery};
pub mod composition;
pub mod entity_query;
mod replay;
pub use replay::{DeterministicMismatch, PythonExecutor, ReplayLogLevel, ReplaySafeLogger};
pub use replay::{
    activity_context, entity_turns, executor_turns, local_wait, task_cancel, task_registry,
    task_teardown, turn_history,
};
pub mod dispatch_recovery;
pub mod entity_locks;
pub mod export_client;
pub mod resilience;
pub mod resource_id;
mod rewind;
mod rewind_client;
pub mod rollover;
pub mod streamed_history;
pub mod tracing;
pub mod worker_drain;
pub mod worker_options;
pub use rewind::build_rewind_result;
pub mod entity_dispatch;
pub mod entity_worker;
pub mod export_models;
pub mod history_readers;
pub mod payload;
pub mod python_codec;
pub mod python_dispatch;
pub mod retained_history;
pub mod retry_policy;
pub mod schedule_input;
pub mod scheduled_models;
pub mod schedules;
mod tags;
pub mod version_compare;
pub mod version_reuse;
mod worker;
pub use replay::{Context, EventWait, PythonRetryPolicy, Retry, WaitCancelled, replay_turn};
pub use tags::{context_fields, user_tags};
pub use worker::{Progress, Workflow};

use anyhow::{Context as _, Result, ensure};
use serde_json::Value;
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use wire::{task_hub_sidecar_service_client::TaskHubSidecarServiceClient, *};

/// A gRPC connection scoped to one task hub.
#[derive(Clone)]
pub struct Client {
    rpc: TaskHubSidecarServiceClient<Channel>,
    endpoint: Endpoint,
    message_limits: Option<(usize, usize)>,
    user_agent: tonic::metadata::AsciiMetadataValue,
    recovery: resilience::ClientRecovery,
    hub: String,
    auth: Authentication,
    tracer: tracing::Tracer,
}

#[derive(Clone)]
enum Authentication {
    Anonymous,
    Callback(std::sync::Arc<dyn Fn() -> Result<String> + Send + Sync>),
    Scheduler(std::sync::Arc<resource_id::Scheduler<resource_id::AsyncCredential>>),
}

impl Client {
    /// Set the policy for future calls and work items on this client.
    pub fn set_tracer(&mut self, tracer: tracing::Tracer) {
        self.tracer = tracer;
    }

    /// Connect a prepared scheduler to an HTTPS endpoint. Token acquisition
    /// occurs on the first RPC and the cache survives channel recreation.
    pub async fn scheduler(
        scheduler: resource_id::Scheduler<resource_id::AsyncCredential>,
    ) -> Result<Self> {
        let endpoint = Self::tls_endpoint(scheduler.endpoint())?;
        let hub = scheduler.hub()?;
        let mut client = Self::connect_guarded(endpoint, hub).await?;
        client.auth = Authentication::Scheduler(std::sync::Arc::new(scheduler));
        Ok(client)
    }

    /// Connect to an unencrypted loopback emulator.
    ///
    /// # Errors
    /// Rejects an empty hub or a failed connection.
    pub async fn emulator(port: u16, hub: &str) -> Result<Self> {
        Self::connect_guarded(
            Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?,
            hub,
        )
        .await
    }

    /// Supply a fresh DTS access token per RPC. The caller owns credential refresh.
    ///
    /// # Errors
    /// Rejects an empty hub, an invalid HTTPS endpoint or a failed TLS connection.
    pub async fn managed(
        endpoint: &str,
        hub: &str,
        token: impl Fn() -> Result<String> + Send + Sync + 'static,
    ) -> Result<Self> {
        let mut client = Self::connect_guarded(Self::tls_endpoint(endpoint)?, hub).await?;
        client.auth = Authentication::Callback(std::sync::Arc::new(token));
        Ok(client)
    }

    fn tls_endpoint(endpoint: &str) -> Result<Endpoint> {
        let endpoint = Endpoint::from_shared(endpoint.to_owned())?;
        ensure!(
            endpoint.uri().scheme_str() == Some("https"),
            "DTS requires HTTPS"
        );
        Ok(endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?)
    }

    /// Connect with the default keepalive and message limits.
    async fn connect_guarded(endpoint: Endpoint, hub: &str) -> Result<Self> {
        let limits = connection_options::Limits::default();
        let endpoint = endpoint
            .http2_keep_alive_interval(limits.keepalive_interval)
            .keep_alive_timeout(limits.keepalive_timeout);
        let mut client = Self::connect(endpoint, hub).await?;
        client.message_limits = Some((limits.max_receive_bytes, limits.max_send_bytes));
        client.rpc = Self::apply_message_limits(client.rpc, client.message_limits);
        Ok(client)
    }

    async fn connect(endpoint: Endpoint, hub: &str) -> Result<Self> {
        ensure!(!hub.trim().is_empty(), "empty task hub");
        let limit = connection_options::Limits::default().hello_timeout;
        let endpoint = endpoint.connect_timeout(limit);
        // The endpoint's own limit covers TCP only, not a TLS handshake that stalls.
        let channel = tokio::time::timeout(limit, endpoint.connect())
            .await
            .context("scheduler connection timed out")??;
        Ok(Self {
            rpc: TaskHubSidecarServiceClient::new(channel),
            endpoint,
            message_limits: None,
            user_agent: concat!("durabletask-rust/", env!("CARGO_PKG_VERSION")).parse()?,
            recovery: Default::default(),
            hub: hub.into(),
            auth: Authentication::Anonymous,
            tracer: tracing::Tracer::disabled(),
        })
    }

    fn apply_message_limits(
        mut rpc: TaskHubSidecarServiceClient<Channel>,
        limits: Option<(usize, usize)>,
    ) -> TaskHubSidecarServiceClient<Channel> {
        if let Some((receive, send)) = limits {
            rpc = rpc.max_decoding_message_size(receive);
            if send != 0 {
                rpc = rpc.max_encoding_message_size(send);
            }
        }
        rpc
    }

    /// Configure failure tracking for future unary calls and clear the streak.
    pub fn set_client_policy(&mut self, policy: resilience::ClientPolicy) {
        self.recovery = resilience::ClientRecovery::new(policy);
    }

    fn finish<T>(
        &mut self,
        method: &str,
        result: Result<tonic::Response<T>, tonic::Status>,
    ) -> Result<T> {
        self.recovery
            .finish(method, result, std::time::Instant::now(), || {
                self.rpc = Self::apply_message_limits(
                    TaskHubSidecarServiceClient::new(self.endpoint.connect_lazy()),
                    self.message_limits,
                );
            })
            .map(tonic::Response::into_inner)
    }

    async fn request<T>(&self, body: T) -> Result<Request<T>> {
        let mut req = Request::new(body);
        let meta = req.metadata_mut();
        if let Authentication::Scheduler(scheduler) = &self.auth {
            *meta = scheduler.metadata().await?;
        } else {
            meta.insert("taskhub", self.hub.parse()?);
        }
        meta.insert("x-user-agent", self.user_agent.clone());
        if let Authentication::Callback(token) = &self.auth {
            let mut auth =
                tonic::metadata::MetadataValue::try_from(format!("Bearer {}", token()?))?;
            auth.set_sensitive(true);
            meta.insert("authorization", auth);
        }
        Ok(req)
    }

    /// Schedule a versioned orchestration.
    ///
    /// # Errors
    /// Returns identity validation, authentication and scheduler errors.
    pub async fn start(
        &mut self,
        id: &str,
        name: &str,
        version: &str,
        input: Value,
    ) -> Result<String> {
        self.schedule(start_request(id, name, Some(version), Some(input))?)
            .await
    }

    /// Wait for a terminal orchestration state including payloads.
    ///
    /// # Errors
    /// Returns authentication, timeout, transport and missing state errors.
    pub async fn wait(
        &mut self,
        id: &str,
        timeout: std::time::Duration,
    ) -> Result<OrchestrationState> {
        self.wait_until(id, timeout, false).await
    }

    /// One long poll until the caller's deadline. A transient error starts a
    /// new poll, as in Go.
    async fn wait_until(
        &mut self,
        id: &str,
        timeout: std::time::Duration,
        started: bool,
    ) -> Result<OrchestrationState> {
        use std::time::Duration;
        use tokio::time::Instant;
        const FIRST: Duration = Duration::from_millis(200);
        tokio::time::timeout(timeout, async {
            let begun = Instant::now();
            let mut pause = FIRST;
            loop {
                let mut req = self
                    .request(GetInstanceRequest {
                        instance_id: id.into(),
                        get_inputs_and_outputs: true,
                    })
                    .await?;
                req.set_timeout(timeout.saturating_sub(begun.elapsed()));
                let poll = Instant::now();
                let (method, result) = if started {
                    (
                        "/TaskHubSidecarService/WaitForInstanceStart",
                        self.rpc.wait_for_instance_start(req).await,
                    )
                } else {
                    (
                        "/TaskHubSidecarService/WaitForInstanceCompletion",
                        self.rpc.wait_for_instance_completion(req).await,
                    )
                };
                let again = matches!(&result, Err(status) if retryable_wait_rpc_error(status));
                match self.finish(method, result) {
                    Err(_) if again => {
                        if poll.elapsed() >= pause {
                            pause = FIRST;
                        }
                        // The outer deadline also bounds the final backoff and a stalled response body.
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(Duration::from_secs(15));
                    }
                    done => {
                        let reply = done?;
                        ensure!(reply.exists, "instance missing");
                        return reply.orchestration_state.context("instance missing");
                    }
                }
            }
        })
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))?
    }
}
