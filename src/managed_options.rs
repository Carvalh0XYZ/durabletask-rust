//! Offline managed scheduler configuration and blocking request interceptors.
//! Adapted from Microsoft durabletask-go/durabletaskscheduler and
//! durabletask-python/durabletask-azuremanaged. No provider is selected implicitly.
use crate::{
    connection_options::{ConnectionOptions, CredentialSpec, Identity},
    resilience::ClientPolicy,
    resource_id::{AsyncCredential, Clock, Mode, Role, Scheduler, SyncCredential},
    sandbox_profile::WorkerProfile,
};
use anyhow::{Context, Result, bail, ensure};
use std::time::Duration;
use tonic::{
    Request, Status,
    metadata::{AsciiMetadataValue, MetadataMap},
    service::Interceptor,
};

/// Project case-sensitive programmatic Go authentication names. Connection
/// strings have their own case-insensitive parser in [ConnectionOptions].
///
/// # Errors
/// Rejects unknown and empty names.
pub fn credential_spec(name: &str, identity: &Identity) -> Result<CredentialSpec> {
    let mode = match name {
        "None" => Mode::None,
        "TokenCredential" => Mode::TokenCredential,
        "DefaultAzure" => Mode::DefaultAzure,
        "ManagedIdentity" => Mode::ManagedIdentity,
        "WorkloadIdentity" => Mode::WorkloadIdentity,
        "Environment" => Mode::Environment,
        "AzureCLI" => Mode::AzureCLI,
        "AzurePowerShell" => Mode::AzurePowerShell,
        "InteractiveBrowser" => Mode::InteractiveBrowser,
        _ => bail!("unsupported DTS authentication type {name:?}"),
    };
    Ok(identity.for_mode(mode))
}
/// Select a programmatic authentication mode and validate the proposed change.
///
/// # Errors
/// Rejects unknown modes or a configuration incompatible with the new mode.
pub fn set_authentication<C>(options: &mut ConnectionOptions<C>, name: &str) -> Result<()> {
    let next = credential_spec(name, &options.identity)?.mode;
    let before = options.mode.replace(next);
    if let Err(e) = options.validate() {
        options.mode = before;
        return Err(e);
    }
    Ok(())
}
/// Invoke an Azure Identity provider factory for a named identity mode.
///
/// # Errors
/// Rejects non-identity modes and propagates provider construction errors.
pub fn resolve_provider<C>(
    name: &str,
    identity: &Identity,
    factory: impl FnOnce(CredentialSpec) -> Result<C>,
) -> Result<C> {
    let spec = credential_spec(name, identity)?;
    ensure!(
        !matches!(spec.mode, Mode::None | Mode::TokenCredential),
        "unsupported DTS authentication type {name:?}"
    );
    factory(spec)
}
/// Validate an optional configuration at a foreign-language boundary.
///
/// # Errors
/// Rejects an absent configuration or invalid connection options.
pub fn validate_options<C>(options: Option<&ConnectionOptions<C>>) -> Result<String> {
    options.context("options are required")?.validate()
}

/// Signed transport overrides from external configuration.
#[derive(Clone, Copy, Debug)]
pub enum SignedLimit {
    ReceiveBytes(i64),
    SendBytes(i64),
    KeepaliveSeconds(i64),
    KeepaliveTimeoutSeconds(i64),
    MaximumTimerSeconds(i64),
    RecreateSeconds(i32),
}
impl SignedLimit {
    /// Check the conversion before updating a single SDK limit. Validate the
    /// full configuration after setting all interdependent fields.
    ///
    /// # Errors
    /// Rejects negative or unrepresentable values.
    pub fn apply<C>(self, options: &mut ConnectionOptions<C>) -> Result<()> {
        let limits = &mut options.limits;
        match self {
            Self::ReceiveBytes(n) => {
                limits.max_receive_bytes = n
                    .try_into()
                    .context("invalid maximum receive message size")?
            }
            Self::SendBytes(n) => {
                limits.max_send_bytes = n.try_into().context("invalid maximum send message size")?
            }
            Self::KeepaliveSeconds(n) => {
                limits.keepalive_interval =
                    Duration::from_secs(n.try_into().context("invalid keepalive time")?)
            }
            Self::KeepaliveTimeoutSeconds(n) => {
                limits.keepalive_timeout =
                    Duration::from_secs(n.try_into().context("invalid keepalive timeout")?)
            }
            Self::MaximumTimerSeconds(n) => {
                limits.max_timer_interval =
                    Duration::from_secs(n.try_into().context("invalid maximum timer interval")?)
            }
            Self::RecreateSeconds(n) => {
                limits.recovery =
                    ClientPolicy::new(limits.recovery.threshold().try_into()?, f64::from(n))
                        .context("invalid channel recreate minimum interval")?
            }
        }
        Ok(())
    }
}
/// Generate a Go-format worker ID once per worker, before reconnects.
#[must_use]
pub fn default_worker_id() -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        })
        .unwrap_or_else(|| "unknown-host".into());
    format!(
        "{host},{},{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    )
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcRole {
    Client,
    Worker,
}

/// Go-compatible per-RPC credentials for a blocking transport. This adapter
/// uses Go's development-build agent label unless a user agent is supplied.
/// Use only with the validated destination and enforce [Self::requires_tls].
pub struct GoRpc {
    scheduler: Scheduler<SyncCredential>,
    credential: Option<SyncCredential>,
    scope: String,
    agent: AsciiMetadataValue,
}
impl GoRpc {
    /// Validate and prepare a client or worker. Token acquisition is lazy.
    ///
    /// # Errors
    /// Rejects invalid settings or metadata and propagates factory errors.
    pub fn new(
        options: Option<&ConnectionOptions<SyncCredential>>,
        role: RpcRole,
        clock: Clock,
        factory: impl FnOnce(CredentialSpec) -> Result<SyncCredential>,
    ) -> Result<Self> {
        let prepared = options
            .context("options are required")?
            .prepare(None, factory)?;
        let (role, label) = match role {
            RpcRole::Client => (Role::Client, "DurableTaskClient"),
            RpcRole::Worker => {
                let worker = if prepared.worker_id.is_empty() {
                    default_worker_id()
                } else {
                    prepared.worker_id
                };
                (Role::Worker(worker), "DurableTaskWorker")
            }
        };
        let agent = if prepared.user_agent.is_empty() {
            format!("durabletask-go/dev ({label})")
        } else {
            prepared.user_agent
        };
        let provider = prepared
            .scheduler
            .prepare(None, |_| bail!("unresolved credential"))?;
        Ok(Self {
            scheduler: provider.rpc(role, clock)?,
            scope: provider.scope().into(),
            credential: prepared.scheduler.credential,
            agent: agent.parse()?,
        })
    }
    #[must_use]
    pub fn requires_tls(&self) -> bool {
        self.credential.is_some()
    }
    #[must_use]
    pub fn credential(&self) -> Option<&SyncCredential> {
        self.credential.as_ref()
    }
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }
    #[must_use]
    pub fn endpoint(&self) -> &str {
        self.scheduler.endpoint()
    }
}
impl Interceptor for GoRpc {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        let headers = self
            .scheduler
            .metadata_sync()
            .map_err(|_| Status::unavailable("scheduler credential unavailable"))?;
        apply_metadata(request.metadata_mut(), &headers, &self.agent);
        Ok(request)
    }
}

/// Prepare typed sandbox declarations without opening a channel. The caller
/// owns delivery to the configured scheduler and must use TLS with a credential.
pub struct SandboxActivitiesClient {
    host: String,
    scheduler: Scheduler<SyncCredential>,
}
impl SandboxActivitiesClient {
    /// Pin the scheduler audience and host without acquiring a token.
    ///
    /// # Errors
    /// Rejects invalid hosts, hubs, credentials on plaintext, and empty audiences.
    pub fn new(
        host: &str,
        hub: &str,
        region: Option<&str>,
        resource: Option<&str>,
        credential: Option<SyncCredential>,
        clock: Clock,
    ) -> Result<Self> {
        let mut options = ConnectionOptions::new(host, hub, region);
        options.mode = Some(if credential.is_some() {
            Mode::TokenCredential
        } else {
            Mode::None
        });
        options.credential = credential;
        if let Some(id) = resource {
            options.resource_id = id.into();
        }
        let prepared = options
            .prepare(region, |_| bail!("unexpected identity factory"))
            .map_err(|e| {
                anyhow::anyhow!("{}", e.to_string().replace("resource ID", "resource_id"))
            })?;
        let scheduler = prepared.scheduler.scheduler(
            Role::Client,
            region,
            |_| bail!("unresolved credential"),
            clock,
        )?;
        Ok(Self {
            host: host.into(),
            scheduler,
        })
    }
    #[must_use]
    pub fn host_address(&self) -> &str {
        &self.host
    }
    /// Attach task hub and authorization metadata to a declaration request.
    ///
    /// # Errors
    /// Propagates provider and metadata errors.
    pub fn declaration(&self, profile: WorkerProfile) -> Result<Request<WorkerProfile>> {
        let mut request = Request::new(profile);
        *request.metadata_mut() = self.scheduler.metadata_sync()?;
        Ok(request)
    }
}

/// Shared Python package metadata for an embedding application. Cache both
/// successful discovery and the fallback for a missing distribution.
pub struct PythonPackage<F> {
    lookup: F,
    agent: std::sync::OnceLock<String>,
}
impl<F: Fn(&str) -> Option<String>> PythonPackage<F> {
    pub fn new(lookup: F) -> Self {
        Self {
            lookup,
            agent: std::sync::OnceLock::new(),
        }
    }
    /// Prepare ordered Python metadata for a sync or async credential.
    ///
    /// # Errors
    /// Rejects invalid connection options, implicit credentials and invalid headers.
    pub fn interceptor<C: Clone>(
        &self,
        options: &ConnectionOptions<C>,
        role: RpcRole,
        clock: Clock,
    ) -> Result<PythonInterceptor<C>> {
        let prepared = options.prepare(None, |_| {
            bail!("supply an explicit credential or use anonymous mode")
        })?;
        let agent = self.agent.get_or_init(|| {
            let version =
                (self.lookup)("durabletask-azuremanaged").unwrap_or_else(|| "unknown".into());
            format!("durabletask-python/{version}")
        });
        let role = match role {
            RpcRole::Client => Role::Client,
            RpcRole::Worker => Role::Worker(if prepared.worker_id.is_empty() {
                default_worker_id()
            } else {
                prepared.worker_id
            }),
        };
        let scheduler =
            prepared
                .scheduler
                .scheduler(role, None, |_| bail!("unresolved credential"), clock)?;
        Ok(PythonInterceptor {
            scheduler,
            agent: agent.parse()?,
        })
    }
}

/// Python metadata interceptor with a per-instance credential cache.
pub struct PythonInterceptor<C> {
    scheduler: Scheduler<C>,
    agent: AsciiMetadataValue,
}
impl<C> PythonInterceptor<C> {
    /// Ordered static headers, before token acquisition.
    pub fn headers(&self) -> impl Iterator<Item = (&'static str, &str)> {
        [
            ("taskhub", self.scheduler.hub().expect("validated task hub")),
            (
                "x-user-agent",
                self.agent.to_str().expect("validated user agent"),
            ),
        ]
        .into_iter()
        .chain(self.scheduler.worker_id().map(|id| ("workerid", id)))
    }
}
impl Interceptor for PythonInterceptor<SyncCredential> {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        let headers = self
            .scheduler
            .metadata_sync()
            .map_err(|_| Status::unavailable("scheduler credential unavailable"))?;
        apply_metadata(request.metadata_mut(), &headers, &self.agent);
        Ok(request)
    }
}
impl PythonInterceptor<AsyncCredential> {
    /// Apply task hub, agent, worker and authorization headers asynchronously.
    ///
    /// # Errors
    /// Propagates provider errors without sending the request.
    pub async fn intercept<T>(&self, mut request: Request<T>) -> Result<Request<T>> {
        let headers = self.scheduler.metadata().await?;
        apply_metadata(request.metadata_mut(), &headers, &self.agent);
        Ok(request)
    }
}

fn apply_metadata(target: &mut MetadataMap, headers: &MetadataMap, agent: &AsciiMetadataValue) {
    for key in ["taskhub", "workerid", "authorization"] {
        target.remove(key);
        if let Some(value) = headers.get(key) {
            target.insert(key, value.clone());
        }
    }
    target.insert("x-user-agent", agent.clone());
}
