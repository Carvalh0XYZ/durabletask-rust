//! Immutable dial settings shared by intake, completion and replacement channels.
use super::*;
use crate::resource_id::{Prepared, Role, Scheduler};
use std::sync::OnceLock;
use tonic::{
    codegen::http::Uri,
    transport::{Certificate, ClientTlsConfig, Endpoint},
};

/// A validated connector retains the selected provider and the original resource
/// spelling. Each physical channel gets an independent scheduler cache.
pub struct PreparedConnector<C> {
    options: ConnectionOptions<C>,
    audience: Prepared<C>,
    root: Option<Certificate>,
    origin: OnceLock<Uri>,
}

impl<C: Clone> PreparedConnector<C> {
    /// Select the provider once. No channel is opened and no token is requested.
    ///
    /// # Errors
    /// Returns configuration and provider construction errors.
    pub fn prepare(
        options: &ConnectionOptions<C>,
        role: RpcRole,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<C>,
    ) -> Result<Self> {
        let prepared = options.prepare(region, factory)?;
        let worker_id = match role {
            RpcRole::Client => String::new(),
            RpcRole::Worker if prepared.worker_id.is_empty() => default_worker_id(),
            RpcRole::Worker => prepared.worker_id,
        };
        let scheduler = prepared.scheduler;
        let audience =
            scheduler.prepare(None, |_| anyhow::bail!("unresolved scheduler provider"))?;
        // The selected provider already owns the projected identity. Reapplying
        // identity fields to an explicit provider would invalidate its options.
        let options = ConnectionOptions {
            endpoint: scheduler.endpoint,
            hub: scheduler.hub,
            resource_id: scheduler.resource_id,
            mode: Some(scheduler.mode),
            credential: scheduler.credential,
            allow_insecure: options.allow_insecure,
            worker_id,
            user_agent: prepared.user_agent,
            limits: prepared.limits,
            identity: Default::default(),
        };
        Ok(Self {
            options,
            audience,
            root: None,
            origin: OnceLock::new(),
        })
    }

    pub fn scope(&self) -> &str {
        self.audience.scope()
    }

    pub fn limits(&self) -> Limits {
        self.options.limits
    }

    /// Empty selects the SDK's role-specific user agent.
    pub fn user_agent(&self) -> &str {
        &self.options.user_agent
    }

    /// Create the per-channel metadata and cache from the pinned audience.
    ///
    /// # Errors
    /// Returns invalid metadata errors.
    pub fn scheduler(&self, clock: Clock) -> Result<Scheduler<C>> {
        let role = if self.options.worker_id.is_empty() {
            Role::Client
        } else {
            Role::Worker(self.options.worker_id.clone())
        };
        self.audience.rpc(role, clock)
    }
}

impl PreparedConnector<AsyncCredential> {
    /// Open a scheduler with a caller-designated PEM trust bundle instead
    /// of platform roots. The SDK verifies the prepared HTTPS endpoint's
    /// hostname and certificate chain on every physical connection.
    ///
    /// # Errors
    /// Rejects non-HTTPS endpoints, invalid options, TLS and Hello failures.
    pub async fn open_with_root(
        mut self,
        root: Certificate,
        clock: Clock,
        settings: TransportOptions,
    ) -> Result<ManagedTransport> {
        ensure!(
            self.options.endpoint.starts_with("https://"),
            "a designated trust root requires HTTPS"
        );
        settings.validate()?;
        self.root = Some(root);
        let role = if self.options.worker_id.is_empty() {
            RpcRole::Client
        } else {
            RpcRole::Worker
        };
        ManagedTransport::open(role, || Ok(Arc::new(self)), clock, Arc::new(settings)).await
    }

    /// Only an SDK dial can establish provenance. Redials reuse its endpoint
    /// and TLS policy. Preparing options alone leaves the origin unknown.
    pub(crate) fn verified_origin(&self) -> Option<Uri> {
        self.origin.get().cloned()
    }

    pub(super) fn same_destination(&self, other: &Self) -> bool {
        self.verified_origin()
            .is_some_and(|origin| Some(origin) == other.verified_origin())
            && self.root.as_ref().map(Certificate::get_ref)
                == other.root.as_ref().map(Certificate::get_ref)
    }

    pub(super) async fn connect(&self, clock: Clock) -> Result<Client> {
        let client = match &self.root {
            Some(root) => self.connect_with_root(root, clock).await?,
            None => {
                self.options
                    .connect(
                        None,
                        |_| anyhow::bail!("unresolved scheduler provider"),
                        clock,
                    )
                    .await?
            }
        };
        // ConnectionOptions permits HTTP only for explicit anonymous loopback.
        self.origin.get_or_init(|| client.endpoint.uri().clone());
        Ok(client)
    }

    async fn connect_with_root(&self, root: &Certificate, clock: Clock) -> Result<Client> {
        let scheduler = self.scheduler(clock)?;
        let mut endpoint = Endpoint::from_shared(scheduler.endpoint().to_owned())?
            .tls_config(ClientTlsConfig::new().ca_certificate(root.clone()))?;
        let limits = self.limits();
        if !limits.keepalive_interval.is_zero() {
            endpoint = endpoint
                .http2_keep_alive_interval(limits.keepalive_interval)
                .keep_alive_timeout(limits.keepalive_timeout);
        }
        let mut client = Client::connect(endpoint, scheduler.hub()?)
            .await
            .context("connecting to scheduler with designated root")?;
        client.auth = crate::Authentication::Scheduler(Arc::new(scheduler));
        client.message_limits = Some((limits.max_receive_bytes, limits.max_send_bytes));
        client.rpc = Client::apply_message_limits(client.rpc, client.message_limits);
        client.set_client_policy(limits.recovery);
        client.user_agent = if self.user_agent().is_empty() {
            let role = if self.options.worker_id.is_empty() {
                "DurableTaskClient"
            } else {
                "DurableTaskWorker"
            };
            format!("durabletask-rust/{} ({role})", env!("CARGO_PKG_VERSION")).parse()?
        } else {
            self.user_agent().parse()?
        };
        Ok(client)
    }
}

impl ChannelGeneration {
    pub(super) fn redial(&self) -> Result<Arc<Self>> {
        let Self(client, connector, clock) = self;
        let mut next = client.clone();
        next.auth = crate::Authentication::Scheduler(Arc::new(connector.scheduler(clock.clone())?));
        next.rpc = Client::apply_message_limits(
            TaskHubSidecarServiceClient::new(next.endpoint.connect_lazy()),
            next.message_limits,
        );
        Ok(Arc::new(Self(next, connector.clone(), clock.clone())))
    }
}

impl crate::managed_options::PythonInterceptor<crate::resource_id::SyncCredential> {
    /// Compose application hooks with the Python scheduler interceptor for
    /// the generated sidecar client's `with_interceptor` constructor.
    ///
    /// Keep this chain on the channel for the configured scheduler. The host
    /// must use TLS for credentialed connections. Rejected application headers
    /// stop the RPC before the scheduler acquires a token.
    pub fn with_interceptors(
        mut self,
        unary: Vec<Interceptor>,
        stream: Vec<Interceptor>,
    ) -> impl tonic::service::Interceptor {
        let hooks = TransportOptions {
            unary: unary.into_iter().map(Some).collect(),
            stream: stream.into_iter().map(Some).collect(),
            ..Default::default()
        };
        move |mut request: Request<()>| {
            let method = request
                .extensions()
                .get::<tonic::codegen::GrpcMethod<'static>>()
                .cloned()
                .ok_or_else(|| Status::invalid_argument("missing gRPC method"))?;
            hooks
                .intercept(method.method(), &mut request)
                .map_err(|_| Status::invalid_argument("application metadata rejected"))?;
            tonic::service::Interceptor::call(&mut self, request)
        }
    }
}
