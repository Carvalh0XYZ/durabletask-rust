//! Scheduler connection strings and preflight checks for clients and workers.
//! The caller supplies a region snapshot and a credential factory. Parsing and
//! validation never open a token file, contact an endpoint or acquire a token.
use std::{net::Ipv6Addr, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use tonic::transport::Uri;

use crate::{
    resilience::{ClientPolicy, WorkerPolicy},
    resource_id::{Mode, Options},
};

/// Connection and worker defaults. A zero send limit leaves the limit unset.
/// A zero keepalive interval disables pings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub hello_timeout: Duration,
    pub max_receive_bytes: usize,
    pub max_send_bytes: usize,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
    pub max_timer_interval: Duration,
    pub recovery: ClientPolicy,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            hello_timeout: WorkerPolicy::default().hello_timeout(),
            max_receive_bytes: 64 * 1024 * 1024,
            max_send_bytes: 0,
            keepalive_interval: Duration::from_secs(120),
            keepalive_timeout: Duration::from_secs(20),
            max_timer_interval: Duration::from_secs(3 * 24 * 3600),
            recovery: ClientPolicy::default(),
        }
    }
}

impl Limits {
    fn effective(mut self) -> Result<Self> {
        let defaults = Self::default();
        if self.hello_timeout.is_zero() {
            self.hello_timeout = defaults.hello_timeout;
        }
        if self.max_timer_interval.is_zero() {
            self.max_timer_interval = defaults.max_timer_interval;
        }
        if self.max_receive_bytes == 0 {
            self.max_receive_bytes = defaults.max_receive_bytes;
        }
        for (direction, size) in [
            ("receive", self.max_receive_bytes),
            ("send", self.max_send_bytes),
        ] {
            ensure!(
                size == 0 || size >= 64 * 1024,
                "maximum {direction} message size must be at least 64 KiB"
            );
        }
        if !self.keepalive_interval.is_zero() {
            ensure!(
                self.keepalive_interval >= Duration::from_secs(30),
                "keepalive time must be at least 30 seconds"
            );
            if self.keepalive_timeout.is_zero() {
                self.keepalive_timeout = defaults.keepalive_timeout;
            }
            ensure!(
                self.keepalive_timeout < self.keepalive_interval,
                "keepalive timeout must be less than keepalive time"
            );
        }
        Ok(self)
    }
}

/// Provider configuration. A token file path is an opaque reference.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Identity {
    pub authority_host: String,
    pub client_id: String,
    pub tenant_id: String,
    pub token_file_path: String,
    pub additional_tenants: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CredentialSpec {
    pub mode: Mode,
    pub identity: Identity,
}

fn tenants<'a>(values: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    values
        .into_iter()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

impl Identity {
    /// Project only the fields consumed by this provider. Use
    /// [ConnectionOptions::prepare] to validate the entire configuration first.
    pub fn for_mode(&self, mode: Mode) -> CredentialSpec {
        let mut identity = Self::default();
        match mode {
            Mode::None | Mode::TokenCredential => {}
            Mode::ManagedIdentity => identity.client_id = self.client_id.trim().into(),
            Mode::Environment => identity.authority_host = self.authority_host.trim().into(),
            Mode::DefaultAzure
            | Mode::AzureCLI
            | Mode::AzurePowerShell
            | Mode::WorkloadIdentity
            | Mode::InteractiveBrowser => {
                identity.tenant_id = self.tenant_id.trim().into();
                identity.additional_tenants =
                    tenants(self.additional_tenants.iter().map(String::as_str));
                if !matches!(mode, Mode::AzureCLI | Mode::AzurePowerShell) {
                    identity.authority_host = self.authority_host.trim().into();
                }
                if matches!(mode, Mode::WorkloadIdentity | Mode::InteractiveBrowser) {
                    identity.client_id = self.client_id.trim().into();
                }
                if mode == Mode::WorkloadIdentity {
                    identity.token_file_path = self.token_file_path.trim().into();
                }
            }
        }
        CredentialSpec { mode, identity }
    }

    fn validate(&self, mode: Mode) -> Result<()> {
        if !self.authority_host.is_empty() {
            let authority = self.authority_host.trim();
            ensure!(
                authority.contains("://")
                    && endpoint_url(authority).is_ok_and(|url| url.starts_with("https://")),
                "AuthorityHost must be an HTTPS authority URL"
            );
            ensure!(
                !matches!(
                    mode,
                    Mode::ManagedIdentity | Mode::AzureCLI | Mode::AzurePowerShell
                ),
                "Authentication {mode:?} does not use AuthorityHost"
            );
        }
        if matches!(mode, Mode::None | Mode::TokenCredential) {
            let mut fields = Vec::new();
            for (key, value) in [
                ("AuthorityHost", &self.authority_host),
                ("ClientID", &self.client_id),
                ("TenantID", &self.tenant_id),
                ("TokenFilePath", &self.token_file_path),
            ] {
                if !value.trim().is_empty() {
                    fields.push(key);
                }
            }
            if self.additional_tenants.iter().any(|s| !s.trim().is_empty()) {
                fields.push("AdditionallyAllowedTenants");
            }
            ensure!(
                fields.is_empty(),
                "Authentication {mode:?} does not use {}",
                fields.join(", ")
            );
        }
        Ok(())
    }
}

/// Raw options. An omitted programmatic mode selects DefaultAzure.
/// Only TokenCredential accepts an explicit credential.
pub struct ConnectionOptions<C> {
    pub endpoint: String,
    pub hub: String,
    pub resource_id: String,
    pub mode: Option<Mode>,
    pub credential: Option<C>,
    pub allow_insecure: bool,
    pub worker_id: String,
    pub user_agent: String,
    pub identity: Identity,
    pub limits: Limits,
}

/// An owned snapshot. The scheduler has a normalized endpoint and either an
/// explicit provider or anonymous authentication. Limits and metadata overrides
/// are available to the transport owner. They do not reconfigure existing clients.
pub struct PreparedConnection<C> {
    pub scheduler: Options<C>,
    pub worker_id: String,
    pub user_agent: String,
    pub identity: Identity,
    pub limits: Limits,
}

impl<C> ConnectionOptions<C> {
    pub fn new(endpoint: &str, hub: &str, region: Option<&str>) -> Self {
        let scheduler = Options::<()>::new(endpoint, hub, region);
        Self {
            endpoint: scheduler.endpoint,
            hub: scheduler.hub,
            resource_id: scheduler.resource_id,
            mode: Some(scheduler.mode),
            credential: None,
            allow_insecure: false,
            worker_id: String::new(),
            user_agent: String::new(),
            identity: Identity::default(),
            limits: Limits::default(),
        }
    }

    pub fn with_credential(endpoint: &str, hub: &str, region: Option<&str>, credential: C) -> Self {
        Self {
            mode: Some(Mode::TokenCredential),
            credential: Some(credential),
            ..Self::new(endpoint, hub, region)
        }
    }

    /// Parse a scheduler connection string. The last occurrence of each key wins.
    /// Authentication=None explicitly permits an anonymous plaintext endpoint.
    pub fn parse(input: &str, region: Option<&str>) -> Result<Self> {
        let mut options = Self::new("", "", region);
        let mut authentication = "";
        let mut resource = "";
        for segment in input.split(';').filter(|s| !s.trim().is_empty()) {
            let (key, raw) = segment
                .split_once('=')
                .context("invalid connection string segment")?;
            let value = raw.trim();
            match key.trim().to_ascii_lowercase().as_str() {
                "endpoint" => options.endpoint = value.into(),
                "taskhub" => options.hub = value.into(),
                "authentication" => authentication = value,
                "resourceid" => resource = raw,
                "authorityhost" => options.identity.authority_host = value.into(),
                "clientid" => options.identity.client_id = value.into(),
                "tenantid" => options.identity.tenant_id = value.into(),
                "tokenfilepath" => options.identity.token_file_path = value.into(),
                "additionallyallowedtenants" => {
                    options.identity.additional_tenants = tenants(value.split(','))
                }
                _ => bail!("unsupported connection string key"),
            }
        }
        ensure!(!options.endpoint.is_empty(), "missing required Endpoint");
        ensure!(!options.hub.is_empty(), "missing required TaskHub");
        let mode = match authentication.to_ascii_lowercase().as_str() {
            "" => bail!("missing required Authentication"),
            "none" => Mode::None,
            "defaultazure" => Mode::DefaultAzure,
            "managedidentity" => Mode::ManagedIdentity,
            "workloadidentity" => Mode::WorkloadIdentity,
            "environment" => Mode::Environment,
            "azurecli" => Mode::AzureCLI,
            "azurepowershell" => Mode::AzurePowerShell,
            "interactivebrowser" => Mode::InteractiveBrowser,
            "tokencredential" => {
                bail!("TokenCredential requires ConnectionOptions::with_credential")
            }
            "visualstudio" | "visualstudiocode" => {
                bail!("unsupported IDE provider, supply an explicit TokenCredential")
            }
            _ => bail!("unsupported Authentication value"),
        };
        options.mode = Some(mode);
        options.allow_insecure = mode == Mode::None;
        if !resource.is_empty() {
            options.resource_id = resource.into();
        }
        options.validate()?;
        Ok(options)
    }

    /// Validate every field and return the endpoint with an explicit scheme.
    pub fn validate(&self) -> Result<String> {
        Ok(self.checked()?.0)
    }

    /// Bind the generated sidecar client to an existing anonymous transport.
    /// The caller owns the transport and supplies task hub metadata. The
    /// request authority retains the effective HTTP port, including port 80.
    /// This method performs no dialing or credential acquisition.
    ///
    /// # Errors
    /// Rejects invalid options, encrypted origins and credentials.
    pub fn plaintext_sidecar<T>(
        &self,
        transport: T,
    ) -> Result<crate::wire::task_hub_sidecar_service_client::TaskHubSidecarServiceClient<T>>
    where
        T: tonic::client::GrpcService<tonic::body::Body, ResponseBody = tonic::body::Body>,
        T::Error: Into<tonic::codegen::StdError>,
    {
        let (endpoint, limits) = self.checked()?;
        let origin = plaintext_origin(&endpoint)?;
        let mut rpc =
            crate::wire::task_hub_sidecar_service_client::TaskHubSidecarServiceClient::with_origin(
                transport, origin,
            )
            .max_decoding_message_size(limits.max_receive_bytes);
        if limits.max_send_bytes != 0 {
            rpc = rpc.max_encoding_message_size(limits.max_send_bytes);
        }
        Ok(rpc)
    }

    fn checked(&self) -> Result<(String, Limits)> {
        ensure!(!self.hub.trim().is_empty(), "task hub name is required");
        for (name, value) in [
            ("task hub name", &self.hub),
            ("worker ID", &self.worker_id),
            ("user agent", &self.user_agent),
        ] {
            ensure!(
                value.trim() == value.as_str(),
                "{name} cannot have leading or trailing whitespace"
            );
            ensure!(
                !value.contains(['\r', '\n']),
                "{name} cannot contain newlines"
            );
            ensure!(
                value.bytes().all(|byte| matches!(byte, 32..=126)),
                "invalid {name} metadata"
            );
        }
        let limits = self.limits.effective()?;
        let endpoint = endpoint_url(&self.endpoint)?;
        let mode = self.mode.unwrap_or_default();
        match (mode, self.credential.is_some()) {
            (Mode::TokenCredential, false) => {
                bail!("TokenCredential authentication requires a credential")
            }
            (Mode::DefaultAzure, true) => {
                bail!("use Authentication TokenCredential for an explicit credential")
            }
            (Mode::TokenCredential, true) | (_, false) => {}
            (_, true) => bail!("credential is invalid for Authentication {mode:?}"),
        }
        self.identity.validate(mode)?;
        if endpoint.starts_with("http://") {
            ensure!(
                self.allow_insecure,
                "plaintext endpoint requires AllowInsecureConnection"
            );
            ensure!(
                mode == Mode::None,
                "plaintext endpoint cannot be used with credentials"
            );
        }
        // Borrow the credential to reuse audience validation without cloning it
        // or invoking a provider. The provider receives the authority separately.
        Options {
            endpoint: endpoint.clone(),
            hub: self.hub.clone(),
            resource_id: self.resource_id.clone(),
            mode,
            credential: self.credential.as_ref(),
            authority_host: String::new(),
        }
        .validate()?;
        Ok((endpoint, limits))
    }

    /// Validate first, then construct at most one provider. The factory must
    /// honor the requested provider settings or return an error. Token
    /// acquisition remains the responsibility of the per-RPC credential.
    pub fn prepare(
        &self,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<C>,
    ) -> Result<PreparedConnection<C>>
    where
        C: Clone,
    {
        let (endpoint, limits) = self.checked()?;
        let credential = match self.mode.unwrap_or_default() {
            Mode::None => None,
            Mode::TokenCredential => self.credential.clone(),
            mode => Some(factory(self.identity.for_mode(mode))?),
        };
        let mut scheduler = Options::new(&endpoint, &self.hub, region);
        if !self.resource_id.is_empty() {
            scheduler.resource_id = self.resource_id.trim().into();
        }
        scheduler.mode = if credential.is_some() {
            Mode::TokenCredential
        } else {
            Mode::None
        };
        scheduler.credential = credential;
        Ok(PreparedConnection {
            scheduler,
            worker_id: self.worker_id.clone(),
            user_agent: self.user_agent.clone(),
            identity: self.identity.clone(),
            limits,
        })
    }
}

fn endpoint_url(input: &str) -> Result<String> {
    let input = input.trim();
    ensure!(!input.is_empty(), "DTS endpoint is required");
    let (scheme, rest) = input.split_once("://").unwrap_or(("https", input));
    let scheme = scheme.to_ascii_lowercase();
    ensure!(
        matches!(scheme.as_str(), "http" | "https"),
        "invalid DTS endpoint scheme"
    );
    ensure!(!rest.contains('@'), "DTS endpoint cannot include user info");
    ensure!(
        !rest.contains('?'),
        "DTS endpoint cannot include query parameters"
    );
    ensure!(
        !rest.contains('#'),
        "DTS endpoint cannot include a fragment"
    );
    let host_port = rest.strip_suffix('/').unwrap_or(rest);
    ensure!(
        !host_port.is_empty() && !host_port.starts_with(':') && !host_port.starts_with('/'),
        "DTS endpoint must include a host"
    );
    ensure!(
        !host_port.contains('/'),
        "DTS endpoint cannot include a path"
    );
    let url = format!("{scheme}://{host_port}");
    let uri: Uri = url.parse().context("invalid DTS endpoint")?;
    let host = uri.host().context("DTS endpoint must include a host")?;
    ensure!(!host.is_empty(), "DTS endpoint must include a host");
    if let Some(ip) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        ensure!(ip.parse::<Ipv6Addr>().is_ok(), "invalid DTS endpoint");
    } else {
        ensure!(
            host.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_')),
            "invalid DTS endpoint"
        );
    }
    if host_port != host {
        let port = host_port
            .strip_prefix(host)
            .and_then(|s| s.strip_prefix(':'))
            .context("invalid DTS endpoint")?;
        ensure!(
            port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok(),
            "invalid DTS endpoint port"
        );
    }
    Ok(url)
}

// Only validated options reach this point. Keep bracketed IPv6 literals intact.
fn plaintext_origin(endpoint: &str) -> Result<Uri> {
    let uri: Uri = endpoint.parse()?;
    ensure!(
        uri.scheme_str() == Some("http"),
        "expected an anonymous plaintext endpoint"
    );
    if uri.port_u16().is_some() {
        return Ok(uri);
    }
    let authority = uri.authority().context("missing scheduler authority")?;
    Ok(format!("http://{authority}:80").parse()?)
}

impl ConnectionOptions<crate::resource_id::AsyncCredential> {
    /// Open a scheduler channel. Set a worker ID to use this channel as a worker.
    /// The same message limits, hub, role and credentials survive replacement.
    /// Handshake and workflow timer settings remain caller-controlled.
    ///
    /// # Errors
    /// Validation precedes provider construction and dialing. Plaintext is
    /// restricted to explicitly enabled anonymous loopback emulators.
    pub async fn connect(
        &self,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<crate::resource_id::AsyncCredential>,
        clock: crate::resource_id::Clock,
    ) -> Result<crate::Client> {
        use crate::{Authentication, Client, resource_id::Role};
        let prepared = self.prepare(region, factory)?;
        let limits = prepared.limits;
        let (role, label) = if prepared.worker_id.is_empty() {
            (Role::Client, "DurableTaskClient")
        } else {
            (Role::Worker(prepared.worker_id), "DurableTaskWorker")
        };
        let scheduler = prepared.scheduler.scheduler(
            role,
            region,
            |_| bail!("credential source must be resolved before connecting"),
            clock,
        )?;
        let mut endpoint = if scheduler.endpoint().starts_with("http://") {
            let endpoint =
                tonic::transport::Endpoint::from(plaintext_origin(scheduler.endpoint())?);
            let host = endpoint.uri().host().context("missing emulator host")?;
            ensure!(
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback()),
                "plaintext requires a loopback IP address"
            );
            endpoint
        } else {
            Client::tls_endpoint(scheduler.endpoint())?
        };
        if !limits.keepalive_interval.is_zero() {
            endpoint = endpoint
                .http2_keep_alive_interval(limits.keepalive_interval)
                .keep_alive_timeout(limits.keepalive_timeout);
        }
        let agent = if prepared.user_agent.is_empty() {
            format!("durabletask-rust/{} ({label})", env!("CARGO_PKG_VERSION"))
        } else {
            prepared.user_agent
        };
        let mut client = Client::connect(endpoint, scheduler.hub()?).await?;
        client.user_agent = agent.parse()?;
        client.auth = Authentication::Scheduler(std::sync::Arc::new(scheduler));
        client.message_limits = Some((limits.max_receive_bytes, limits.max_send_bytes));
        client.rpc = Client::apply_message_limits(client.rpc, client.message_limits);
        client.set_client_policy(limits.recovery);
        Ok(client)
    }
}
