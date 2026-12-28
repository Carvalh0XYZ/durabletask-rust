//! Scheduler audiences and per-RPC authentication. Ported from Microsoft
//! durabletask-go/durabletaskscheduler and durabletask-python/azuremanaged.
//! Pass the REGION_NAME snapshot explicitly. Credentials receive a single
//! scope and use their own tenant. Nothing here selects ambient credentials.
use anyhow::{Context, Result, bail, ensure};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tonic::{
    Status,
    metadata::{AsciiMetadataValue, MetadataMap},
};

/// Returns Unix seconds.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;
pub type SyncCredential = Arc<dyn Fn(&str) -> Result<Token> + Send + Sync>;
pub type AsyncCredential =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<Token>> + Send>> + Send + Sync>;

#[derive(Clone)]
pub struct Token {
    pub value: String,
    /// Absolute Unix seconds.
    pub expires_on: u64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    None,
    #[default]
    DefaultAzure,
    ManagedIdentity,
    WorkloadIdentity,
    Environment,
    AzureCLI,
    AzurePowerShell,
    InteractiveBrowser,
    TokenCredential,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Role {
    Client,
    Worker(String),
}

fn regional(region: Option<&str>) -> &'static str {
    let prefix = region.unwrap_or_default().get(..5).unwrap_or_default();
    if prefix.eq_ignore_ascii_case("usgov") || prefix.eq_ignore_ascii_case("usdod") {
        "https://durabletask.azure.us"
    } else {
        "https://durabletask.io"
    }
}
const SUFFIX: &str = "/.default";
fn resolve<'a>(region: Option<&str>, raw: &'a str) -> Result<&'a str> {
    if raw.is_empty() {
        return Ok(regional(region));
    }
    let mut id = raw.trim().trim_end_matches('/');
    ensure!(
        !id.contains(['\r', '\n']),
        "resource ID cannot contain newlines"
    );
    if let Some((head, tail)) = id.split_at_checked(id.len().saturating_sub(SUFFIX.len()))
        && tail.eq_ignore_ascii_case(SUFFIX)
    {
        id = head.trim_end_matches('/');
    }
    ensure!(
        !id.is_empty(),
        "resource ID cannot be empty after normalization"
    );
    Ok(id)
}

/// Raw scheduler options. Set credential only for TokenCredential.
pub struct Options<C> {
    pub endpoint: String,
    pub hub: String,
    pub resource_id: String,
    pub mode: Mode,
    pub credential: Option<C>,
    pub authority_host: String,
}
impl<C> Default for Options<C> {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            hub: String::new(),
            resource_id: String::new(),
            mode: Mode::default(),
            credential: None,
            authority_host: String::new(),
        }
    }
}
impl<C: Clone> Options<C> {
    pub fn new(endpoint: &str, hub: &str, region: Option<&str>) -> Self {
        Self {
            endpoint: endpoint.into(),
            hub: hub.into(),
            resource_id: regional(region).into(),
            ..Default::default()
        }
    }
    pub fn with_credential(endpoint: &str, hub: &str, region: Option<&str>, credential: C) -> Self {
        Self {
            mode: Mode::TokenCredential,
            credential: Some(credential),
            ..Self::new(endpoint, hub, region)
        }
    }
    /// Parse the scheduler endpoint, hub, authentication and optional audience.
    /// Provider-specific settings belong to the supplied factory.
    pub fn parse(input: &str, region: Option<&str>) -> Result<Self> {
        let mut options = Self::new("", "", region);
        let mut mode = "";
        for segment in input.split(';').filter(|s| !s.trim().is_empty()) {
            let (key, value) = segment
                .split_once('=')
                .context("invalid connection segment")?;
            match key.trim().to_ascii_lowercase().as_str() {
                "endpoint" => options.endpoint = value.trim().into(),
                "taskhub" => options.hub = value.trim().into(),
                "authentication" => mode = value.trim(),
                "resourceid" => {
                    options.resource_id = if value.is_empty() {
                        regional(region)
                    } else {
                        value
                    }
                    .into()
                }
                _ => bail!("unsupported scheduler connection key"),
            }
        }
        options.mode = match mode.to_ascii_lowercase().as_str() {
            "none" => Mode::None,
            "defaultazure" => Mode::DefaultAzure,
            "managedidentity" => Mode::ManagedIdentity,
            "workloadidentity" => Mode::WorkloadIdentity,
            "environment" => Mode::Environment,
            "azurecli" => Mode::AzureCLI,
            "azurepowershell" => Mode::AzurePowerShell,
            "interactivebrowser" => Mode::InteractiveBrowser,
            _ => bail!("missing or unsupported authentication mode"),
        };
        options.validate()?;
        Ok(options)
    }
    pub fn validate(&self) -> Result<()> {
        resolve(None, &self.resource_id)?;
        ensure!(
            !self.endpoint.trim().is_empty() && !self.hub.trim().is_empty(),
            "missing endpoint or task hub"
        );
        ensure!(
            self.authority_host.is_empty(),
            "configure the authority on the credential provider"
        );
        ensure!(
            self.credential.is_some() == (self.mode == Mode::TokenCredential),
            "only TokenCredential requires an explicit credential"
        );
        Ok(())
    }
    pub fn prepare(
        &self,
        region: Option<&str>,
        factory: impl FnOnce(Mode) -> Result<C>,
    ) -> Result<Prepared<C>> {
        self.validate()?;
        let resource = resolve(region, &self.resource_id)?;
        let credential = match self.mode {
            Mode::None => None,
            Mode::TokenCredential => self.credential.clone(),
            mode => Some(factory(mode)?),
        };
        Ok(Prepared {
            endpoint: self.endpoint.clone(),
            hub: self.hub.clone(),
            mode: self.mode,
            scope: format!("{resource}{SUFFIX}"),
            credential,
        })
    }
    pub fn scheduler(
        &self,
        role: Role,
        region: Option<&str>,
        factory: impl FnOnce(Mode) -> Result<C>,
        clock: Clock,
    ) -> Result<Scheduler<C>> {
        self.prepare(region, factory)?.rpc(role, clock)
    }
}

/// The scope is pinned once, even when the resource itself ends in /.default.
pub struct Prepared<C> {
    endpoint: String,
    hub: String,
    mode: Mode,
    scope: String,
    credential: Option<C>,
}
impl<C: Clone> Prepared<C> {
    pub fn mode(&self) -> Mode {
        self.mode
    }
    pub fn resource(&self) -> &str {
        &self.scope[..self.scope.len() - SUFFIX.len()]
    }
    pub fn scope(&self) -> &str {
        &self.scope
    }
    pub fn rpc(&self, role: Role, clock: Clock) -> Result<Scheduler<C>> {
        let mut base = MetadataMap::new();
        base.insert("taskhub", self.hub.parse()?);
        if let Role::Worker(worker) = &role {
            ensure!(!worker.trim().is_empty(), "empty worker ID");
            base.insert("workerid", worker.parse()?);
        }
        Ok(Scheduler {
            endpoint: self.endpoint.clone(),
            base,
            manager: Manager::scoped(self.scope.clone(), self.credential.clone(), clock, 300),
        })
    }
}

fn bearer(token: &Token) -> Result<AsciiMetadataValue> {
    let mut value = AsciiMetadataValue::try_from(format!("Bearer {}", token.value))?;
    value.set_sensitive(true);
    Ok(value)
}

#[derive(Default)]
struct Cached {
    token: Option<Token>,
    // After a failed refresh, keep serving a valid token until this second.
    retry_at: u64,
}

/// Per-instance token cache. Only a successful acquisition updates the cache.
/// A failed refresh keeps the cached token until it expires and is retried
/// after one second, as in Go. Without a valid token the error carries an
/// UNAVAILABLE status, so a worker reconnects.
pub struct Manager<C> {
    scope: String,
    credential: Option<C>,
    clock: Clock,
    buffer: u64,
    provider_cached: bool,
    cache: Mutex<Cached>,
    refresh: tokio::sync::Mutex<()>,
}
impl<C> Manager<C> {
    pub fn new(
        region: Option<&str>,
        resource: Option<&str>,
        credential: Option<C>,
        clock: Clock,
    ) -> Result<Self> {
        let id = resolve(region, resource.unwrap_or_default())?;
        Ok(Self::scoped(
            format!("{id}{SUFFIX}"),
            credential,
            clock,
            600,
        ))
    }
    fn scoped(scope: String, credential: Option<C>, clock: Clock, buffer: u64) -> Self {
        Self {
            scope,
            credential,
            clock,
            buffer,
            provider_cached: false,
            cache: Mutex::default(),
            refresh: tokio::sync::Mutex::new(()),
        }
    }
    fn cache(&self) -> Result<std::sync::MutexGuard<'_, Cached>> {
        self.cache
            .lock()
            .map_err(|_| anyhow::anyhow!("token cache poisoned"))
    }
    fn valid(&self, cache: &Cached) -> Option<Token> {
        let now = (self.clock)();
        cache.token.clone().filter(|t| t.expires_on > now)
    }
    /// A token that needs no refresh now.
    fn fresh(&self, cache: &Cached) -> Option<Token> {
        let now = (self.clock)();
        self.valid(cache)
            .filter(|t| t.expires_on.saturating_sub(self.buffer) > now || now < cache.retry_at)
    }
    fn store(&self, cache: &mut Cached, acquired: Result<Token>) -> Result<Option<Token>> {
        let now = (self.clock)();
        let error = match acquired {
            Ok(token)
                if token.expires_on > now
                    && !token.value.trim().is_empty()
                    && bearer(&token).is_ok() =>
            {
                *cache = Cached {
                    token: Some(token.clone()),
                    retry_at: 0,
                };
                return Ok(Some(token));
            }
            Ok(_) => anyhow::anyhow!("empty, expired or malformed access token"),
            Err(error) => error,
        };
        if let Some(token) = self.valid(cache) {
            cache.retry_at = now.saturating_add(1);
            return Ok(Some(token));
        }
        // The provider's text can be private. It stays in the source chain only.
        Err(error.context(Status::unavailable(
            "temporary token failure: token unavailable",
        )))
    }
}
impl Manager<SyncCredential> {
    /// Blocking provider. Call from a synchronous thread.
    pub fn token_sync(&self) -> Result<Option<Token>> {
        let Some(provider) = &self.credential else {
            return Ok(None);
        };
        let mut cache = self.cache()?;
        if let Some(token) = self.fresh(&cache) {
            return Ok(Some(token));
        }
        self.store(&mut cache, provider(&self.scope))
    }
}
impl Manager<AsyncCredential> {
    pub async fn token(&self) -> Result<Option<Token>> {
        let Some(provider) = &self.credential else {
            return Ok(None);
        };
        if self.provider_cached {
            let token = provider(self.scope.clone()).await?;
            ensure!(
                token.expires_on > (self.clock)() && !token.value.trim().is_empty(),
                "empty or expired access token"
            );
            return Ok(Some(token));
        }
        let (fresh, valid) = {
            let cache = self.cache()?;
            (self.fresh(&cache), self.valid(&cache))
        };
        if fresh.is_some() {
            return Ok(fresh);
        }
        // Only the async refresh permit spans provider I/O. Cancellation releases it.
        let _permit = match (self.refresh.try_lock(), valid) {
            (Ok(permit), _) => permit,
            (Err(_), Some(token)) => return Ok(Some(token)),
            (Err(_), None) => self.refresh.lock().await,
        };
        let fresh = {
            let cache = self.cache()?;
            self.fresh(&cache)
        };
        if fresh.is_some() {
            return Ok(fresh);
        }
        let acquired = provider(self.scope.clone()).await;
        let mut cache = self.cache()?;
        self.store(&mut cache, acquired)
    }
}

/// Transport-independent scheduler metadata for one client or worker.
pub struct Scheduler<C> {
    endpoint: String,
    base: MetadataMap,
    manager: Manager<C>,
}
impl<C> Scheduler<C> {
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
    pub(crate) fn hub(&self) -> Result<&str> {
        Ok(self
            .base
            .get("taskhub")
            .context("missing task hub")?
            .to_str()?)
    }
    pub(crate) fn worker_id(&self) -> Option<&str> {
        self.base.get("workerid")?.to_str().ok()
    }
    fn headers(&self, token: Option<Token>) -> Result<MetadataMap> {
        let mut headers = self.base.clone();
        if let Some(token) = token {
            headers.insert("authorization", bearer(&token)?);
        }
        Ok(headers)
    }
}
impl Scheduler<SyncCredential> {
    pub fn metadata_sync(&self) -> Result<MetadataMap> {
        self.headers(self.manager.token_sync()?)
    }
}
impl Scheduler<AsyncCredential> {
    // A provider with its own refresh deadline must see each RPC, including
    // requests during a background refresh.
    pub(crate) fn use_provider_cache(&mut self) {
        self.manager.provider_cached = true;
    }

    pub async fn metadata(&self) -> Result<MetadataMap> {
        self.headers(self.manager.token().await?)
    }
}
