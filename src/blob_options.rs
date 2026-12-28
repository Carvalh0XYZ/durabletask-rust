//! Azure Blob account policy and container lifecycle for large payloads.
//!
//! Adapted from Microsoft durabletask-go/payload/azure_blob.go. Configure a
//! [BlobPolicy] once, then supply a [BlobBackend] for authentication, transport,
//! compression and integrity checks. Only authorized destinations reach that
//! backend. A token can never provide credentials or choose the upload account.
//!
//! # Examples
//!
//! ```no_run
//! # use durabletask::{blob_options::*, payload::{PayloadCodec, PayloadError}};
//! # async fn write(backend: impl BlobBackend, field: &mut Option<String>) -> Result<(), PayloadError> {
//! let options = BlobOptions::identity("https://account.blob.core.windows.net");
//! let store = BlobStore::new(BlobPolicy::new(options)?, backend);
//! PayloadCodec::new(Some(&store), 0, 0)?.externalize_async(field, None).await
//! # }
//! ```

use crate::payload::{AsyncPayloadStore, PayloadError, PayloadPolicy, StorageFormat};
use std::{
    collections::BTreeSet,
    error::Error,
    fmt,
    future::Future,
    net::{Ipv4Addr, Ipv6Addr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

const V1: &str = "blob:v1:";
const V2: &str = "blob:v2:";
const DEFAULT_MAX: usize = 10 * 1024 * 1024;
const DEFAULT_THRESHOLD: usize = 256 * 1024;
const MAX_THRESHOLD: usize = 1024 * 1024;
const MAX_TOKEN: usize = 64 * 1024;

/// Credential selection for an authorized service endpoint. Contains no secrets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlobAuth {
    /// The backend supplies a token credential.
    Identity,
    /// The backend uses its configured shared access signature.
    Sas,
    /// The backend signs with its configured account key.
    SharedKey,
}

enum Account<'a> {
    Identity(&'a str),
    ConnectionString(&'a str),
}

/// Borrowed inputs for [BlobPolicy::new]. Construction selects one credential
/// mode. The backend must be configured with the same account and credentials.
/// The raw inputs are neither retained in the policy nor included in diagnostics.
pub struct BlobOptions<'a> {
    account: Account<'a>,
    /// Primary upload container. Empty selects `durabletask-payloads`.
    pub container: &'a str,
    /// Enable gzip for writes. Enabled by default.
    pub compression_enabled: bool,
    /// Permit reads across all containers of the primary account only.
    pub allow_all_containers: bool,
    /// HTTPS account roots for additional read-only accounts using identity.
    pub additional_accounts: &'a [&'a str],
    /// Explicitly permit plain HTTP for the primary account, e.g. an emulator.
    pub allow_insecure_http: bool,
    /// Maximum uncompressed bytes. Zero selects ten MiB.
    pub max_payload_bytes: usize,
}

impl<'a> BlobOptions<'a> {
    /// Use the backend's token credential at this account service root.
    #[must_use]
    pub fn identity(account_url: &'a str) -> Self {
        Self {
            account: Account::Identity(account_url),
            container: "",
            compression_enabled: true,
            allow_all_containers: false,
            additional_accounts: &[],
            allow_insecure_http: false,
            max_payload_bytes: 0,
        }
    }

    /// Derive the endpoint and authentication mode from a connection string.
    /// The backend owns signing and credential validation.
    #[must_use]
    pub fn connection_string(value: &'a str) -> Self {
        Self {
            account: Account::ConnectionString(value),
            ..Self::identity("")
        }
    }
}

/// An authorized, credential-free destination. A backend must preserve the
/// account, container and literal blob name, including slashes and backslashes.
#[derive(Clone, PartialEq, Eq)]
pub struct BlobTarget {
    account: String,
    container: String,
    name: String,
    auth: BlobAuth,
}

impl BlobTarget {
    /// Canonical service URL, including the account segment for an IP endpoint.
    #[must_use]
    pub fn account(&self) -> &str {
        &self.account
    }
    /// Authorized container name.
    #[must_use]
    pub fn container(&self) -> &str {
        &self.container
    }
    /// Literal blob name. Do not decode or normalize it again.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Authentication mode supplied by account configuration.
    #[must_use]
    pub fn auth(&self) -> BlobAuth {
        self.auth
    }
    /// Build a query-free URL with the whole blob name escaped as one segment.
    #[must_use]
    pub fn url(&self) -> String {
        let mut out = format!("{}/{}/", self.account, self.container);
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        for b in self.name.bytes() {
            if b.is_ascii_alphanumeric() || b"-_.~$&+:=@".contains(&b) {
                out.push(char::from(b));
            } else {
                out.push('%');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 15)]));
            }
        }
        out
    }
}

pub(crate) fn container_valid(name: &str) -> bool {
    (3..=63).contains(&name.len())
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn decode(raw: &str) -> Result<String, PayloadError> {
    let mut result = Vec::with_capacity(raw.len());
    let mut bytes = raw.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or(PayloadError::InvalidReference)
            };
            result.push((digit()? << 4) | digit()?);
        } else {
            result.push(b);
        }
    }
    String::from_utf8(result).map_err(|_| PayloadError::InvalidReference)
}

fn dns(host: &str) -> bool {
    host.len() <= 253
        && host
            .trim_end_matches('.')
            .bytes()
            .any(|b| b.is_ascii_alphabetic())
        && host
            .strip_suffix('.')
            .unwrap_or(host)
            .split('.')
            .all(|part| {
                (1..=63).contains(&part.len())
                    && !part.starts_with('-')
                    && !part.ends_with('-')
                    && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
}

// Parse the authority before touching the path. URL parsers that normalize
// dot segments first would hide an attempted change of container.
fn split_account(raw: &str, allow_http: bool) -> Result<(String, &str), PayloadError> {
    let invalid = PayloadError::InvalidReference;
    if raw.contains(['?', '#']) || raw.bytes().any(|b| b.is_ascii_control()) {
        return Err(invalid);
    }
    let (scheme, rest) = raw
        .split_once("://")
        .ok_or(PayloadError::InvalidReference)?;
    let (scheme, default_port) = if scheme.eq_ignore_ascii_case("https") {
        ("https", 443u16)
    } else if allow_http && scheme.eq_ignore_ascii_case("http") {
        ("http", 80u16)
    } else {
        return Err(invalid);
    };
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let (host, port, ip) = if let Some(tail) = authority.strip_prefix('[') {
        let (host, suffix) = tail.split_once(']').ok_or(PayloadError::InvalidReference)?;
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(invalid);
        }
        let port = if suffix.is_empty() {
            None
        } else {
            Some(
                suffix
                    .strip_prefix(':')
                    .ok_or(PayloadError::InvalidReference)?,
            )
        };
        (format!("[{}]", host.to_ascii_lowercase()), port, true)
    } else {
        let (host, port) = authority
            .split_once(':')
            .map_or((authority, None), |(h, p)| (h, Some(p)));
        let ip = host.parse::<Ipv4Addr>().is_ok();
        if !ip && !dns(host) {
            return Err(invalid);
        }
        (host.to_ascii_lowercase(), port, ip)
    };
    let port = match port {
        None => default_port,
        Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => p
            .parse::<u16>()
            .ok()
            .filter(|&n| n != 0)
            .ok_or(PayloadError::InvalidReference)?,
        _ => return Err(invalid),
    };
    let mut root = format!("{scheme}://{host}");
    if port != default_port {
        root.push(':');
        root.push_str(&port.to_string());
    }
    if !ip {
        return Ok((root, path));
    }
    let (account, path) = path.split_once('/').unwrap_or((path, ""));
    let account = decode(account)?;
    if matches!(account.as_str(), "" | "." | "..")
        || !account
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.~".contains(&b))
    {
        return Err(invalid);
    }
    root.push('/');
    root.push_str(&account);
    Ok((root, path))
}

fn service_root(raw: &str, allow_http: bool) -> Result<String, PayloadError> {
    let (account, path) = split_account(raw, allow_http)?;
    if !path.trim_end_matches('/').is_empty() {
        return Err(PayloadError::InvalidReference);
    }
    Ok(account)
}

// Extract routing information only. Never retain or include credential material
// in an error, endpoint, reference or backend request.
fn connection(raw: &str, allow_http: bool) -> Result<(String, BlobAuth), PayloadError> {
    if allow_http && raw.eq_ignore_ascii_case("UseDevelopmentStorage=true") {
        return Ok((
            "http://127.0.0.1:10000/devstoreaccount1".into(),
            BlobAuth::SharedKey,
        ));
    }
    let mut endpoint = None;
    let mut name = None;
    let mut protocol = "https";
    let mut suffix = "core.windows.net";
    let mut key = false;
    let mut sas = false;
    let mut seen = BTreeSet::new();
    for item in raw.split(';').filter(|s| !s.trim().is_empty()) {
        let (field, value) = item
            .trim()
            .split_once('=')
            .ok_or(PayloadError::InvalidOptions)?;
        let field = field.trim().to_ascii_lowercase();
        if value.trim().is_empty() || !seen.insert(field.clone()) {
            return Err(PayloadError::InvalidOptions);
        }
        match field.as_str() {
            "blobendpoint" => endpoint = Some(value),
            "accountname" => name = Some(value),
            "accountkey" => key = true,
            "sharedaccesssignature" => sas = true,
            "defaultendpointsprotocol" => protocol = value,
            "endpointsuffix" => suffix = value,
            "queueendpoint" | "tableendpoint" | "fileendpoint" => (),
            _ => return Err(PayloadError::InvalidOptions),
        }
    }
    if let Some(n) = name
        && !n.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(PayloadError::InvalidOptions);
    }
    let auth = match (key, sas) {
        (true, false) if name.is_some() => BlobAuth::SharedKey,
        (false, true) => BlobAuth::Sas,
        _ => return Err(PayloadError::InvalidOptions),
    };
    let root = if let Some(endpoint) = endpoint {
        service_root(endpoint, allow_http)?
    } else {
        let name = name.ok_or(PayloadError::InvalidOptions)?;
        if !dns(suffix)
            || !(protocol.eq_ignore_ascii_case("https") || protocol.eq_ignore_ascii_case("http"))
        {
            return Err(PayloadError::InvalidOptions);
        }
        service_root(&format!("{protocol}://{name}.blob.{suffix}"), allow_http)?
    };
    Ok((root, auth))
}

/// Validated, immutable read scope and upload defaults.
#[derive(Clone)]
pub struct BlobPolicy {
    primary: String,
    container: String,
    auth: BlobAuth,
    additional: BTreeSet<String>,
    all: bool,
    http: bool,
    compression: bool,
    maximum: usize,
}

impl BlobPolicy {
    /// Validate account roots and freeze all options without network access.
    ///
    /// # Errors
    /// Rejects invalid or repeated primary endpoints, invalid containers,
    /// ambiguous connection strings and additional accounts without identity.
    pub fn new(options: BlobOptions<'_>) -> Result<Self, PayloadError> {
        let http = options.allow_insecure_http;
        let (primary, auth) = match options.account {
            Account::Identity(raw) => (service_root(raw, http)?, BlobAuth::Identity),
            Account::ConnectionString(raw) => connection(raw, http)?,
        };
        let container = if options.container.is_empty() {
            "durabletask-payloads"
        } else {
            options.container
        };
        if !container_valid(container) {
            return Err(PayloadError::InvalidReference);
        }
        if auth != BlobAuth::Identity && !options.additional_accounts.is_empty() {
            return Err(PayloadError::InvalidOptions);
        }
        let mut additional = BTreeSet::new();
        for raw in options.additional_accounts {
            let account = service_root(raw, false)?;
            if account == primary {
                return Err(PayloadError::InvalidReference);
            }
            additional.insert(account);
        }
        let maximum = match options.max_payload_bytes {
            0 => DEFAULT_MAX,
            n => n,
        };
        Ok(Self {
            primary,
            auth,
            container: container.into(),
            additional,
            http,
            maximum,
            all: options.allow_all_containers,
            compression: options.compression_enabled,
        })
    }

    /// Canonical read-only roots in sorted order, without duplicates.
    pub fn additional_accounts(&self) -> impl Iterator<Item = &str> {
        self.additional.iter().map(String::as_str)
    }

    /// Resolve a native v1 or v2 token to one authorized destination, locally.
    ///
    /// # Errors
    /// Returns [PayloadError::InvalidReference] for malformed or forbidden input.
    pub fn authorize(&self, token: &str) -> Result<BlobTarget, PayloadError> {
        if token.len() > MAX_TOKEN {
            return Err(PayloadError::InvalidReference);
        }
        if let Some(legacy) = token.strip_prefix(V1) {
            let (container, name) = legacy
                .split_once(':')
                .ok_or(PayloadError::InvalidReference)?;
            self.target(self.primary.clone(), container.into(), name.into())
        } else {
            self.location(
                token
                    .strip_prefix(V2)
                    .ok_or(PayloadError::InvalidReference)?,
            )
        }
    }

    fn location(&self, url: &str) -> Result<BlobTarget, PayloadError> {
        if url.len() > MAX_TOKEN - V2.len() {
            return Err(PayloadError::InvalidReference);
        }
        let raw = url.split(['?', '#']).next().unwrap_or_default();
        let (account, path) = split_account(raw, self.http)?;
        let (container, name) = path.split_once('/').ok_or(PayloadError::InvalidReference)?;
        self.target(account, decode(container)?, decode(name)?)
    }

    fn target(
        &self,
        account: String,
        container: String,
        name: String,
    ) -> Result<BlobTarget, PayloadError> {
        let permitted = if account == self.primary {
            self.all || container == self.container
        } else {
            self.additional.contains(&account)
        };
        if !permitted
            || !container_valid(&container)
            || name.is_empty()
            || name.bytes().any(|b| b.is_ascii_control())
            || name.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err(PayloadError::InvalidReference);
        }
        Ok(BlobTarget {
            account,
            container,
            name,
            auth: self.auth,
        })
    }
}

impl PayloadPolicy for BlobPolicy {
    fn format(&self) -> StorageFormat {
        StorageFormat::InclusiveNative
    }
    fn defaults(&self) -> (usize, usize) {
        (DEFAULT_THRESHOLD, self.maximum)
    }
    fn validate_limits(&self, threshold: usize, maximum: usize) -> Result<(), PayloadError> {
        if threshold > MAX_THRESHOLD || maximum > self.maximum {
            return Err(PayloadError::InvalidOptions);
        }
        Ok(())
    }
    fn recognizes(&self, token: &str) -> bool {
        token.starts_with(V1) || token.starts_with(V2)
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        self.authorize(token).map(|_| ())
    }
}

/// Sanitized storage outcomes. Only the corresponding Azure service error code
/// should produce a named container error. Bare 404 and 409 responses do not
/// identify a missing or already initialized container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlobFailure {
    /// The requested container is already present.
    ContainerAlreadyExists,
    /// Deletion still reserves the container name.
    ContainerBeingDeleted,
    /// The container disappeared.
    ContainerNotFound,
    /// The requested object does not exist.
    BlobNotFound,
    /// Other HTTP response status without a body or signed URL.
    Status(u16),
    /// Connection or transport failure.
    Transport,
    /// The HTTP exchange exhausted its configured transport attempts.
    HttpTransport,
    /// The backend cancelled this request.
    Cancelled,
    /// The downloaded bytes or metadata failed verification.
    Integrity,
    /// The backend stopped reading at its configured byte limit.
    TooLarge {
        /// Bytes already observed.
        size: usize,
        /// Enforced byte limit.
        maximum: usize,
    },
}

impl fmt::Display for BlobFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "blob storage failure ({self:?})")
    }
}

impl Error for BlobFailure {}

impl From<BlobFailure> for PayloadError {
    fn from(err: BlobFailure) -> Self {
        match err {
            BlobFailure::Cancelled => Self::Cancelled(Arc::new(err)),
            BlobFailure::Integrity => Self::Integrity,
            BlobFailure::TooLarge { size, maximum } => Self::TooLarge { size, maximum },
            BlobFailure::Status(n @ 400..=499) if !matches!(n, 408 | 409 | 429) => {
                Self::PermanentStore(Arc::new(err))
            }
            BlobFailure::BlobNotFound | BlobFailure::ContainerNotFound => {
                Self::PermanentStore(Arc::new(err))
            }
            _ => Self::Store(Arc::new(err)),
        }
    }
}

/// Caller-owned Azure transport. Bind credentials to the authorized account.
/// Do not follow redirects, fall back to another account, normalize object
/// names, forward token query parameters or include secrets in errors.
/// Operations must tolerate cancellation by dropping their futures.
pub trait BlobBackend: Send + Sync {
    /// Verify the constructed destination locally before any I/O. Backends
    /// using the supplied target verbatim need no separate URL construction.
    ///
    /// # Errors
    /// Reject a destination inconsistent with the authorized target.
    fn validate_destination(&self, _target: &BlobTarget) -> Result<(), PayloadError> {
        Ok(())
    }

    /// Initialize the primary container.
    ///
    /// # Errors
    /// Preserve specific Azure container error codes in [BlobFailure].
    fn create(
        &self,
        account: &str,
        container: &str,
        auth: BlobAuth,
    ) -> impl Future<Output = Result<(), BlobFailure>> + Send;

    /// Upload the original bytes with the requested compression and integrity
    /// metadata. Use the identical destination if called again after recreation.
    ///
    /// # Errors
    /// Report a missing container separately from unrelated upload failures.
    fn put(
        &self,
        target: &BlobTarget,
        data: &[u8],
        compress: bool,
    ) -> impl Future<Output = Result<(), BlobFailure>> + Send;

    /// Fetch, bound, decode and verify a payload. Enforce the limit while
    /// reading, including during decompression, before returning the bytes.
    ///
    /// # Errors
    /// Report transport, integrity, size and missing reference failures.
    fn get(
        &self,
        target: &BlobTarget,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<u8>, BlobFailure>> + Send;

    /// Wait between attempts to create a container still being deleted.
    /// The default requires a Tokio runtime with timers enabled.
    ///
    /// # Errors
    /// A cancellation or timer failure stops initialization.
    fn wait(&self, delay: Duration) -> impl Future<Output = Result<(), BlobFailure>> + Send {
        async move {
            tokio::time::sleep(delay).await;
            Ok(())
        }
    }
}

/// An asynchronous native payload store. Share one instance across callers to
/// share successful initialization. Dropping an upload cancels only that caller.
pub struct BlobStore<B> {
    policy: BlobPolicy,
    backend: B,
    generation: Mutex<Arc<OnceCell<()>>>,
}

impl<B: BlobBackend> BlobStore<B> {
    /// Attach an authenticated backend without performing I/O.
    #[must_use]
    pub fn new(policy: BlobPolicy, backend: B) -> Self {
        Self {
            policy,
            backend,
            generation: Mutex::new(Arc::new(OnceCell::new())),
        }
    }

    /// Resolve a raw blob URL under the same read policy as a v2 token.
    ///
    /// # Errors
    /// Rejects forbidden destinations, missing objects, backend failures and
    /// data exceeding the smaller of the caller and store limits.
    pub async fn resolve_location(&self, url: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.read(self.policy.location(url)?, limit).await
    }

    async fn read(&self, target: BlobTarget, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.backend.validate_destination(&target)?;
        let maximum = limit.min(self.policy.maximum);
        let data = match self.backend.get(&target, maximum).await {
            Err(BlobFailure::ContainerNotFound | BlobFailure::BlobNotFound) => {
                return Err(PayloadError::InvalidReference);
            }
            result => result.map_err(|error| {
                crate::payload_transport::RequestFailure::wrap(error, "download", || target.url())
            })?,
        };
        check_size(data.len(), maximum)?;
        Ok(data)
    }

    async fn initialize(&self) -> Result<(), BlobFailure> {
        let mut delay = Duration::from_millis(250);
        for attempt in 1..=9 {
            match self
                .backend
                .create(
                    &self.policy.primary,
                    &self.policy.container,
                    self.policy.auth,
                )
                .await
            {
                Ok(()) | Err(BlobFailure::ContainerAlreadyExists) => return Ok(()),
                Err(BlobFailure::ContainerBeingDeleted) if attempt < 9 => {
                    self.backend.wait(delay).await?;
                    delay = (delay * 2).min(Duration::from_secs(8));
                }
                Err(err) => return Err(err),
            }
        }
        Err(BlobFailure::ContainerBeingDeleted)
    }

    async fn ready(&self) -> Result<Arc<OnceCell<()>>, PayloadError> {
        // Each cell is one generation. Tokio releases initialization to the
        // next waiter if the owner fails or its future is dropped.
        let generation = Arc::clone(&*self.generation.lock().await);
        generation
            .get_or_try_init(|| self.initialize())
            .await
            .map_err(|error| {
                crate::payload_transport::RequestFailure::wrap(error, "create", || {
                    format!("{}/{}", self.policy.primary, self.policy.container)
                })
            })?;
        Ok(generation)
    }

    async fn invalidate(&self, failed: &Arc<OnceCell<()>>) {
        let mut current = self.generation.lock().await;
        if Arc::ptr_eq(&current, failed) {
            *current = Arc::new(OnceCell::new());
        }
    }
}

fn check_size(size: usize, maximum: usize) -> Result<(), PayloadError> {
    if size > maximum {
        return Err(PayloadError::TooLarge { size, maximum });
    }
    Ok(())
}

impl<B: BlobBackend> PayloadPolicy for BlobStore<B> {
    fn format(&self) -> StorageFormat {
        self.policy.format()
    }
    fn defaults(&self) -> (usize, usize) {
        self.policy.defaults()
    }
    fn validate_limits(&self, threshold: usize, maximum: usize) -> Result<(), PayloadError> {
        self.policy.validate_limits(threshold, maximum)
    }
    fn recognizes(&self, token: &str) -> bool {
        self.policy.recognizes(token)
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        self.backend
            .validate_destination(&self.policy.authorize(token)?)
    }
}

impl<B: BlobBackend> BlobStore<B> {
    pub(crate) async fn upload_target(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> Result<BlobTarget, PayloadError> {
        check_size(data.len(), self.policy.maximum)?;
        let unique = Uuid::new_v4().simple();
        let name = match instance {
            Some(id) if !id.is_empty() => format!("{id}/{unique}"),
            _ => unique.to_string(),
        };
        let target = self.policy.target(
            self.policy.primary.clone(),
            self.policy.container.clone(),
            name,
        )?;
        self.backend.validate_destination(&target)?;
        let generation = self.ready().await?;
        let first = self
            .backend
            .put(&target, data, self.policy.compression)
            .await;
        if matches!(first, Err(BlobFailure::ContainerNotFound)) {
            self.invalidate(&generation).await;
            self.ready().await?;
            self.backend
                .put(&target, data, self.policy.compression)
                .await
        } else {
            first
        }
        .map_err(|error| {
            crate::payload_transport::RequestFailure::wrap(error, "upload", || target.url())
        })?;
        Ok(target)
    }
}

impl<B: BlobBackend> AsyncPayloadStore for BlobStore<B> {
    async fn upload_async(
        &self,
        data: &[u8],
        _instance: Option<&str>,
    ) -> Result<String, PayloadError> {
        let target = self.upload_target(data, None).await?;
        Ok(format!("{V2}{}", target.url()))
    }

    async fn download_async(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.read(self.policy.authorize(location)?, limit).await
    }
}
