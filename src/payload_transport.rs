//! File publication, bounded gzip payloads and a transport adapter for SDK blob stores.
//!
//! Use [IdentityHttp2] with an authorization provider or supply a custom exchange.
//! The adapter checks the destination before dispatch, rejects unexpected
//! statuses and verifies decoded bytes.
//! Server messages and signed URLs never become error text.
//! Based on durabletask-go/payload and durabletask-python's Azure blob extension.

use crate::{
    blob_options::{BlobAuth, BlobBackend, BlobFailure, BlobOptions, BlobPolicy, BlobTarget},
    payload::{
        AsyncPayloadStore, PayloadError, PayloadPolicy, StorageFormat,
        io::{PythonBlobStore, read_bounded, verify_blob_metadata},
        sha256,
    },
};
use std::{
    error::Error,
    fmt,
    fs::{self, File},
    io::{self, Read},
    net::IpAddr,
    path::Path,
    sync::{Arc, atomic::AtomicBool},
};
use uuid::Uuid;

/// Durability operations for a trusted filesystem. Implementations must flush
/// the named objects and publish by atomic rename on the same filesystem.
pub trait FilePublication {
    /// Flush a new or verified existing payload.
    ///
    /// # Errors
    /// Propagates the filesystem's sync failure.
    fn sync_file(&self, file: &File) -> io::Result<()> {
        file.sync_all()
    }

    /// Persist the directory entry on systems supporting directory sync.
    ///
    /// # Errors
    /// Propagates open and sync failures.
    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        #[cfg(unix)]
        File::open(path)?.sync_all()?;
        #[cfg(not(unix))]
        let _ = path;
        Ok(())
    }

    /// Publish a flushed temporary file under its final content address.
    ///
    /// # Errors
    /// Propagates the original rename failure.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
}

/// Native filesystem operations for ordinary uploads.
#[derive(Clone, Copy, Debug, Default)]
pub struct LocalPublication;
impl FilePublication for LocalPublication {}

/// A publication failed and no verified replacement was available.
/// The rename error remains the source. A corrupt competing file is diagnostic only.
#[derive(Debug)]
pub struct PublicationFailure {
    rename: io::Error,
    diagnostic: &'static str,
}
impl PublicationFailure {
    pub(crate) fn classify(rename: io::Error, verification: PayloadError) -> PayloadError {
        let diagnostic = match &verification {
            PayloadError::Integrity => "existing file SHA-256 mismatch",
            PayloadError::TooLarge { .. } => "existing file exceeds limit",
            PayloadError::Cancelled(_) => "verification cancelled",
            _ => "existing file unavailable",
        };
        let failure = Arc::new(Self { rename, diagnostic });
        if matches!(verification, PayloadError::Cancelled(_)) {
            PayloadError::Cancelled(failure)
        } else {
            PayloadError::Store(failure)
        }
    }
}
impl fmt::Display for PublicationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "failed to publish payload file ({})", self.diagnostic)
    }
}
impl Error for PublicationFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.rename)
    }
}

/// Sample storage with a fresh container for each invocation. The connection
/// string is borrowed and deliberately excluded from diagnostics.
pub struct StorageSettings<'a> {
    connection: &'a str,
    container: String,
    http: bool,
}

fn loopback(endpoint: &str) -> bool {
    let Ok(uri) = endpoint.parse::<tonic::codegen::http::Uri>() else {
        return false;
    };
    let Some(host) = uri.host() else { return false };
    uri.scheme_str() == Some("http")
        && !endpoint.contains(['@', '?', '#', '\\'])
        && (host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback()))
}

impl<'a> StorageSettings<'a> {
    /// Generate an owned sample container. Every plaintext service endpoint
    /// requires explicit loopback permission, including auxiliary services.
    ///
    /// # Errors
    /// Rejects malformed settings and non-loopback HTTP endpoints.
    pub fn new(connection: &'a str, allow_loopback: bool) -> Result<Self, PayloadError> {
        let mut http = connection.eq_ignore_ascii_case("UseDevelopmentStorage=true");
        for part in connection.split(';').filter(|s| !s.trim().is_empty()) {
            let (key, value) = part.split_once('=').ok_or(PayloadError::InvalidOptions)?;
            if key.trim().to_ascii_lowercase().ends_with("endpoint") {
                let endpoint = value.trim();
                if endpoint.to_ascii_lowercase().starts_with("http://") {
                    if !loopback(endpoint) {
                        return Err(PayloadError::InvalidOptions);
                    }
                    http = true;
                } else if !endpoint.to_ascii_lowercase().starts_with("https://") {
                    return Err(PayloadError::InvalidOptions);
                }
            }
            if key.trim().eq_ignore_ascii_case("DefaultEndpointsProtocol")
                && value.trim().eq_ignore_ascii_case("http")
            {
                return Err(PayloadError::InvalidOptions);
            }
        }
        if http && !allow_loopback {
            return Err(PayloadError::InvalidOptions);
        }
        let settings = Self {
            connection,
            container: format!("dtgolarge{}", Uuid::new_v4().simple()),
            http,
        };
        BlobPolicy::new(settings.options())?;
        Ok(settings)
    }

    /// Borrow validated settings for the SDK store.
    #[must_use]
    pub fn options(&self) -> BlobOptions<'_> {
        let mut options = BlobOptions::connection_string(self.connection);
        options.container = &self.container;
        options.allow_insecure_http = self.http;
        options
    }
}

/// Python v1 store configuration. Keep the connection string out of diagnostics.
#[derive(Clone, Copy)]
pub struct PythonOptions<'a> {
    /// Connection string used by the caller's configured transport.
    pub connection_string: &'a str,
    /// Externalize only larger fields.
    pub threshold_bytes: usize,
    /// Bound on uncompressed bytes.
    pub max_stored_payload_bytes: usize,
    /// Encode and decode opaque gzip objects.
    pub enable_compression: bool,
    /// Container used for reads and uploads.
    pub container_name: &'a str,
}
impl<'a> PythonOptions<'a> {
    /// Use the Python Azure blob extension defaults.
    #[must_use]
    pub fn new(connection_string: &'a str) -> Self {
        Self {
            connection_string,
            threshold_bytes: 262_144,
            max_stored_payload_bytes: 10 * 1024 * 1024,
            enable_compression: true,
            container_name: "durabletask-payloads",
        }
    }

    /// Configure a Python store without making any network requests.
    /// Only the exact development-storage shortcut authorizes local HTTP.
    ///
    /// # Errors
    /// Rejects invalid destinations, containers or byte limits.
    pub fn open<T: BlobTransport, C: Compression>(
        self,
        transport: T,
        codec: C,
    ) -> Result<PythonStore<'a, T, C>, PayloadError> {
        if self.container_name.is_empty()
            || self.threshold_bytes == 0
            || self.max_stored_payload_bytes == 0
            || self.threshold_bytes > self.max_stored_payload_bytes
        {
            return Err(PayloadError::InvalidOptions);
        }
        let mut options = BlobOptions::connection_string(self.connection_string);
        options.allow_insecure_http = self
            .connection_string
            .eq_ignore_ascii_case("UseDevelopmentStorage=true");
        options.container = self.container_name;
        options.compression_enabled = self.enable_compression;
        options.max_payload_bytes = self.max_stored_payload_bytes;
        let mut client = BlobClient::new(transport, codec);
        client.python = Some(self.enable_compression);
        let store = PythonBlobStore::new(options, self.threshold_bytes, client)?;
        Ok(PythonStore {
            options: self,
            store,
        })
    }
}

/// Python v1 token semantics with off-thread gzip operations.
pub struct PythonStore<'a, T, C> {
    options: PythonOptions<'a>,
    store: PythonBlobStore<BlobClient<T, C>>,
}
impl<T, C> PythonStore<'_, T, C> {
    /// Effective configuration, including the caller's borrowed connection string.
    #[must_use]
    pub fn options(&self) -> &PythonOptions<'_> {
        &self.options
    }
}
impl<T: BlobTransport, C: Compression> PayloadPolicy for PythonStore<'_, T, C> {
    fn format(&self) -> StorageFormat {
        self.store.format()
    }
    fn defaults(&self) -> (usize, usize) {
        self.store.defaults()
    }
    fn validate_limits(&self, threshold: usize, maximum: usize) -> Result<(), PayloadError> {
        self.store.validate_limits(threshold, maximum)
    }
    fn recognizes(&self, token: &str) -> bool {
        self.store.recognizes(token)
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        self.store.validate_token(token)
    }
}
impl<T: BlobTransport, C: Compression> AsyncPayloadStore for PythonStore<'_, T, C> {
    async fn upload_async(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> Result<String, PayloadError> {
        self.store.upload_async(data, instance).await
    }
    async fn download_async(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.store.download_async(token, limit).await
    }
}

/// Raw HTTP response. Transport implementations must bound reads before allocating
/// and must leave decompression to the adapter.
#[derive(Default)]
pub struct BlobDownload {
    /// HTTP status.
    pub status: u16,
    /// Service error code from the headers, if present.
    pub code: Option<String>,
    /// True for Content-Encoding gzip.
    pub gzip: bool,
    /// Response bytes before content decoding.
    pub bytes: Vec<u8>,
    /// Metadata keys without the Azure HTTP prefix.
    pub metadata: Vec<(String, String)>,
}

/// Caller-owned Azure client. No redirects, automatic decompression, credential
/// fallback or signed URLs in errors. The client must bind credentials to the
/// authorized account and use the same destination it reports before signing.
pub trait BlobTransport: Send + Sync {
    /// Return the constructed unsigned URL without authenticating or performing I/O.
    fn destination(&self, target: &BlobTarget) -> String;

    /// Initialize a container using the configured credential.
    fn create(
        &self,
        account: &str,
        container: &str,
        auth: BlobAuth,
    ) -> impl Future<Output = Result<(), BlobFailure>> + Send;

    /// Upload the wire body with the encoding flag and original size and SHA-256.
    fn put(
        &self,
        target: &BlobTarget,
        body: Vec<u8>,
        gzip_encoding: bool,
        size: usize,
        hash: String,
    ) -> impl Future<Output = Result<(), BlobFailure>> + Send;

    /// Read at most the specified wire limit. Signal excess without returning partial bytes.
    fn get(
        &self,
        target: &BlobTarget,
        limit: usize,
    ) -> impl Future<Output = Result<BlobDownload, BlobFailure>> + Send;
}

/// Blocking gzip operations run on a Tokio blocking worker. A custom implementation
/// must enforce the output limit while decoding and verify checksums.
pub trait Compression: Send + Sync + 'static {
    /// Encode a complete RFC 1952 member.
    ///
    /// # Errors
    /// Reports compression failures.
    fn encode(&self, data: &[u8]) -> Result<Vec<u8>, BlobFailure>;
    /// Decode complete members while bounding total output.
    ///
    /// # Errors
    /// Rejects corrupt members and oversized output.
    fn decode(&self, data: &[u8], limit: usize) -> Result<Vec<u8>, BlobFailure>;
}

/// Transport adapter for the SDK's container lifecycle and account policy.
pub struct BlobClient<T, C> {
    transport: T,
    codec: Arc<C>,
    python: Option<bool>,
}
impl<T, C> BlobClient<T, C> {
    /// Use Go response encoding semantics by default.
    #[must_use]
    pub fn new(transport: T, codec: C) -> Self {
        Self {
            transport,
            codec: Arc::new(codec),
            python: None,
        }
    }
}

fn service_error(response: &BlobDownload) -> BlobFailure {
    // Do not retain an untrusted service message. Recognize only known
    // service codes on their matching statuses.
    let code = response.code.clone().or_else(|| {
        if response.bytes.len() > 64 * 1024 {
            return None;
        }
        if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&response.bytes) {
            return json
                .pointer("/error/code")
                .or_else(|| json.pointer("/odata.error/code"))
                .or_else(|| json.get("code"))?
                .as_str()
                .map(str::to_owned);
        }
        let xml = std::str::from_utf8(&response.bytes).ok()?.trim();
        let xml = xml
            .strip_prefix("<Error>")?
            .strip_suffix("</Error>")?
            .trim_start();
        Some(
            xml.strip_prefix("<Code>")?
                .split_once("</Code>")?
                .0
                .to_owned(),
        )
    });
    match (response.status, code.as_deref()) {
        (404, Some("BlobNotFound")) => BlobFailure::BlobNotFound,
        (404, Some("ContainerNotFound")) => BlobFailure::ContainerNotFound,
        (409, Some("ContainerAlreadyExists")) => BlobFailure::ContainerAlreadyExists,
        (409, Some("ContainerBeingDeleted")) => BlobFailure::ContainerBeingDeleted,
        _ => BlobFailure::Status(response.status),
    }
}

fn bound(size: usize, maximum: usize) -> Result<(), BlobFailure> {
    if size > maximum {
        return Err(BlobFailure::TooLarge { size, maximum });
    }
    Ok(())
}

impl<T: BlobTransport, C: Compression> BlobBackend for BlobClient<T, C> {
    fn validate_destination(&self, target: &BlobTarget) -> Result<(), PayloadError> {
        if self.transport.destination(target) != target.url() {
            return Err(PayloadError::InvalidReference);
        }
        Ok(())
    }
    async fn create(
        &self,
        account: &str,
        container: &str,
        auth: BlobAuth,
    ) -> Result<(), BlobFailure> {
        self.transport.create(account, container, auth).await
    }
    async fn put(
        &self,
        target: &BlobTarget,
        data: &[u8],
        compress: bool,
    ) -> Result<(), BlobFailure> {
        self.validate_destination(target)
            .map_err(|_| BlobFailure::Integrity)?;
        let size = data.len();
        let data = data.to_vec();
        let codec = Arc::clone(&self.codec);
        let (body, hash) = tokio::task::spawn_blocking(move || {
            let hash = sha256(&data);
            let body = if compress { codec.encode(&data)? } else { data };
            Ok::<_, BlobFailure>((body, hash))
        })
        .await
        .map_err(|_| BlobFailure::Transport)??;
        self.transport
            .put(target, body, compress && self.python.is_none(), size, hash)
            .await
    }
    async fn get(&self, target: &BlobTarget, limit: usize) -> Result<Vec<u8>, BlobFailure> {
        self.validate_destination(target)
            .map_err(|_| BlobFailure::Integrity)?;
        let wire_limit = if self.python == Some(true) {
            // Allow framing and DEFLATE overhead for small Python payloads.
            limit.saturating_mul(2).max(limit.saturating_add(32))
        } else {
            limit.saturating_mul(2)
        };
        let response = self.transport.get(target, wire_limit).await?;
        if matches!(response.status, 200 | 206) {
            bound(response.bytes.len(), wire_limit)?;
        }
        decode_download(response, limit, self.python, Arc::clone(&self.codec)).await
    }
}
async fn decode_download<C: Compression>(
    response: BlobDownload,
    limit: usize,
    python: Option<bool>,
    codec: Arc<C>,
) -> Result<Vec<u8>, BlobFailure> {
    if !matches!(response.status, 200 | 206) {
        return Err(service_error(&response));
    }

    let compressed = python.unwrap_or(response.gzip);

    tokio::task::spawn_blocking(move || {
        let data = if compressed {
            codec.decode(&response.bytes, limit)?
        } else {
            response.bytes
        };
        bound(data.len(), limit)?;
        verify_blob_metadata(
            &data,
            response
                .metadata
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )?;
        Ok(data)
    })
    .await
    .map_err(|_| BlobFailure::Transport)?
}

/// Read a blocking blob stream with distinct wire and decoded limits. A transport
/// failure before EOF takes precedence over incomplete gzip bytes.
///
/// # Errors
/// Returns an integrity, cancellation or size error, or a retryable store error
/// with the original I/O error as its source. Do not log untrusted sources.
pub fn read_blob_body(
    body: impl Read,
    compressed: bool,
    maximum: usize,
    stop: &AtomicBool,
) -> Result<Vec<u8>, PayloadError> {
    let wire_limit = if compressed {
        maximum.saturating_mul(2)
    } else {
        maximum
    };
    let bytes = read_bounded(body, wire_limit, stop, |error| {
        PayloadError::Store(Arc::new(error))
    })?;
    if !compressed {
        return Ok(bytes);
    }
    let result = Gzip.decode(&bytes, maximum);
    if stop.load(std::sync::atomic::Ordering::Acquire) {
        return Err(BlobFailure::Cancelled.into());
    }
    result.map_err(Into::into)
}

/// RFC 1952 compression with CRC and size validation across all members.
#[derive(Clone, Copy, Debug, Default)]
pub struct Gzip;

impl Compression for Gzip {
    fn encode(&self, data: &[u8]) -> Result<Vec<u8>, BlobFailure> {
        use io::Write as _;
        let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        writer.write_all(data).map_err(|_| BlobFailure::Integrity)?;
        writer.finish().map_err(|_| BlobFailure::Integrity)
    }

    fn decode(&self, data: &[u8], limit: usize) -> Result<Vec<u8>, BlobFailure> {
        // Transport I/O already finished. Here a read failure means malformed gzip.
        // Read through the final trailer even when the output exactly fills the limit.
        read_bounded(
            flate2::bufread::MultiGzDecoder::new(data),
            limit,
            &AtomicBool::new(false),
            |_| BlobFailure::Integrity,
        )
    }
}

use crate::{
    payload::{PayloadCodec, PayloadStore},
    wire::{
        HistoryEvent, OrchestratorAction, OrchestratorResponse, RewindOrchestrationAction,
        orchestrator_action::OrchestratorActionType as Action,
    },
    worker_drain::{WorkerExit, WorkerHandle},
};
use tonic::codegen::http::{Method, Request, Response};

/// Append a rewind to a response before sending it. Preserve shared event identity
/// until the codec finishes, then expand the references into owned protobuf entries.
/// Existing response fields also participate in the codec's normal preflight.
///
/// # Errors
/// Propagates the codec error. As with externalize, prior writes may have succeeded.
pub fn externalize_rewind<S: PayloadStore + ?Sized>(
    codec: &PayloadCodec<'_, S>,
    response: &mut OrchestratorResponse,
    id: i32,
    history: &[&HistoryEvent],
    instance: Option<&str>,
) -> Result<(), PayloadError> {
    let mut indices = std::collections::HashMap::new();
    let mut new_history = Vec::new();
    let mut order = Vec::with_capacity(history.len());
    for &event in history {
        let index = indices.entry(std::ptr::from_ref(event)).or_insert_with(|| {
            new_history.push(event.clone());
            new_history.len() - 1
        });
        order.push(*index);
    }
    response.actions.push(OrchestratorAction {
        id,
        orchestrator_action_type: Some(Action::RewindOrchestration(RewindOrchestrationAction {
            new_history,
        })),
    });
    let result = codec.externalize(response, instance);
    if let Some(Action::RewindOrchestration(rewind)) = response
        .actions
        .last_mut()
        .and_then(|action| action.orchestrator_action_type.as_mut())
    {
        let transformed = std::mem::take(&mut rewind.new_history);
        rewind.new_history = order
            .into_iter()
            .map(|index| transformed[index].clone())
            .collect();
    }
    result
}

/// A terminal HTTP exchange error. Its URL comes from the authorized target
/// before signing. No response, credential or query is retained.
#[derive(Debug)]
pub struct RequestFailure {
    operation: &'static str,
    url: String,
    cause: BlobFailure,
}
impl RequestFailure {
    /// Unsigned canonical URL of the failed operation.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }
    pub(crate) fn wrap(
        error: BlobFailure,
        operation: &'static str,
        url: impl FnOnce() -> String,
    ) -> PayloadError {
        if error != BlobFailure::HttpTransport {
            return error.into();
        }
        PayloadError::Store(Arc::new(Self {
            operation,
            url: url(),
            cause: BlobFailure::Transport,
        }))
    }
}
impl fmt::Display for RequestFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} Azure Blob payload: transport failed", self.operation)
    }
}
impl Error for RequestFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

/// Single-exchange HTTP boundary. The caller supplies TLS, credential signing
/// for non-SAS modes and cancellation of blocked reads. Never follow redirects,
/// negotiate compression or log signed requests. Return a framed response body.
pub trait BlobExchange: Send + Sync {
    /// Blocking reader for a single HTTP response.
    type Body: Read + Send + 'static;
    /// Send exactly one request. Return sanitized failures only.
    fn send(
        &self,
        request: Request<Arc<[u8]>>,
        auth: BlobAuth,
    ) -> impl Future<Output = Result<Response<Self::Body>, BlobFailure>> + Send;
    /// Observe a transport failure without seeing the signed request.
    fn failed(&self, _error: &RequestFailure) {}
}

/// Bounded Azure Blob HTTP requests, with optional account-bound SAS credentials.
/// Retries are opt-in and only repeat a transport failure before a response.
pub struct HttpBlobs<E> {
    exchange: E,
    sas: Option<(String, String)>,
    retries: u8,
}
impl<E: BlobExchange> HttpBlobs<E> {
    /// Use the supplied single-exchange sender with no retries.
    #[must_use]
    pub fn new(exchange: E) -> Self {
        Self {
            exchange,
            sas: None,
            retries: 0,
        }
    }
    /// Bind an already encoded query to one canonical HTTPS account root.
    ///
    /// # Errors
    /// Rejects invalid roots, unsigned queries and operation overrides.
    pub fn with_sas(mut self, account: &str, query: &str) -> Result<Self, PayloadError> {
        BlobPolicy::new(BlobOptions::identity(account))?;
        let query = query.strip_prefix('?').unwrap_or(query);
        let mut signature = false;
        for field in query.split('&') {
            let (key, value) = field.split_once('=').ok_or(PayloadError::InvalidOptions)?;
            if key.is_empty()
                || value.is_empty()
                || !key.bytes().all(|b| b.is_ascii_alphanumeric())
                || matches!(key.to_ascii_lowercase().as_str(), "restype" | "comp")
                || value.contains(['?', '#'])
                || !value.bytes().all(|b| b.is_ascii_graphic())
            {
                return Err(PayloadError::InvalidOptions);
            }
            if key.eq_ignore_ascii_case("sig") {
                if signature {
                    return Err(PayloadError::InvalidOptions);
                }
                signature = true;
            }
        }
        if !signature {
            return Err(PayloadError::InvalidOptions);
        }
        self.sas = Some((account.to_owned(), query.to_owned()));
        Ok(self)
    }
    /// Maximum additional attempts on a connection failure.
    #[must_use]
    pub fn with_retries(mut self, retries: u8) -> Self {
        self.retries = retries;
        self
    }

    async fn send(
        &self,
        account: &str,
        auth: BlobAuth,
        operation: &'static str,
        request: Request<Arc<[u8]>>,
    ) -> Result<Response<E::Body>, BlobFailure> {
        let unsigned = request.uri().to_string();
        let mut uri = unsigned.clone();
        match (&self.sas, auth) {
            (Some((root, query)), BlobAuth::Sas) if root == account => {
                uri.push(if request.uri().query().is_some() {
                    '&'
                } else {
                    '?'
                });
                uri.push_str(query);
            }
            (Some(_), _) | (_, BlobAuth::Sas) => return Err(BlobFailure::Integrity),
            _ => {}
        }
        let signed = uri
            .parse::<tonic::codegen::http::Uri>()
            .map_err(|_| BlobFailure::Integrity)?;
        let mut attempt = 0;
        loop {
            let mut next = request.clone();
            *next.uri_mut() = signed.clone();
            match self.exchange.send(next, auth).await {
                Err(BlobFailure::Transport) => {
                    self.exchange.failed(&RequestFailure {
                        operation,
                        url: unsigned.split('?').next().unwrap_or_default().to_owned(),
                        cause: BlobFailure::Transport,
                    });
                    if attempt == self.retries {
                        return Err(BlobFailure::HttpTransport);
                    }
                    attempt += 1;
                    tokio::task::yield_now().await;
                }
                outcome => return outcome,
            }
        }
    }

    async fn fetch(
        &self,
        target: &BlobTarget,
        head: bool,
        limit: usize,
    ) -> Result<BlobDownload, BlobFailure> {
        let request = Request::builder()
            .method(if head { Method::HEAD } else { Method::GET })
            .uri(target.url())
            .header("x-ms-version", "2021-12-02")
            .body(Arc::from([]))
            .map_err(|_| BlobFailure::Integrity)?;
        let response = self
            .send(target.account(), target.auth(), "download", request)
            .await?;
        response_body(response, head, limit).await
    }

    /// Check stored properties separately from the delivered representation.
    /// A sample transport may already have decoded a GET and removed its encoding.
    ///
    /// # Errors
    /// Rejects an unauthorized token, a property mismatch, malformed bytes,
    /// a payload at or below the threshold or a missing expected hash.
    pub async fn verify_stored(
        &self,
        policy: &BlobPolicy,
        tokens: &[&str],
        hash: &str,
        want_gzip: bool,
        threshold: usize,
        maximum: usize,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!hash.is_empty(), "missing expected hash");
        let maximum = maximum.min(policy.defaults().1);
        let mut found = false;
        for token in tokens {
            let target = policy.authorize(token)?;
            let properties = self.fetch(&target, true, 0).await?;
            if properties.status != 200 {
                return Err(service_error(&properties).into());
            }
            anyhow::ensure!(
                properties.gzip == want_gzip,
                "stored gzip={}, want {want_gzip}",
                properties.gzip
            );
            let response = self
                .fetch(&target, false, maximum.saturating_mul(2))
                .await?;
            let bytes = decode_download(response, maximum, None, Arc::new(Gzip)).await?;
            anyhow::ensure!(
                bytes.len() > threshold,
                "stored payload at or below threshold"
            );
            found |= bytes
                .windows(hash.len())
                .any(|part| part == hash.as_bytes());
        }
        anyhow::ensure!(found, "stored payloads did not contain the expected hash");
        Ok(())
    }
}

async fn response_body<R: Read + Send + 'static>(
    response: Response<R>,
    head: bool,
    limit: usize,
) -> Result<BlobDownload, BlobFailure> {
    let (parts, body) = response.into_parts();
    let status = parts.status.as_u16();
    if parts.status.is_redirection() {
        return Err(BlobFailure::Status(status));
    }
    let headers = parts.headers;
    let gzip = match headers.get("content-encoding") {
        None => false,
        Some(value) if value.as_bytes().eq_ignore_ascii_case(b"gzip") => true,
        Some(value) if value.as_bytes().eq_ignore_ascii_case(b"identity") => false,
        _ => return Err(BlobFailure::Integrity),
    };
    if headers.get_all("content-encoding").iter().count() > 1 {
        return Err(BlobFailure::Integrity);
    }
    let length = headers
        .get("content-length")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .ok_or(BlobFailure::Integrity)
        })
        .transpose()?;
    if headers.get_all("content-length").iter().count() > 1 {
        return Err(BlobFailure::Integrity);
    }
    let code = headers
        .get("x-ms-error-code")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let mut metadata = Vec::new();
    for (key, value) in &headers {
        if let Some(name) = key.as_str().strip_prefix("x-ms-meta-") {
            metadata.push((
                name.to_owned(),
                value
                    .to_str()
                    .map_err(|_| BlobFailure::Integrity)?
                    .to_owned(),
            ));
        }
    }
    let bytes = if head {
        Vec::new()
    } else {
        let maximum = if parts.status.is_success() {
            limit
        } else {
            64 * 1024
        };
        if let Some(size) = length {
            bound(size, maximum)?;
        }
        tokio::task::spawn_blocking(move || {
            crate::payload::io::read_plain_blob(body, maximum, &AtomicBool::new(false))
        })
        .await
        .map_err(|_| BlobFailure::Transport)??
    };
    if !head && length.is_some_and(|n| n != bytes.len()) {
        return Err(BlobFailure::Transport);
    }
    Ok(BlobDownload {
        status,
        bytes,
        gzip,
        code,
        metadata,
    })
}

impl<E: BlobExchange> BlobTransport for HttpBlobs<E> {
    fn destination(&self, target: &BlobTarget) -> String {
        target.url()
    }
    async fn create(
        &self,
        account: &str,
        container: &str,
        auth: BlobAuth,
    ) -> Result<(), BlobFailure> {
        if !crate::blob_options::container_valid(container) {
            return Err(BlobFailure::Integrity);
        }
        let request = Request::put(format!("{account}/{container}?restype=container"))
            .header("x-ms-version", "2021-12-02")
            .header("content-length", 0)
            .body(Arc::from([]))
            .map_err(|_| BlobFailure::Integrity)?;
        let response = self.send(account, auth, "create", request).await?;
        if response.status().as_u16() == 201 {
            return Ok(());
        }
        Err(service_error(&response_body(response, false, 0).await?))
    }
    async fn put(
        &self,
        target: &BlobTarget,
        body: Vec<u8>,
        gzip_encoding: bool,
        size: usize,
        hash: String,
    ) -> Result<(), BlobFailure> {
        let mut builder = Request::put(target.url())
            .header("x-ms-version", "2021-12-02")
            .header("x-ms-blob-type", "BlockBlob")
            .header("content-length", body.len())
            .header("x-ms-meta-durabletask_size", size)
            .header("x-ms-meta-durabletask_sha256", hash);
        if gzip_encoding {
            builder = builder.header("x-ms-blob-content-encoding", "gzip");
        }
        let request = builder
            .body(Arc::from(body))
            .map_err(|_| BlobFailure::Integrity)?;
        let response = self
            .send(target.account(), target.auth(), "upload", request)
            .await?;
        if response.status().as_u16() == 201 {
            return Ok(());
        }
        Err(service_error(&response_body(response, false, 0).await?))
    }
    async fn get(&self, target: &BlobTarget, limit: usize) -> Result<BlobDownload, BlobFailure> {
        self.fetch(target, false, limit).await
    }
}

impl StorageSettings<'_> {
    /// Drive a sample worker while the scenario and its owned-instance cleanup
    /// run. Supply the owner future and handle from the same worker run. On a
    /// deadline the owner is dropped, closing intake with settlement unknown.
    /// The deletion callback receives only the fresh container from these settings.
    ///
    /// # Errors
    /// Preserves the scenario diagnostic on cleanup failures. Failed purge,
    /// unknown drain or unsuccessful settlement retains the container.
    pub async fn run_with_cleanup(
        &self,
        worker: impl Future<Output = anyhow::Result<()>>,
        handle: &WorkerHandle,
        scenario: impl Future<Output = anyhow::Result<()>>,
        purge: impl Future<Output = anyhow::Result<()>>,
        budget: std::time::Duration,
        delete: impl AsyncFnOnce(&str) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        tokio::pin!(worker, scenario, purge);
        let (result, finished) = tokio::select! {
            biased;
            result=&mut scenario=>(result,None),
            done=&mut worker=>(Err(anyhow::anyhow!("worker exited before scenario completion")),Some(done)),
        };
        let (purged, finished) = match finished {
            Some(done) => (purge.await, Some(done)),
            None => tokio::select! {
                result=&mut purge=>(result,None),
                done=&mut worker=>(purge.await,Some(done)),
            },
        };
        handle.stop();
        let drain = async {
            match finished {
                Some(done) => done?,
                None => worker.await?,
            }
            anyhow::ensure!(
                handle.wait().await == WorkerExit::Drained,
                "worker drain unconfirmed"
            );
            Ok::<(), anyhow::Error>(())
        };
        let drained = tokio::time::timeout(budget, drain)
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity);
        let cleanup = match drained {
            Err(error) => Err(error.context(format!(
                "storage container {} retained because worker shutdown did not confirm drain",
                self.container
            ))),
            Ok(()) => match purged {
                Err(error) => Err(error.context(format!(
                    "storage container {} retained because purge failed",
                    self.container
                ))),
                Ok(()) => delete(&self.container).await,
            },
        };
        match (result, cleanup) {
            (Err(scenario), Err(cleanup)) => {
                let diagnostic = format!("{scenario:#}: {cleanup}");
                Err(cleanup.context(diagnostic))
            }
            (result, Ok(())) => result,
            (Ok(()), Err(cleanup)) => Err(cleanup),
        }
    }
}

/// An isolated local Azure Storage development account for integration runs.
/// This module never resolves DNS or reads application credentials.
#[cfg(feature = "emulator-tests")]
pub mod azurite {
    use super::{
        BlobAuth, BlobExchange, BlobFailure, BlobOptions, BlobPolicy, BlobTransport, HttpBlobs,
        Request, Response, Uuid, response_body, service_error,
    };
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use ring::hmac;
    use std::{
        io::{self, BufRead, BufReader, Read, Write},
        net::{Ipv4Addr, SocketAddr, TcpStream},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    const ROOT: &str = "http://127.0.0.1:10000/devstoreaccount1";
    const TIMEOUT: Duration = Duration::from_secs(10);
    type Outcome<T> = Result<T, BlobFailure>;

    /// One generated container. Clones share identity and initialization counters.
    #[derive(Clone)]
    pub struct Azurite {
        container: Arc<str>,
        creates: Arc<AtomicUsize>,
    }
    impl Azurite {
        /// Allocate a unique container name without performing I/O.
        #[must_use]
        pub fn isolated() -> Self {
            Self {
                container: format!("dtrust{}", Uuid::new_v4().simple()).into(),
                creates: Arc::default(),
            }
        }
        /// Name assigned to this scope.
        #[must_use]
        pub fn container(&self) -> &str {
            &self.container
        }
        /// Go-compatible options for this scope with default compression.
        #[must_use]
        pub fn options(&self) -> BlobOptions<'_> {
            let mut options = BlobOptions::connection_string("UseDevelopmentStorage=true");
            options.allow_insecure_http = true;
            options.container = self.container();
            options
        }
        /// Count actual create attempts from all attached stores.
        #[must_use]
        pub fn create_attempts(&self) -> usize {
            self.creates.load(Ordering::Relaxed)
        }

        fn target(&self, token: &str) -> Outcome<crate::blob_options::BlobTarget> {
            BlobPolicy::new(self.options())
                .and_then(|policy| policy.authorize(token))
                .map_err(|_| BlobFailure::Integrity)
        }

        /// Retrieve stored bytes without interpreting their content encoding.
        ///
        /// # Errors
        /// Rejects foreign references, missing objects, oversized reads and HTTP failures.
        pub async fn raw_blob(&self, token: &str, maximum: usize) -> Outcome<Vec<u8>> {
            let target = self.target(token)?;
            let result = HttpBlobs::new(self.clone()).get(&target, maximum).await?;
            if result.status != 200 {
                return Err(service_error(&result));
            }
            Ok(result.bytes)
        }

        async fn command(
            &self,
            builder: tonic::codegen::http::request::Builder,
        ) -> Outcome<super::BlobDownload> {
            let request = builder
                .header("x-ms-version", "2021-12-02")
                .body(Arc::from([]))
                .map_err(|_| BlobFailure::Integrity)?;
            let response = self.send(request, BlobAuth::SharedKey).await?;
            response_body(response, false, 1024 * 1024).await
        }
        /// Delete an authorized object in this scope.
        ///
        /// # Errors
        /// Rejects foreign references and unsuccessful deletes.
        pub async fn delete_blob(&self, token: &str) -> Outcome<()> {
            let result = self
                .command(Request::delete(self.target(token)?.url()))
                .await?;
            if result.status != 202 {
                return Err(service_error(&result));
            }
            Ok(())
        }
        /// Remove only the container generated for this scope. Returns false if absent.
        ///
        /// # Errors
        /// Reports transport errors and unconfirmed deletes.
        pub async fn delete_container(&self) -> Outcome<bool> {
            let result = self
                .command(Request::delete(format!(
                    "{ROOT}/{}?restype=container",
                    self.container
                )))
                .await?;
            match result.status {
                202 => Ok(true),
                404 if service_error(&result) == BlobFailure::ContainerNotFound => Ok(false),
                _ => Err(service_error(&result)),
            }
        }
        /// Inspect a single page of generated ASCII object names. Missing containers
        /// are empty because the SDK creates them lazily.
        ///
        /// # Errors
        /// Rejects incomplete listings, unsupported names and service failures.
        pub async fn blob_names(&self) -> Outcome<Vec<String>> {
            let result = self
                .command(Request::get(format!(
                    "{ROOT}/{}?restype=container&comp=list",
                    self.container
                )))
                .await?;
            if result.status != 200 {
                return match service_error(&result) {
                    BlobFailure::ContainerNotFound => Ok(Vec::new()),
                    other => Err(other),
                };
            }
            let xml = std::str::from_utf8(&result.bytes).map_err(|_| BlobFailure::Integrity)?;
            if !xml.contains("<EnumerationResults")
                || !xml.trim_end().ends_with("</EnumerationResults>")
                || xml
                    .split_once("<NextMarker>")
                    .is_some_and(|(_, s)| !s.starts_with("</NextMarker>"))
            {
                return Err(BlobFailure::Integrity);
            }
            let mut names = Vec::new();
            for entry in xml.split("<Blob>").skip(1) {
                let entry = entry.split_once("</Blob>").ok_or(BlobFailure::Integrity)?.0;
                let (_, name) = entry
                    .split_once("<Name>")
                    .or_else(|| entry.split_once("<Name Encoded=\"false\">"))
                    .ok_or(BlobFailure::Integrity)?;
                let name = name.split_once("</Name>").ok_or(BlobFailure::Integrity)?.0;
                if !valid_object(name) || name.contains('%') {
                    return Err(BlobFailure::Integrity);
                }
                names.push(name.to_owned());
            }
            Ok(names)
        }
    }

    impl BlobExchange for Azurite {
        type Body = Box<dyn Read + Send>;
        async fn send(
            &self,
            request: Request<Arc<[u8]>>,
            auth: BlobAuth,
        ) -> Outcome<Response<Self::Body>> {
            let uri = request.uri();
            let path = format!("/devstoreaccount1/{}", self.container);
            if auth != BlobAuth::SharedKey
                || uri.scheme_str() != Some("http")
                || uri.authority().map(|a| a.as_str()) != Some("127.0.0.1:10000")
            {
                return Err(BlobFailure::Integrity);
            }
            // This exchange accepts only the exact request shapes emitted by HttpBlobs.
            let object = uri
                .path()
                .strip_prefix(&path)
                .and_then(|s| s.strip_prefix('/'));
            match (request.method().as_str(), uri.query(), uri.path() == path) {
                ("PUT", Some("restype=container"), true) => {
                    self.creates.fetch_add(1, Ordering::Relaxed);
                }
                ("DELETE", Some("restype=container"), true)
                | ("GET", Some("restype=container&comp=list"), true) => {}
                ("GET" | "HEAD" | "PUT" | "DELETE", None, false)
                    if object.is_some_and(valid_object) => {}
                _ => return Err(BlobFailure::Integrity),
            }
            tokio::task::spawn_blocking(move || exchange(request))
                .await
                .map_err(|_| BlobFailure::Transport)?
        }
    }

    // Only generated names and simple instance prefixes are supported.
    fn valid_object(name: &str) -> bool {
        let decoded = name.replace("%2F", "/");
        decoded.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
    }

    fn exchange(request: Request<Arc<[u8]>>) -> Outcome<Response<Box<dyn Read + Send>>> {
        let mut headers = std::collections::BTreeMap::new();
        for (key, value) in request.headers() {
            let name = key.as_str();
            if !matches!(
                name,
                "content-length"
                    | "x-ms-version"
                    | "x-ms-blob-type"
                    | "x-ms-blob-content-encoding"
                    | "x-ms-meta-durabletask_size"
                    | "x-ms-meta-durabletask_sha256"
            ) {
                return Err(BlobFailure::Integrity);
            }
            if name != "content-length" {
                headers.insert(
                    name,
                    value
                        .to_str()
                        .map_err(|_| BlobFailure::Integrity)?
                        .to_owned(),
                );
            }
        }
        headers.insert(
            "x-ms-date",
            chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string(),
        );
        let length = request.body().len();
        let length_field = if length == 0 {
            String::new()
        } else {
            length.to_string()
        };
        // Shared Key for version 2015-02-21 and later. The account occurs twice
        // because the path-style emulator includes it in the request URI.
        let mut canonical = [
            request.method().as_str(),
            "",
            "",
            &length_field,
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
        ]
        .join("\n");
        canonical.push('\n');
        for (name, value) in &headers {
            canonical.push_str(&format!("{name}:{}\n", value.trim()));
        }
        canonical.push_str("/devstoreaccount1");
        canonical.push_str(request.uri().path());
        match request.uri().query() {
            Some("restype=container") => canonical.push_str("\nrestype:container"),
            Some("restype=container&comp=list") => {
                canonical.push_str("\ncomp:list\nrestype:container")
            }
            None => {}
            _ => return Err(BlobFailure::Integrity),
        }
        let bytes = STANDARD
            .decode(std::env::var("DTS_AZURITE_KEY").map_err(|_| BlobFailure::Integrity)?)
            .map_err(|_| BlobFailure::Integrity)?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, &bytes);
        let signature = STANDARD.encode(hmac::sign(&key, canonical.as_bytes()).as_ref());
        let path = request
            .uri()
            .path_and_query()
            .ok_or(BlobFailure::Integrity)?;
        let mut wire = format!(
            "{} {path} HTTP/1.1\r\nHost: 127.0.0.1:10000\r\nConnection: close\r\nContent-Length: {length}\r\n",
            request.method()
        );
        for (name, value) in headers {
            wire.push_str(&format!("{name}: {value}\r\n"));
        }
        wire.push_str(&format!(
            "Authorization: SharedKey devstoreaccount1:{signature}\r\n\r\n"
        ));
        round_trip(wire.as_bytes(), request.body()).map_err(|_| BlobFailure::Transport)
    }

    fn line(reader: &mut impl BufRead, remaining: &mut usize) -> io::Result<String> {
        let mut value = String::new();
        let n = Read::take(reader, *remaining as u64).read_line(&mut value)?;
        *remaining -= n;
        if !value.ends_with("\r\n") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        value.truncate(n - 2);
        Ok(value)
    }

    fn round_trip(headers: &[u8], body: &[u8]) -> io::Result<Response<Box<dyn Read + Send>>> {
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 10000));
        let mut socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        socket.write_all(headers)?;
        socket.write_all(body)?;
        let mut input = BufReader::new(socket);
        let mut remaining = 64 * 1024;
        let status = line(&mut input, &mut remaining)?;
        let code = status
            .strip_prefix("HTTP/1.1 ")
            .and_then(|s| s.split_whitespace().next())
            .and_then(|n| n.parse::<u16>().ok())
            .ok_or(io::ErrorKind::InvalidData)?;
        let mut builder = Response::builder().status(code);
        let mut chunked = false;
        let mut length = None;
        loop {
            let header = line(&mut input, &mut remaining)?;
            if header.is_empty() {
                break;
            }
            let (name, value) = header.split_once(':').ok_or(io::ErrorKind::InvalidData)?;
            let value = value.trim();
            if name.eq_ignore_ascii_case("transfer-encoding") {
                if chunked || !value.eq_ignore_ascii_case("chunked") {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                if length.is_some() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                length = Some(
                    value
                        .parse::<u64>()
                        .map_err(|_| io::ErrorKind::InvalidData)?,
                );
            }
            builder = builder.header(name, value);
        }
        let body: Box<dyn Read + Send> = match (chunked, length) {
            (true, Some(_)) => return Err(io::ErrorKind::InvalidData.into()),
            (true, None) => Box::new(Chunks {
                input,
                left: 0,
                done: false,
            }),
            (false, Some(n)) => Box::new(input.take(n)),
            (false, None) => Box::new(input),
        };
        builder
            .body(body)
            .map_err(|_| io::ErrorKind::InvalidData.into())
    }

    struct Chunks {
        input: BufReader<TcpStream>,
        left: usize,
        done: bool,
    }
    impl Read for Chunks {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.done || buffer.is_empty() {
                return Ok(0);
            }
            if self.left == 0 {
                let mut remaining = 128;
                let size = line(&mut self.input, &mut remaining)?;
                self.left =
                    usize::from_str_radix(&size, 16).map_err(|_| io::ErrorKind::InvalidData)?;
                if self.left == 0 {
                    if !line(&mut self.input, &mut remaining)?.is_empty() {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    self.done = true;
                    return Ok(0);
                }
            }
            let count = buffer.len().min(self.left);
            let read = self.input.read(&mut buffer[..count])?;
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.left -= read;
            if self.left == 0 {
                let mut crlf = [0u8; 2];
                self.input.read_exact(&mut crlf)?;
                if crlf != *b"\r\n" {
                    return Err(io::ErrorKind::InvalidData.into());
                }
            }
            Ok(read)
        }
    }
}

/// HTTP/2 over TLS for one identity-authenticated origin. The caller supplies
/// a nonblocking authorization header provider for the approved request URI.
/// No redirects, content negotiation, transparent decompression or HTTP retries
/// occur in this layer. Use HttpBlobs to select any retry policy.
pub struct IdentityHttp2<F> {
    authority: tonic::codegen::http::uri::Authority,
    channel: tonic::transport::Channel,
    timeout: std::time::Duration,
    authorize: F,
}

impl<F> IdentityHttp2<F>
where
    F: Fn(&tonic::codegen::http::Uri) -> Result<tonic::codegen::http::HeaderValue, BlobFailure>
        + Send
        + Sync,
{
    /// Prepare a lazy HTTP/2 channel on the current Tokio runtime. Supply an
    /// HTTPS origin without a path, and configure the trusted roots in TLS.
    /// The callback must provide a complete Authorization header without
    /// blocking. The timeout covers headers and all response frames.
    ///
    /// # Errors
    /// Returns [PayloadError::InvalidOptions] for invalid TLS, origin, timeout
    /// or runtime configuration.
    pub fn new(
        origin: &str,
        tls: tonic::transport::ClientTlsConfig,
        timeout: std::time::Duration,
        authorize: F,
    ) -> Result<Self, PayloadError> {
        let endpoint = tonic::transport::Endpoint::from_shared(origin.to_owned())
            .map_err(|_| PayloadError::InvalidOptions)?;
        let uri = endpoint.uri();
        let authority = uri.authority().ok_or(PayloadError::InvalidOptions)?.clone();
        if uri.scheme_str() != Some("https")
            || authority.as_str().contains('@')
            || !matches!(uri.path(), "" | "/")
            || uri.query().is_some()
            || timeout.is_zero()
            || tokio::runtime::Handle::try_current().is_err()
            || tokio::time::Instant::now().checked_add(timeout).is_none()
        {
            return Err(PayloadError::InvalidOptions);
        }
        let channel = endpoint
            .tls_config(tls)
            .map_err(|_| PayloadError::InvalidOptions)?
            .connect_timeout(timeout)
            .connect_lazy();
        Ok(Self {
            authority,
            channel,
            timeout,
            authorize,
        })
    }
}

impl<F> BlobExchange for IdentityHttp2<F>
where
    F: Fn(&tonic::codegen::http::Uri) -> Result<tonic::codegen::http::HeaderValue, BlobFailure>
        + Send
        + Sync,
{
    type Body = Box<dyn Read + Send>;
    async fn send(
        &self,
        mut request: Request<Arc<[u8]>>,
        auth: BlobAuth,
    ) -> Result<Response<Self::Body>, BlobFailure> {
        use tonic::codegen::{Bytes, Service, http::header};
        let uri = request.uri();
        // Channel replaces the origin. Check before requesting credentials.
        if auth != BlobAuth::Identity
            || uri.scheme_str() != Some("https")
            || uri.authority() != Some(&self.authority)
            || uri
                .query()
                .is_some_and(|q| request.method() != Method::PUT || q != "restype=container")
            || request.headers().contains_key(header::HOST)
        {
            return Err(BlobFailure::Integrity);
        }
        let mut authorization = (self.authorize)(uri)?;
        authorization.set_sensitive(true);
        request
            .headers_mut()
            .insert(header::AUTHORIZATION, authorization);
        request.headers_mut().remove(header::ACCEPT_ENCODING);
        let request = request.map(|body| {
            if body.is_empty() {
                tonic::body::Body::empty()
            } else {
                tonic::body::Body::new(tonic::service::AxumBody::from(Bytes::from_owner(body)))
            }
        });
        let mut channel = self.channel.clone();
        let deadline = tokio::time::Instant::now()
            .checked_add(self.timeout)
            .ok_or(BlobFailure::Transport)?;
        let response = tokio::time::timeout_at(deadline, async {
            std::future::poll_fn(|cx| channel.poll_ready(cx)).await?;
            channel.call(request).await
        })
        .await
        .map_err(|_| BlobFailure::Transport)?
        .map_err(|_| BlobFailure::Transport)?;
        Ok(response.map(|body| {
            Box::new(Http2Reader {
                body,
                pending: Bytes::new(),
                deadline,
                runtime: tokio::runtime::Handle::current(),
            }) as Self::Body
        }))
    }
}

// BlobExchange readers run inside response_body's blocking task. Pull one
// frame at a time, with the same deadline that covered response headers.
struct Http2Reader {
    body: tonic::body::Body,
    pending: tonic::codegen::Bytes,
    deadline: tokio::time::Instant,
    runtime: tokio::runtime::Handle,
}
impl Read for Http2Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        use tonic::codegen::Body as _;
        if buf.is_empty() {
            return Ok(0);
        }
        while self.pending.is_empty() {
            let frame = self
                .runtime
                .block_on(async {
                    tokio::time::timeout_at(
                        self.deadline,
                        std::future::poll_fn(|cx| {
                            std::pin::Pin::new(&mut self.body).poll_frame(cx)
                        }),
                    )
                    .await
                })
                .map_err(|_| io::ErrorKind::TimedOut)?;
            let Some(frame) = frame else { return Ok(0) };
            if let Ok(data) = frame
                .map_err(|_| io::ErrorKind::ConnectionAborted)?
                .into_data()
            {
                self.pending = data;
            }
        }
        let n = buf.len().min(self.pending.len());
        buf[..n].copy_from_slice(&self.pending.split_to(n));
        Ok(n)
    }
}
