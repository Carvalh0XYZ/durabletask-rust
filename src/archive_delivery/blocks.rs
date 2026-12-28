//! Bounded block staging for the Go history archive protocol.
//! Adapted from Microsoft durabletask-go/exporthistory/storage.go and
//! internal/bloberrors/errors.go. See licenses/go.txt.
//!
//! Pass [`BlockPort`](crate::archive_delivery::blocks::BlockPort) to
//! [`ArchiveSink`](crate::export_delivery::ArchiveSink). Drive its receiver
//! concurrently in an authenticated transport. Only the transport owns secrets.
//! A stage is private to one attempt. Only a commit may replace an object.
use crate::{
    HistoryError,
    blob_options::BlobTarget,
    export_client::storage::ExportUpload,
    export_delivery::{BlobStager, ContainerError},
    failure_properties::DurableError,
    wire::TaskFailureDetails,
};
use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::{collections::BTreeMap, fmt, io, pin::Pin, sync::Arc};
use tokio::sync::{mpsc, oneshot};
use tonic::{
    Code,
    codegen::http::{Request, Response},
};
use uuid::Uuid;

/// Maximum bytes per staged block, matching the Go store.
pub const BLOCK_SIZE: usize = 1024 * 1024;
const MAX_BLOCKS: usize = 50_000;

/// One transport operation. Never follow redirects with the original credentials.
#[derive(Clone)]
pub enum BlockAction {
    /// Create the container at the authorized target.
    Create,
    /// PUT one complete uncommitted block with the supplied base64 identifier.
    Stage {
        /// Unique within this attempt. URL-encode as a query parameter.
        id: String,
        /// Rewindable body for this single request.
        bytes: Vec<u8>,
    },
    /// Atomically publish exactly these blocks in order.
    Commit {
        /// Base64 block identifiers.
        blocks: Vec<String>,
        /// Object headers and metadata on the final commit.
        headers: BTreeMap<String, String>,
    },
}
/// One request to an application-owned storage transport.
pub struct BlockCommand {
    /// Validated account, container and object.
    pub target: BlobTarget,
    /// Requested storage operation.
    pub action: BlockAction,
    /// Return the final response or transport error. Never log the raw response.
    /// If this channel closes before execution, discard the command.
    pub reply: oneshot::Sender<Result<Response<Vec<u8>>>>,
}

/// Safe diagnostics derived from the configured account, container and approved
/// redirect path. No raw request, redirect, free text or body is retained.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageFault {
    /// Operation class.
    pub operation: &'static str,
    /// Public container or approved container redirect endpoint, without a query.
    pub endpoint: String,
    /// Storage response status, absent on transport failure.
    pub status: Option<u16>,
    /// Validated service error name or a local redirect classification.
    pub code: Option<String>,
    /// Correlation identifier.
    pub request_id: Option<String>,
    /// Server-provided delay, never shortened by this adapter.
    pub retry_after_seconds: Option<u64>,
    /// Response body ended before the declared length.
    pub truncated: bool,
    /// The transport reached a deadline.
    pub timed_out: bool,
}
impl fmt::Display for StorageFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} export at {} failed", self.operation, self.endpoint)?;
        if let Some(status) = self.status {
            write!(f, " (HTTP {status})")?;
        }
        if let Some(code) = &self.code {
            if self.status == Some(307) && code == "InvalidRedirectLocation" {
                f.write_str(": invalid redirect location")?;
            } else {
                write!(f, " {code}")?;
            }
        }
        if self.truncated {
            f.write_str(": unexpected EOF")?;
        }
        if self.timed_out {
            f.write_str(": deadline exceeded")?;
        }
        Ok(())
    }
}
impl std::error::Error for StorageFault {}
impl StorageFault {
    /// Return the I/O category without exposing the original error.
    #[must_use]
    pub fn io_kind(&self) -> Option<io::ErrorKind> {
        if self.truncated {
            Some(io::ErrorKind::UnexpectedEof)
        } else if self.timed_out {
            Some(io::ErrorKind::TimedOut)
        } else {
            None
        }
    }

    /// Return a service-requested retry delay for a transient response only
    /// when it fits the caller's budget. Never shorten an excessive delay.
    #[must_use]
    pub fn retry_delay(&self, maximum: std::time::Duration) -> Option<std::time::Duration> {
        if !matches!(self.status, Some(408 | 429 | 500 | 502 | 503 | 504)) {
            return None;
        }
        self.retry_after_seconds
            .map(std::time::Duration::from_secs)
            .filter(|delay| *delay <= maximum)
    }
}

fn token(value: &str, hyphen: bool) -> Option<String> {
    (!value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || (hyphen && b == b'-')))
    .then(|| value.to_owned())
}

type RedirectResult = Pin<Box<dyn Future<Output = Result<Response<Vec<u8>>>> + Send>>;
struct ContainerRedirect {
    path: String,
    send: Box<dyn Fn(Request<()>) -> RedirectResult + Send + Sync>,
}
type ErrorLogger = Arc<dyn Fn(&str) + Send + Sync>;

fn valid_path(path: &str) -> bool {
    path.len() <= 1024
        && path.strip_prefix('/').is_some_and(|suffix| {
            suffix.split('/').all(|part| {
                !matches!(part, "" | "." | "..")
                    && part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-._~".contains(&c))
            })
        })
}

// Match the authority and path from configuration only. A Location may
// contribute a new signed query, never a host, headers or request bytes.
fn signed_query<'a>(response: &'a Response<Vec<u8>>, expected: &str) -> Option<&'a str> {
    let locations = response.headers().get_all("location");
    let mut values = locations.iter();
    let location = values.next()?.to_str().ok()?;
    if values.next().is_some() || location.len() > 8192 || location.contains(['#', '\\']) {
        return None;
    }
    let (path, query) = location.split_once('?')?;
    if path != expected || !query.is_ascii() {
        return None;
    }
    let mut signature = false;
    for field in query.split('&') {
        let (name, value) = field.split_once('=')?;
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric()) || value.is_empty() {
            return None;
        }
        if name.eq_ignore_ascii_case("comp")
            || (name.eq_ignore_ascii_case("restype") && value != "container")
        {
            return None;
        }
        if name.eq_ignore_ascii_case("sig") {
            if signature {
                return None;
            }
            signature = true;
        }
        let mut bytes = value.bytes();
        while let Some(c) = bytes.next() {
            if c == b'%' {
                if !bytes.next()?.is_ascii_hexdigit() || !bytes.next()?.is_ascii_hexdigit() {
                    return None;
                }
            } else if !c.is_ascii_graphic() {
                return None;
            }
        }
    }
    signature.then_some(query)
}

/// A bounded adapter for a caller-managed Azure block transport.
#[derive(Clone)]
pub struct BlockPort {
    tx: mpsc::Sender<BlockCommand>,
    redirect: Option<Arc<ContainerRedirect>>,
    logger: Option<ErrorLogger>,
    retries: u8,
    maximum: std::time::Duration,
}
impl BlockPort {
    /// Create a request queue with one waiting slot. Each upload awaits every response.
    #[must_use]
    pub fn channel() -> (Self, mpsc::Receiver<BlockCommand>) {
        let (tx, rx) = mpsc::channel(1);
        (
            Self {
                tx,
                redirect: None,
                logger: None,
                retries: 0,
                maximum: std::time::Duration::ZERO,
            },
            rx,
        )
    }
    async fn send(&self, target: &BlobTarget, action: BlockAction) -> Result<(), StorageFault> {
        let result = self.dispatch(target, action).await;
        if let Err(fault) = &result
            && let Some(log) = &self.logger
        {
            if fault
                .status
                .is_some_and(|status| (300..400).contains(&status))
            {
                log(&format!("ERROR {fault}"));
            } else if !(fault.operation == "create"
                && fault.status == Some(409)
                && fault.code.as_deref() == Some("ContainerAlreadyExists")
                && !fault.truncated)
            {
                // Never reflect service-provided header text into application logs.
                log(&format!(
                    "ERROR {} export at {} failed",
                    fault.operation, fault.endpoint
                ));
            }
        }
        result
    }
    /// Receive a sanitized diagnostic for a failed block operation. Never
    /// include signed request details in a transport's own logs.
    #[must_use]
    pub fn with_error_logger(mut self, log: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.logger = Some(Arc::new(log));
        self
    }

    /// Permit one signed, origin-relative 307 for an empty container PUT.
    /// The trusted path must come from configuration, independent of the response.
    /// Only HTTPS account roots using SAS are eligible. Stage and commit requests
    /// never follow redirects. The default is to reject all redirects.
    ///
    /// The separate sender receives a sensitive, already signed request. Send
    /// it once as given with no credentials, redirects, retries or URL logging.
    /// Bound the response at the transport. Only a clean 201 confirms creation.
    ///
    /// # Errors
    /// Rejects paths with an authority, query, fragment, escapes or dot segments.
    pub fn with_container_redirect<F>(
        mut self,
        path: &str,
        send: impl Fn(Request<()>) -> F + Send + Sync + 'static,
    ) -> Result<Self>
    where
        F: Future<Output = Result<Response<Vec<u8>>>> + Send + 'static,
    {
        ensure!(
            valid_path(path),
            "invalid configured container redirect path"
        );
        self.redirect = Some(Arc::new(ContainerRedirect {
            path: path.into(),
            send: Box::new(move |request| Box::pin(send(request))),
        }));
        Ok(self)
    }

    async fn dispatch(&self, target: &BlobTarget, action: BlockAction) -> Result<(), StorageFault> {
        // A commit may already have become visible. Never replay it.
        if !matches!(action, BlockAction::Commit { .. }) {
            for _ in 0..self.retries {
                match self.send_once(target, action.clone()).await {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        let Some(delay) = error.retry_delay(self.maximum) else {
                            return Err(error);
                        };
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
        self.send_once(target, action).await
    }
    /// Opt in to replaying container creation and private block staging on
    /// transient HTTP responses with an explicit, affordable Retry-After.
    #[must_use]
    pub fn with_retries(mut self, retries: u8, maximum: std::time::Duration) -> Self {
        self.retries = retries;
        self.maximum = maximum;
        self
    }
    async fn send_once(
        &self,
        target: &BlobTarget,
        action: BlockAction,
    ) -> Result<(), StorageFault> {
        let create = matches!(action, BlockAction::Create);
        let mut fault = StorageFault {
            operation: if create { "create" } else { "upload" },
            endpoint: format!(
                "{}/{}",
                target.account().trim_end_matches('/'),
                target.container()
            ),
            status: None,
            code: None,
            request_id: None,
            retry_after_seconds: None,
            truncated: false,
            timed_out: false,
        };
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(BlockCommand {
                target: target.clone(),
                action,
                reply,
            })
            .await
            .is_err()
        {
            return Err(fault);
        }
        let response = match rx.await {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                let classification = ReaderFault::classify([error]);
                fault.timed_out = classification.codes.contains(&Code::DeadlineExceeded)
                    || classification.io_kinds.contains(&io::ErrorKind::TimedOut);
                fault.truncated = classification
                    .io_kinds
                    .contains(&io::ErrorKind::UnexpectedEof);
                return Err(fault);
            }
            Err(_) => return Err(fault),
        };
        let header = |name: &str| response.headers().get(name).and_then(|v| v.to_str().ok());
        fault.status = Some(response.status().as_u16());
        if response.status().is_redirection() {
            // Redirect headers are untrusted even when they look like service IDs.
            fault.code = Some("RedirectNotAllowed".into());
            let Some(redirect) = self.redirect.as_ref().filter(|_| {
                create
                    && response.status().as_u16() == 307
                    && target.auth() == crate::blob_options::BlobAuth::Sas
                    && target
                        .account()
                        .strip_prefix("https://")
                        .is_some_and(|root| !root.contains('/'))
            }) else {
                return Err(fault);
            };
            fault.code = Some("InvalidRedirectLocation".into());
            let Some(query) = signed_query(&response, &redirect.path) else {
                return Err(fault);
            };
            let endpoint = format!("{}{}", target.account(), redirect.path);
            let Ok(request) = Request::put(format!("{endpoint}?{query}")).body(()) else {
                return Err(fault);
            };
            fault.endpoint = endpoint;
            let code = match (redirect.send)(request).await {
                Ok(reply)
                    if reply.status().as_u16() == 201
                        && reply.body().is_empty()
                        && !reply.headers().contains_key("x-ms-error-code")
                        && reply
                            .headers()
                            .get("content-length")
                            .is_none_or(|v| v == "0") =>
                {
                    return Ok(());
                }
                Ok(_) => "RedirectRejected",
                Err(_) => "RedirectTransport",
            };
            fault.code = Some(code.into());
            return Err(fault);
        }
        fault.code = header("x-ms-error-code").and_then(|s| token(s, false));
        fault.request_id = header("x-ms-request-id").and_then(|s| token(s, true));
        fault.retry_after_seconds = header("retry-after").and_then(|s| s.parse().ok());
        fault.truncated = header("content-length").is_some_and(|s| {
            s.parse::<usize>()
                .map_or(true, |n| n > response.body().len())
        });
        if response.status().as_u16() == 201
            && !fault.truncated
            && !response.headers().contains_key("x-ms-error-code")
        {
            Ok(())
        } else {
            Err(fault)
        }
    }
}
impl BlobStager for BlockPort {
    type Upload<'a> = BlockUpload;
    async fn create_container(&mut self, target: &BlobTarget) -> Result<(), ContainerError> {
        self.send(target, BlockAction::Create)
            .await
            .map_err(|fault| match (fault.status, fault.code.as_deref()) {
                (Some(409), Some("ContainerAlreadyExists")) if !fault.truncated => {
                    ContainerError::AlreadyExists
                }
                (Some(409), Some("ContainerBeingDeleted")) if !fault.truncated => {
                    ContainerError::BeingDeleted
                }
                _ => ContainerError::Service(Box::new(fault)),
            })
    }
    async fn stage(
        &mut self,
        target: BlobTarget,
        headers: BTreeMap<String, String>,
    ) -> Result<BlockUpload> {
        Ok(BlockUpload {
            port: self.clone(),
            target,
            headers,
            prefix: Uuid::new_v4().simple().to_string(),
            blocks: Vec::new(),
            pending: Vec::new(),
            failed: false,
        })
    }
}
/// A private upload. A canceled or failed stage permanently disables commit.
pub struct BlockUpload {
    port: BlockPort,
    target: BlobTarget,
    headers: BTreeMap<String, String>,
    prefix: String,
    blocks: Vec<String>,
    pending: Vec<u8>,
    failed: bool,
}
impl BlockUpload {
    async fn flush_block(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.failed = true;
        ensure!(
            self.blocks.len() < MAX_BLOCKS,
            "export exceeds Azure block limit"
        );
        let id = STANDARD.encode(format!("{}-{:08}", self.prefix, self.blocks.len()));
        let bytes = std::mem::take(&mut self.pending);
        self.request(BlockAction::Stage {
            id: id.clone(),
            bytes,
        })
        .await?;
        self.blocks.push(id);
        self.failed = false;
        Ok(())
    }
    async fn request(&self, action: BlockAction) -> Result<()> {
        match self.port.send(&self.target, action).await {
            Err(e) if e.status == Some(404) && e.code.as_deref() == Some("ContainerNotFound") => {
                Err(ContainerError::NotFound.into())
            }
            Err(e) => Err(e.into()),
            Ok(()) => Ok(()),
        }
    }
}
impl ExportUpload for BlockUpload {
    async fn write(&mut self, mut bytes: &[u8]) -> Result<()> {
        ensure!(!self.failed, "archive attempt aborted");
        while !bytes.is_empty() {
            let take = bytes.len().min(BLOCK_SIZE - self.pending.len());
            self.pending.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.pending.len() == BLOCK_SIZE {
                self.flush_block().await?;
            }
        }
        Ok(())
    }
    async fn commit(mut self) -> Result<()> {
        ensure!(!self.failed, "archive attempt aborted");
        self.flush_block().await?;
        let action = BlockAction::Commit {
            blocks: std::mem::take(&mut self.blocks),
            headers: std::mem::take(&mut self.headers),
        };
        self.request(action).await
    }
}

/// Classification copied from source branches without retaining sensitive error strings.
#[derive(Debug, Default, Clone)]
pub struct ReaderFault {
    /// Encountered I/O kinds, including unexpected EOF.
    pub io_kinds: Vec<io::ErrorKind>,
    /// Transport cancellation, deadline or other status codes.
    pub codes: Vec<Code>,
    /// The source rejected a history argument.
    pub invalid_argument: bool,
    /// Retry prohibition inherited from the source.
    pub non_retriable: bool,
    /// One hundred consecutive reads produced no data or terminal status.
    pub no_progress: bool,
}
impl ReaderFault {
    /// Pass every branch of a joined error. The original errors are discarded.
    pub fn classify(errors: impl IntoIterator<Item = anyhow::Error>) -> Self {
        let mut fault = Self::default();
        for error in errors {
            fault.invalid_argument |=
                error.downcast_ref::<HistoryError>() == Some(&HistoryError::InvalidArgument);
            if let Some(DurableError::TaskFailed { details, .. }) =
                error.downcast_ref::<DurableError>()
            {
                fault.non_retriable |= details.is_non_retriable;
            }
            for cause in error.chain() {
                if let Some(DurableError::TaskFailed { details, .. }) =
                    cause.downcast_ref::<DurableError>()
                {
                    fault.non_retriable |= details.is_non_retriable;
                }
                if let Some(HistoryError::InvalidArgument) = cause.downcast_ref::<HistoryError>() {
                    fault.invalid_argument = true;
                }
                if let Some(io) = cause.downcast_ref::<io::Error>() {
                    fault.io_kinds.push(io.kind());
                }
                if let Some(status) = cause.downcast_ref::<tonic::Status>() {
                    fault.codes.push(status.code());
                    fault.invalid_argument |= status.code() == Code::InvalidArgument;
                }
            }
        }
        fault
    }
    fn into_error(self) -> anyhow::Error {
        if self.non_retriable {
            let marker = DurableError::TaskFailed {
                name: "read export history".into(),
                id: 0,
                details: Box::new(TaskFailureDetails {
                    error_type: "HistoryReaderError".into(),
                    error_message: self.to_string(),
                    is_non_retriable: true,
                    ..Default::default()
                }),
            };
            anyhow::Error::new(marker).context(self)
        } else {
            self.into()
        }
    }
}
impl fmt::Display for ReaderFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("history read failed")?;
        if self.no_progress {
            f.write_str(": no progress")?;
        }
        if self.invalid_argument {
            f.write_str(": invalid argument")?;
        }
        for kind in &self.io_kinds {
            write!(f, " ({kind})")?;
        }
        for code in &self.codes {
            write!(f, " ({code:?})")?;
        }
        Ok(())
    }
}
impl std::error::Error for ReaderFault {}

/// Status accompanying the final byte of a source frame.
#[derive(Debug)]
pub enum ReadEnd {
    /// Continue reading.
    More,
    /// Successful end of input.
    Eof,
    /// Source error, even if the frame contains data.
    Failed(ReaderFault),
}
/// A one-frame queue preserving errors that accompany data. Each producer
/// frame may contain at most [BLOCK_SIZE] bytes. Closing the sender without explicit EOF fails the read.
pub struct BlockReader {
    rx: mpsc::Receiver<(Vec<u8>, ReadEnd)>,
    current: std::vec::IntoIter<u8>,
    status: ReadEnd,
    finished: bool,
}
impl BlockReader {
    /// Open a stream for one upload.
    #[must_use]
    pub fn channel() -> (mpsc::Sender<(Vec<u8>, ReadEnd)>, Self) {
        let (tx, rx) = mpsc::channel(1);
        (
            tx,
            Self {
                rx,
                current: Vec::new().into_iter(),
                status: ReadEnd::More,
                finished: false,
            },
        )
    }
    /// Fill as much of the destination as possible. A terminal result must
    /// be checked even when the returned count equals the destination length.
    pub async fn read(&mut self, block: &mut [u8]) -> (usize, ReadEnd) {
        if self.finished {
            return (
                0,
                ReadEnd::Failed(ReaderFault {
                    io_kinds: vec![io::ErrorKind::BrokenPipe],
                    ..Default::default()
                }),
            );
        }
        let mut used = 0;
        let mut empty = 0;
        while used < block.len() {
            if self.current.as_slice().is_empty() {
                let Some((bytes, status)) = self.rx.recv().await else {
                    self.finished = true;
                    return (
                        used,
                        ReadEnd::Failed(ReaderFault {
                            io_kinds: vec![io::ErrorKind::UnexpectedEof],
                            ..Default::default()
                        }),
                    );
                };
                if bytes.len() > BLOCK_SIZE {
                    self.finished = true;
                    return (
                        used,
                        ReadEnd::Failed(ReaderFault {
                            invalid_argument: true,
                            non_retriable: true,
                            ..Default::default()
                        }),
                    );
                }
                self.current = bytes.into_iter();
                self.status = status;
            }
            let n = (block.len() - used).min(self.current.len());
            block[used..used + n].copy_from_slice(&self.current.as_slice()[..n]);
            if n != 0 {
                let _ = self.current.nth(n - 1);
                used += n;
                empty = 0;
            } else {
                empty += 1;
            }
            if self.current.as_slice().is_empty() && !matches!(self.status, ReadEnd::More) {
                self.finished = true;
                return (used, std::mem::replace(&mut self.status, ReadEnd::More));
            }
            if empty == 100 {
                self.finished = true;
                return (
                    used,
                    ReadEnd::Failed(ReaderFault {
                        no_progress: true,
                        ..Default::default()
                    }),
                );
            }
        }
        (used, ReadEnd::More)
    }
    /// Publish a byte stream using the same staging abstraction as [crate::export_stream].
    ///
    /// # Errors
    /// Rejects source failure, premature disconnect, blocked progress or storage error.
    pub async fn publish(mut self, mut upload: impl ExportUpload) -> Result<()> {
        let mut buffer = vec![0; BLOCK_SIZE];
        loop {
            let (n, status) = self.read(&mut buffer).await;
            if let ReadEnd::Failed(fault) = status {
                return Err(fault.into_error());
            }
            if n != 0 {
                upload.write(&buffer[..n]).await?;
            }
            if matches!(status, ReadEnd::Eof) {
                return upload.commit().await;
            }
        }
    }
}

impl BlockCommand {
    /// Send one Azure REST request through an account-bound exchange. The
    /// exchange supplies authentication and API version and must not redirect.
    /// Discard queued work if the upload has already been cancelled.
    pub async fn execute(self, exchange: &impl crate::payload_transport::BlobExchange) {
        let Self {
            target,
            action,
            reply,
        } = self;
        if reply.is_closed() {
            return;
        }
        let response = exchange_block(exchange, &target, action).await;
        let _ = reply.send(response);
    }
}

async fn exchange_block(
    exchange: &impl crate::payload_transport::BlobExchange,
    target: &BlobTarget,
    action: BlockAction,
) -> Result<Response<Vec<u8>>> {
    use std::io::Read as _;
    let mut request = Request::builder().method("PUT");
    let valid_id = |id: &str| {
        !id.is_empty() && id.len() <= 88 && STANDARD.decode(id).is_ok_and(|raw| raw.len() <= 64)
    };
    let (uri, body) = match action {
        BlockAction::Create => (
            format!(
                "{}/{}?restype=container",
                target.account(),
                target.container()
            ),
            Vec::new(),
        ),
        BlockAction::Stage { id, bytes } => {
            ensure!(
                valid_id(&id) && bytes.len() <= BLOCK_SIZE,
                "invalid archive block"
            );
            let encoded = id
                .replace('+', "%2B")
                .replace('/', "%2F")
                .replace('=', "%3D");
            (
                format!("{}?comp=block&blockid={encoded}", target.url()),
                bytes,
            )
        }
        BlockAction::Commit { blocks, headers } => {
            ensure!(blocks.len() <= MAX_BLOCKS, "too many blocks");
            for (name, value) in headers {
                let name = name.to_ascii_lowercase();
                let key = match name.as_str() {
                    "content-type" => "x-ms-blob-content-type",
                    "content-encoding" => "x-ms-blob-content-encoding",
                    key if key.starts_with("x-ms-meta-") => key,
                    _ => anyhow::bail!("unsupported block list header"),
                };
                request = request.header(key, value);
            }
            let mut xml = String::from("<BlockList>");
            for id in blocks {
                ensure!(valid_id(&id), "invalid block list");
                xml.push_str("<Latest>");
                xml.push_str(&id);
                xml.push_str("</Latest>");
            }
            xml.push_str("</BlockList>");
            (format!("{}?comp=blocklist", target.url()), xml.into_bytes())
        }
    };
    let request = request
        .uri(uri)
        .header("content-length", body.len())
        .body(Arc::<[u8]>::from(body))?;
    let (parts, reader) = exchange.send(request, target.auth()).await?.into_parts();
    // Keep response headers even when a service error body ends early.
    // Never grant an unbounded allocation to a storage diagnostic.
    let (body, result) = tokio::task::spawn_blocking(move || {
        let mut body = Vec::new();
        let result = reader.take(65537).read_to_end(&mut body);
        (body, result)
    })
    .await?;
    if let Err(error) = result
        && (error.kind() != io::ErrorKind::UnexpectedEof
            || !parts
                .headers
                .get("content-length")
                .and_then(|s| s.to_str().ok()?.parse::<usize>().ok())
                .is_some_and(|len| len > body.len()))
    {
        return Err(error.into());
    }
    ensure!(body.len() <= 65536, "storage response exceeds limit");
    Ok(Response::from_parts(parts, body))
}
