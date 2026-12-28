//! Bounded payload transfers and Python-compatible blob references.
//!
//! Adapted from Microsoft durabletask-go/internal/largepayload and payload,
//! and durabletask-python's Azure Blob extension. Use bounded operations for
//! independent fields. The ordered codec methods retain sequential semantics.

use super::{
    AsyncPayloadStore, PayloadCodec, PayloadError, PayloadFields, PayloadPolicy, PayloadStore,
    StorageFormat, sha256,
};
use crate::{
    blob_options::{BlobBackend, BlobFailure, BlobOptions, BlobPolicy, BlobStore},
    wire::TaskFailureDetails,
};
use std::{
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
};
use subtle::ConstantTimeEq;

const MAX_ACTIVE: usize = 8;
type Outcome = Result<(), PayloadError>;

// Keep the futures local. They can borrow separate fields and cannot outlive
// the message. Only a completed operation can release a dispatch slot.
async fn dispatch<F: Future<Output = Outcome>>(
    work: impl Iterator<Item = F>,
    stop: &AtomicBool,
) -> Outcome {
    let mut queued = work.enumerate().peekable();
    let mut active = Vec::with_capacity(MAX_ACTIVE);
    let mut failure: Option<(usize, PayloadError)> = None;
    let mut cancelled = false;
    poll_fn(|cx| {
        loop {
            while failure.is_none()
                && !cancelled
                && active.len() < MAX_ACTIVE
                && queued.peek().is_some()
            {
                if stop.load(Ordering::Acquire) {
                    cancelled = true;
                    break;
                }
                if let Some((ordinal, future)) = queued.next() {
                    active.push((ordinal, Box::pin(future)));
                }
            }
            let mut index = 0;
            while index < active.len() {
                let (ordinal, future) = &mut active[index];
                match future.as_mut().poll(cx) {
                    Poll::Pending => index += 1,
                    Poll::Ready(result) => {
                        if let Err(error) = result
                            && failure.as_ref().is_none_or(|(first, _)| *ordinal < *first)
                        {
                            failure = Some((*ordinal, error));
                        }
                        drop(active.remove(index));
                    }
                }
            }
            if failure.is_none()
                && !cancelled
                && active.len() < MAX_ACTIVE
                && queued.peek().is_some()
            {
                continue;
            }
            if !active.is_empty() {
                return Poll::Pending;
            }
            return Poll::Ready(if let Some((_, error)) = failure.take() {
                Err(error)
            } else if cancelled {
                Err(PayloadError::Cancelled(Arc::new(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "payload dispatch cancelled",
                ))))
            } else {
                Ok(())
            });
        }
    })
    .await
}

impl<S: AsyncPayloadStore> PayloadCodec<'_, S> {
    /// Preflight the message, then overlap up to eight uploads. Set `stop` to
    /// prevent new work. Claimed uploads finish and retain successful writes.
    ///
    /// # Errors
    /// Returns a preflight error, the earliest failed field in message order,
    /// or cancellation if an upload was skipped and no operation failed.
    pub async fn externalize_bounded(
        &self,
        message: &mut impl PayloadFields,
        instance: Option<&str>,
        stop: &AtomicBool,
    ) -> Outcome {
        let work = self
            .plan(message, false)?
            .into_iter()
            .map(|field| async move {
                let store = self.store.ok_or(PayloadError::Unsupported)?;
                let location = store.upload_async(field.as_bytes(), instance).await?;
                *field = self.replacement(field.as_bytes(), location)?;
                Ok(())
            });
        dispatch(work, stop).await
    }

    /// Resolve up to eight independent references at once. Ordinary values
    /// require no dispatch. A stop request drains all claimed reads.
    ///
    /// # Errors
    /// Returns the earliest field error in message order, or cancellation
    /// when a read was skipped and no claimed read failed.
    pub async fn hydrate_bounded(
        &self,
        message: &mut impl PayloadFields,
        stop: &AtomicBool,
    ) -> Outcome {
        let work = self.fields(message).into_iter().filter_map(|field| {
            // A native target borrows the field. Reborrow it inside the future
            // so the exclusive field reference can move with the job.
            let descriptor = self.target(field).transpose()?.map(|target| match target {
                super::Target::Descriptor(value) => Some(value),
                super::Target::Native(_) => None,
            });
            Some(async move {
                let target = match descriptor? {
                    Some(value) => super::Target::Descriptor(value),
                    None => super::Target::Native(field.as_str()),
                };
                let store = self.store.ok_or(PayloadError::Unsupported)?;
                let bytes = store
                    .download_async(target.location(), self.maximum)
                    .await?;
                let decoded = target.decode(bytes, self.maximum)?;
                *field = decoded;
                Ok(())
            })
        });
        dispatch(work, stop).await
    }
}

/// An owned, preflighted copy for callers that must release the source
/// message before storage I/O. Use the in-place codec for exclusive access.
#[must_use]
pub struct UploadSnapshot<'a, 'store, M, S> {
    codec: &'a PayloadCodec<'store, S>,
    message: M,
}

impl<'store, S: PayloadPolicy> PayloadCodec<'store, S> {
    /// Freeze the message and check its upload limits before enqueueing it.
    /// The returned plan does not borrow the source message.
    ///
    /// # Errors
    /// Rejects invalid references and oversized uploads before any store call.
    pub fn plan_snapshot<M: PayloadFields + Clone>(
        &self,
        source: &M,
    ) -> Result<UploadSnapshot<'_, 'store, M, S>, PayloadError> {
        let mut message = source.clone();
        self.plan(&mut message, false)?;
        Ok(UploadSnapshot {
            codec: self,
            message,
        })
    }
}
impl<M: PayloadFields, S: PayloadStore> UploadSnapshot<'_, '_, M, S> {
    /// Return the transformed copy, leaving later source edits untouched.
    ///
    /// # Errors
    /// Propagates codec and storage failures. Earlier uploads can persist.
    pub fn upload(mut self, instance: Option<&str>) -> Result<M, PayloadError> {
        self.codec.externalize(&mut self.message, instance)?;
        Ok(self.message)
    }
}
impl<M: PayloadFields, S: AsyncPayloadStore> UploadSnapshot<'_, '_, M, S> {
    /// Upload the snapshot in wire order and return the transformed copy.
    ///
    /// # Errors
    /// Propagates codec and storage failures. Earlier uploads can persist.
    pub async fn upload_async(mut self, instance: Option<&str>) -> Result<M, PayloadError> {
        self.codec
            .externalize_async(&mut self.message, instance)
            .await?;
        Ok(self.message)
    }
}

impl PayloadError {
    /// Produce compact wire details from a public diagnostic supplied as bytes.
    /// The byte limit applies before removing invalid UTF-8 sequences. Never
    /// supply payload data, references or credentials.
    #[must_use]
    pub fn failure_details_bytes(&self, public: &[u8]) -> Option<TaskFailureDetails> {
        if !self.is_permanent() {
            return None;
        }
        let message: String = public[..public.len().min(1024)]
            .utf8_chunks()
            .map(|chunk| chunk.valid())
            .collect();
        self.failure_details(&message)
    }
}

/// Check decoded bytes against Go Azure Blob metadata. Legacy .NET blobs
/// can omit both headers. Pass metadata keys without the HTTP prefix.
///
/// # Errors
/// Reports integrity failure on incomplete, duplicated or mismatched metadata.
pub fn verify_blob_metadata<'a>(
    bytes: &[u8],
    metadata: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<(), BlobFailure> {
    let mut size = None;
    let mut hash = None;
    for (key, value) in metadata {
        let slot = if key.eq_ignore_ascii_case("durabletask_size") {
            &mut size
        } else if key.eq_ignore_ascii_case("durabletask_sha256") {
            &mut hash
        } else {
            continue;
        };
        if slot.replace(value).is_some() {
            return Err(BlobFailure::Integrity);
        }
    }
    match (size, hash) {
        (None, None) => Ok(()),
        (Some(len), Some(digest))
            if len.parse::<usize>() == Ok(bytes.len())
                && digest.len() == 64
                && bool::from(
                    sha256(bytes)
                        .as_bytes()
                        .ct_eq(digest.to_ascii_lowercase().as_bytes()),
                ) =>
        {
            Ok(())
        }
        _ => Err(BlobFailure::Integrity),
    }
}

/// Split a Python v1 token into a container and literal blob name. Syntax
/// recognition alone grants no read access. Authorize with [BlobPolicy].
///
/// # Errors
/// Rejects other versions and missing or empty components.
pub fn parse_python_blob_token(token: &str) -> Result<(&str, &str), PayloadError> {
    token
        .strip_prefix("blob:v1:")
        .and_then(|tail| tail.split_once(':'))
        .filter(|(owner, name)| !owner.is_empty() && !name.is_empty())
        .ok_or(PayloadError::InvalidReference)
}

/// Python's exclusive threshold and v1 wire format over the SDK blob backend.
/// The backend owns authentication, compression and integrity verification.
pub struct PythonBlobStore<B> {
    inner: BlobStore<B>,
    policy: BlobPolicy,
    threshold: usize,
}
impl<B: BlobBackend> PythonBlobStore<B> {
    /// Use the configured primary account. Zero selects the default threshold.
    ///
    /// # Errors
    /// Rejects invalid account settings and unsupported thresholds.
    pub fn new(
        options: BlobOptions<'_>,
        threshold: usize,
        backend: B,
    ) -> Result<Self, PayloadError> {
        let policy = BlobPolicy::new(options)?;
        let (default, maximum) = policy.defaults();
        let threshold = if threshold == 0 { default } else { threshold };
        policy.validate_limits(threshold, maximum)?;
        Ok(Self {
            inner: BlobStore::new(policy.clone(), backend),
            policy,
            threshold,
        })
    }
}
impl<B: BlobBackend> PayloadPolicy for PythonBlobStore<B> {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
    fn defaults(&self) -> (usize, usize) {
        (self.threshold, self.policy.defaults().1)
    }
    fn validate_limits(&self, threshold: usize, maximum: usize) -> Outcome {
        self.policy.validate_limits(threshold, maximum)
    }
    fn recognizes(&self, token: &str) -> bool {
        parse_python_blob_token(token).is_ok()
    }
    fn validate_token(&self, token: &str) -> Outcome {
        parse_python_blob_token(token)?;
        self.inner.validate_token(token)
    }
}
impl<B: BlobBackend> AsyncPayloadStore for PythonBlobStore<B> {
    async fn upload_async(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> Result<String, PayloadError> {
        let target = self.inner.upload_target(data, instance).await?;
        Ok(format!("blob:v1:{}:{}", target.container(), target.name()))
    }
    async fn download_async(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        parse_python_blob_token(token)?;
        self.inner.download_async(token, limit).await
    }
}

/// Read an uncompressed body on a blocking transport thread. Read at most
/// one byte past the limit and discard partial bytes on error. The transport
/// must interrupt its own blocked reads when immediate cancellation is needed.
///
/// # Errors
/// Returns a sanitized transport, cancellation or size failure.
pub fn read_plain_blob(
    body: impl std::io::Read,
    maximum: usize,
    stop: &AtomicBool,
) -> Result<Vec<u8>, BlobFailure> {
    read_bounded(body, maximum, stop, |_| BlobFailure::Transport)
}

pub(crate) fn read_bounded<E: From<BlobFailure>>(
    mut body: impl std::io::Read,
    maximum: usize,
    stop: &AtomicBool,
    transport: impl FnOnce(std::io::Error) -> E,
) -> Result<Vec<u8>, E> {
    let mut data = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        if stop.load(Ordering::Acquire) {
            return Err(BlobFailure::Cancelled.into());
        }
        let count = chunk.len().min((maximum - data.len()).saturating_add(1));
        let read = body.read(&mut chunk[..count]);
        if stop.load(Ordering::Acquire) {
            return Err(BlobFailure::Cancelled.into());
        }
        match read {
            Ok(0) => return Ok(data),
            Ok(n) if n > count => return Err(BlobFailure::Transport.into()),
            Ok(n) if n > maximum - data.len() => {
                return Err(BlobFailure::TooLarge {
                    size: maximum.saturating_add(1),
                    maximum,
                }
                .into());
            }
            Ok(n) => data.extend_from_slice(&chunk[..n]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(transport(error)),
        }
    }
}
