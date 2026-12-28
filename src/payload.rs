//! JSON and raw wire values, bounded external storage, and payload field traversal.
//!
//! The codec is opt-in. Use the same storage policy and converter on each end.
//! Application converters must remain deterministic and read older payloads.
//!
//! ```
//! use durabletask::payload::{MemoryStore, Payload, PayloadCodec, decode_json};
//! let mut field = None;
//! Payload::Typed(vec![1, 2]).write_json(&mut field)?;
//! let store = MemoryStore::default();
//! let codec = PayloadCodec::new(Some(&store), 2, 1024)?;
//! codec.externalize(&mut field, Some("example"))?;
//! codec.hydrate(&mut field)?;
//! assert_eq!(decode_json::<Vec<u32>>(field.as_deref())?, Some(vec![1, 2]));
//! # Ok::<(), durabletask::payload::PayloadError>(())
//! ```

mod file;
pub use file::FileStore;
pub mod io;
pub mod resolution;

use crate::wire::{
    self, history_event::EventType as Event, operation_action::OperationActionType as Op,
    operation_result::ResultType, orchestrator_action::OrchestratorActionType as Action,
    send_entity_message_action::EntityMessageType as EntityMessage,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    error::Error,
    fmt,
    sync::{Arc, RwLock},
};
use subtle::ConstantTimeEq;

const REFERENCE: &str = "durabletask-payload:v1:";
const MAX_TOKEN_BYTES: usize = 64 * 1024;
const DEFAULT_MAX: usize = 64 * 1024 * 1024;

/// Input to a protobuf string wrapper. A typed JSON null is a present value.
pub enum Payload<T> {
    /// Clear the wrapper.
    Absent,
    /// Store this text verbatim, including an empty string.
    Raw(String),
    /// Serialize the supplied value.
    Typed(T),
}

impl<T> From<Option<T>> for Payload<T> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Absent, Self::Typed)
    }
}

impl<T> Payload<T> {
    /// Replace a field only after successful conversion. Raw and absent values bypass conversion.
    ///
    /// # Errors
    /// Propagates converter errors and rejects empty typed encodings.
    pub fn write_with(
        self,
        field: &mut Option<String>,
        convert: impl FnOnce(T) -> Result<String, PayloadError>,
    ) -> Result<(), PayloadError> {
        *field = match self {
            Self::Absent => None,
            Self::Raw(text) => Some(text),
            Self::Typed(value) => {
                let text = convert(value)?;
                if text.is_empty() {
                    return Err(PayloadError::EmptyEncoding);
                }
                Some(text)
            }
        };
        Ok(())
    }
}

impl<T: Serialize> Payload<T> {
    /// Write a field with the default JSON converter.
    ///
    /// # Errors
    /// Returns the JSON serialization error on failure.
    pub fn write_json(self, field: &mut Option<String>) -> Result<(), PayloadError> {
        self.write_with(field, |value| encode_json(&value))
    }
}

/// Serialize compact JSON with the HTML and line separator escaping used by Go.
///
/// # Errors
/// Returns a JSON error for values that cannot be serialized.
pub fn encode_json<T: Serialize + ?Sized>(value: &T) -> Result<String, PayloadError> {
    let text = serde_json::to_string(value).map_err(PayloadError::Json)?;
    if !text.contains(['<', '>', '&', '\u{2028}', '\u{2029}']) {
        return Ok(text);
    }
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '<' => escaped.push_str("\\u003c"),
            '>' => escaped.push_str("\\u003e"),
            '&' => escaped.push_str("\\u0026"),
            '\u{2028}' => escaped.push_str("\\u2028"),
            '\u{2029}' => escaped.push_str("\\u2029"),
            _ => escaped.push(ch),
        }
    }
    Ok(escaped)
}

/// Decode a present wrapper. The converter may borrow from the original field.
///
/// # Errors
/// Propagates the converter error unchanged.
pub fn read_with<'a, T, E>(
    field: Option<&'a str>,
    convert: impl FnOnce(&'a str) -> Result<T, E>,
) -> Result<Option<T>, E> {
    field.map(convert).transpose()
}

/// Read JSON while retaining the distinction between absence and a present JSON null.
///
/// # Errors
/// Returns a JSON error for empty, malformed or incompatible data.
pub fn decode_json<'a, T: Deserialize<'a>>(
    field: Option<&'a str>,
) -> Result<Option<T>, PayloadError> {
    read_with(field, serde_json::from_str).map_err(PayloadError::Json)
}

/// Payload failures. Error sources can contain private application data.
#[derive(Debug)]
#[non_exhaustive]
pub enum PayloadError {
    /// A typed converter produced no bytes.
    EmptyEncoding,
    /// Default serialization or deserialization failed.
    Json(serde_json::Error),
    /// Application conversion failed.
    Converter(Arc<dyn Error + Send + Sync>),
    /// Invalid options or missing store.
    InvalidOptions,
    /// A payload exceeded its configured limit.
    TooLarge {
        /// UTF-8 or downloaded byte count.
        size: usize,
        /// Maximum allowed bytes.
        maximum: usize,
    },
    /// A reserved reference needs a configured resolver.
    Unsupported,
    /// Malformed, disallowed or missing reference.
    InvalidReference,
    /// Resolved bytes do not match the descriptor.
    Integrity,
    /// The resolved bytes cannot be represented by a protobuf string.
    InvalidUtf8,
    /// Unclassified, potentially transient storage error.
    Store(Arc<dyn Error + Send + Sync>),
    /// A store reported an unrecoverable error.
    PermanentStore(Arc<dyn Error + Send + Sync>),
    /// The store cancelled the operation.
    Cancelled(Arc<dyn Error + Send + Sync>),
    /// A previous writer panicked while updating the local store.
    StorePoisoned,
}

impl fmt::Display for PayloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyEncoding => f.write_str("data converter returned an empty payload"),
            Self::Json(_) => f.write_str("invalid JSON payload"),
            Self::Converter(_) => f.write_str("payload conversion failed"),
            Self::InvalidOptions => f.write_str("invalid large payload options"),
            Self::TooLarge { size, maximum } => write!(
                f,
                "Payload size {size} bytes exceeds the maximum allowed size of {maximum} bytes."
            ),
            Self::Unsupported => {
                f.write_str("large payload reference requires a configured resolver")
            }
            Self::InvalidReference => f.write_str("invalid large payload reference"),
            Self::Integrity => f.write_str("large payload integrity check failed"),
            Self::InvalidUtf8 => f.write_str("large payload contains invalid UTF-8"),
            Self::Store(error)
                if error.is::<crate::payload_transport::PublicationFailure>()
                    || error.is::<crate::payload_transport::RequestFailure>() =>
            {
                fmt::Display::fmt(error, f)
            }
            Self::Store(_) | Self::PermanentStore(_) => f.write_str("payload storage failed"),
            Self::Cancelled(_) => f.write_str("payload operation cancelled"),
            Self::StorePoisoned => f.write_str("memory payload store unavailable"),
        }
    }
}

impl Error for PayloadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            Self::Converter(error)
            | Self::Store(error)
            | Self::PermanentStore(error)
            | Self::Cancelled(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl PayloadError {
    /// Whether the same payload and storage configuration would fail again.
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Self::TooLarge { .. }
                | Self::InvalidReference
                | Self::Integrity
                | Self::InvalidUtf8
                | Self::PermanentStore(_)
        )
    }

    /// Build compact wire details only for permanent storage failures.
    /// Supply a public message without tokens, credentials or payload contents.
    pub fn failure_details(&self, public_message: &str) -> Option<wire::TaskFailureDetails> {
        self.is_permanent().then(|| wire::TaskFailureDetails {
            error_type: "LargePayloadPermanentFailure".into(),
            error_message: public_message[..public_message.floor_char_boundary(1024)].to_owned(),
            is_non_retriable: true,
            ..Default::default()
        })
    }
}

/// Reference representation and threshold policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StorageFormat {
    /// Go descriptor around an opaque location. Store above the threshold.
    #[default]
    Reference,
    /// Validated store tokens above the threshold.
    Native,
    /// Validated store tokens at or above the threshold.
    InclusiveNative,
    /// Python token policy. Only externalized data must satisfy the maximum.
    Python,
}

/// Local policy checks shared by synchronous and asynchronous stores.
pub trait PayloadPolicy: Send + Sync {
    /// Return a stable wire policy for this store.
    fn format(&self) -> StorageFormat {
        StorageFormat::Reference
    }

    /// Return the default threshold and per-payload maximum in bytes.
    fn defaults(&self) -> (usize, usize) {
        match self.format() {
            StorageFormat::Python | StorageFormat::InclusiveNative => {
                (256 * 1024, 10 * 1024 * 1024)
            }
            StorageFormat::Reference | StorageFormat::Native => (64 * 1024, DEFAULT_MAX),
        }
    }

    /// Check normalized limits locally.
    ///
    /// # Errors
    /// Reject settings unsupported by this store.
    fn validate_limits(&self, _threshold: usize, _maximum: usize) -> Result<(), PayloadError> {
        Ok(())
    }

    /// Recognize a native token family without performing I/O.
    fn recognizes(&self, _token: &str) -> bool {
        false
    }

    /// Validate a recognized token's syntax and permitted destination locally.
    ///
    /// # Errors
    /// Reject untrusted tokens before preservation or resolution.
    fn validate_token(&self, _token: &str) -> Result<(), PayloadError> {
        Err(PayloadError::InvalidReference)
    }
}

/// Store opaque bytes. Implementations must enforce their own authorization.
pub trait PayloadStore: PayloadPolicy {
    /// Store a payload and return its location or native token.
    ///
    /// # Errors
    /// Report the underlying store failure or cancellation.
    fn upload(&self, data: &[u8], instance: Option<&str>) -> Result<String, PayloadError>;

    /// Validate the scheme, account and path before I/O. Bound reads and decompression by limit.
    ///
    /// # Errors
    /// Reject unauthorized destinations, missing data and oversized results.
    fn download(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError>;
}

/// Asynchronous storage with the same validation and size requirements as PayloadStore.
pub trait AsyncPayloadStore: PayloadPolicy {
    /// Store bytes and return a location or native token.
    ///
    /// # Errors
    /// Report the original store failure or cancellation.
    fn upload_async(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> impl Future<Output = Result<String, PayloadError>> + Send;

    /// Authorize the location before I/O and limit reads and decompression.
    ///
    /// # Errors
    /// Reject unauthorized destinations, missing data and oversized results.
    fn download_async(
        &self,
        location: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<u8>, PayloadError>> + Send;
}

fn check_size(size: usize, maximum: usize) -> Result<(), PayloadError> {
    if size > maximum {
        return Err(PayloadError::TooLarge { size, maximum });
    }
    Ok(())
}

pub(crate) fn sha256(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(64);
    for &byte in digest(&SHA256, data).as_ref() {
        text.push(HEX[usize::from(byte >> 4)] as char);
        text.push(HEX[usize::from(byte & 15)] as char);
    }
    text
}

/// Process-local, non-durable test store. Each distinct payload occupies memory until drop.
pub struct MemoryStore {
    maximum: usize,
    entries: RwLock<HashMap<String, Vec<u8>>>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new(DEFAULT_MAX)
    }
}

impl MemoryStore {
    /// Set the per-payload byte limit. Zero selects 64 MiB.
    pub fn new(maximum: usize) -> Self {
        Self {
            maximum: if maximum == 0 { DEFAULT_MAX } else { maximum },
            entries: RwLock::default(),
        }
    }
}

impl PayloadPolicy for MemoryStore {}

impl PayloadStore for MemoryStore {
    fn upload(&self, data: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        check_size(data.len(), self.maximum)?;
        let location = format!("memory://sha256/{}", sha256(data));
        let mut entries = self
            .entries
            .write()
            .map_err(|_| PayloadError::StorePoisoned)?;
        entries
            .entry(location.clone())
            .or_insert_with(|| data.to_vec());
        Ok(location)
    }

    fn download(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        let entries = self
            .entries
            .read()
            .map_err(|_| PayloadError::StorePoisoned)?;
        let data = entries
            .get(location)
            .ok_or(PayloadError::InvalidReference)?;
        check_size(data.len(), limit.min(self.maximum))?;
        Ok(data.clone())
    }
}

#[derive(Serialize, Deserialize)]
struct Reference {
    location: String,
    size: usize,
    sha256: String,
}

enum Target<'a> {
    Native(&'a str),
    Descriptor(Reference),
}

impl Target<'_> {
    fn location(&self) -> &str {
        match self {
            Self::Native(token) => token,
            Self::Descriptor(reference) => &reference.location,
        }
    }

    fn decode(&self, bytes: Vec<u8>, maximum: usize) -> Result<String, PayloadError> {
        check_size(bytes.len(), maximum)?;
        if let Self::Descriptor(reference) = self {
            let expected = reference.sha256.to_ascii_lowercase();
            if bytes.len() != reference.size
                || !bool::from(sha256(&bytes).as_bytes().ct_eq(expected.as_bytes()))
            {
                return Err(PayloadError::Integrity);
            }
        }
        String::from_utf8(bytes).map_err(|_| PayloadError::InvalidUtf8)
    }
}

/// A borrowed storage policy and its normalized per-payload limits.
pub struct PayloadCodec<'a, S: ?Sized> {
    store: Option<&'a S>,
    format: StorageFormat,
    threshold: usize,
    maximum: usize,
}

impl PayloadCodec<'static, MemoryStore> {
    /// Leave ordinary strings untouched and reject reserved references.
    pub fn disabled() -> Self {
        Self {
            store: None,
            format: StorageFormat::Reference,
            threshold: 0,
            maximum: 0,
        }
    }
}

impl<'a, S: PayloadPolicy + ?Sized> PayloadCodec<'a, S> {
    /// Select storage and limits. A zero limit selects the store default.
    ///
    /// # Errors
    /// Rejects absent storage, an invalid maximum and unsupported combinations.
    pub fn new(
        store: Option<&'a S>,
        threshold: usize,
        maximum: usize,
    ) -> Result<Self, PayloadError> {
        let store = store.ok_or(PayloadError::InvalidOptions)?;
        let format = store.format();
        let defaults = store.defaults();
        let threshold = if threshold == 0 {
            defaults.0
        } else {
            threshold
        };
        let maximum = if maximum == 0 { defaults.1 } else { maximum };
        if maximum == 0 || (format != StorageFormat::Python && threshold > maximum) {
            return Err(PayloadError::InvalidOptions);
        }
        store.validate_limits(threshold, maximum)?;
        Ok(Self {
            store: Some(store),
            format,
            threshold,
            maximum,
        })
    }

    /// Effective threshold and maximum size in bytes.
    pub fn limits(&self) -> (usize, usize) {
        (self.threshold, self.maximum)
    }

    fn target<'b>(&self, value: &'b str) -> Result<Option<Target<'b>>, PayloadError> {
        if let Some(encoded) = value.strip_prefix(REFERENCE) {
            self.store.ok_or(PayloadError::Unsupported)?;
            if value.len() > MAX_TOKEN_BYTES {
                return Err(PayloadError::InvalidReference);
            }
            let bytes = URL_SAFE_NO_PAD
                .decode(encoded)
                .map_err(|_| PayloadError::InvalidReference)?;
            let reference: Reference =
                serde_json::from_slice(&bytes).map_err(|_| PayloadError::InvalidReference)?;
            if reference.location.trim().is_empty()
                || reference.size > self.maximum
                || reference.sha256.len() != 64
                || !reference.sha256.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(PayloadError::InvalidReference);
            }
            return Ok(Some(Target::Descriptor(reference)));
        }
        if let Some(store) = self.store
            && self.format != StorageFormat::Reference
            && store.recognizes(value)
        {
            if value.len() > MAX_TOKEN_BYTES || value.trim().is_empty() {
                return Err(PayloadError::InvalidReference);
            }
            store.validate_token(value)?;
            return Ok(Some(Target::Native(value)));
        }
        if value.starts_with("blob:v1:") || value.starts_with("blob:v2:") {
            return Err(PayloadError::Unsupported);
        }
        Ok(None)
    }

    fn replacement(&self, data: &[u8], location: String) -> Result<String, PayloadError> {
        if location.len() > MAX_TOKEN_BYTES || location.trim().is_empty() {
            return Err(PayloadError::InvalidReference);
        }
        if self.format != StorageFormat::Reference {
            if !matches!(self.target(&location)?, Some(Target::Native(_))) {
                return Err(PayloadError::InvalidReference);
            }
            return Ok(location);
        }
        let json = encode_json(&Reference {
            location,
            size: data.len(),
            sha256: sha256(data),
        })?;
        let token = format!("{REFERENCE}{}", URL_SAFE_NO_PAD.encode(json));
        if token.len() > MAX_TOKEN_BYTES {
            return Err(PayloadError::InvalidReference);
        }
        Ok(token)
    }

    fn fields<'m>(&self, message: &'m mut impl PayloadFields) -> Vec<&'m mut String> {
        let mut fields = Vec::new();
        if self.format == StorageFormat::Python {
            message.python_fields(&mut fields);
        } else {
            message.payload_fields(&mut fields);
        }
        fields
    }

    // Exclusive field borrows prevent an upload from changing later inputs during preflight.
    fn plan<'m>(
        &self,
        message: &'m mut impl PayloadFields,
        any_size: bool,
    ) -> Result<Vec<&'m mut String>, PayloadError> {
        let mut uploads = Vec::new();
        for field in self.fields(message) {
            if self.target(field)?.is_some() || self.store.is_none() {
                continue;
            }
            let size = field.len();
            let eligible = any_size
                || size > self.threshold
                || (size == self.threshold && self.format == StorageFormat::InclusiveNative);
            if eligible || self.format != StorageFormat::Python {
                check_size(size, self.maximum)?;
            }
            if eligible {
                uploads.push(field);
            }
        }
        Ok(uploads)
    }

    /// Hydrate through a separate resolver. Authorize each supplied location before reading.
    ///
    /// # Errors
    /// Returns the first invalid reference, resolver error, size, integrity or UTF-8 failure.
    pub fn hydrate_with(
        &self,
        message: &mut impl PayloadFields,
        mut resolve: impl FnMut(&str, usize) -> Result<Vec<u8>, PayloadError>,
    ) -> Result<(), PayloadError> {
        for field in self.fields(message) {
            if let Some(target) = self.target(field)? {
                let bytes = resolve(target.location(), self.maximum)?;
                *field = target.decode(bytes, self.maximum)?;
            }
        }
        Ok(())
    }
}

impl<S: PayloadStore + ?Sized> PayloadCodec<'_, S> {
    /// Check all fields before uploading. Keep successful replacements on later store errors.
    ///
    /// # Errors
    /// Returns the first size, reference or store failure.
    pub fn externalize(
        &self,
        message: &mut impl PayloadFields,
        instance: Option<&str>,
    ) -> Result<(), PayloadError> {
        self.upload_fields(message, instance, false)
    }

    /// Ignore the threshold when a message cannot fit inline. The maximum still applies.
    ///
    /// # Errors
    /// Returns the first size, reference or store failure.
    pub fn externalize_any_size(
        &self,
        message: &mut impl PayloadFields,
        instance: Option<&str>,
    ) -> Result<(), PayloadError> {
        self.upload_fields(message, instance, true)
    }

    fn upload_fields(
        &self,
        message: &mut impl PayloadFields,
        instance: Option<&str>,
        any_size: bool,
    ) -> Result<(), PayloadError> {
        for field in self.plan(message, any_size)? {
            let store = self.store.ok_or(PayloadError::Unsupported)?;
            let location = store.upload(field.as_bytes(), instance)?;
            *field = self.replacement(field.as_bytes(), location)?;
        }
        Ok(())
    }

    /// Restore referenced payloads using the configured store.
    ///
    /// # Errors
    /// Returns reference, size, integrity, UTF-8 and storage errors.
    pub fn hydrate(&self, message: &mut impl PayloadFields) -> Result<(), PayloadError> {
        self.hydrate_with(message, |location, limit| {
            self.store
                .ok_or(PayloadError::Unsupported)?
                .download(location, limit)
        })
    }
}

impl<S: AsyncPayloadStore> PayloadCodec<'_, S> {
    /// Preflight all fields and await each upload in order.
    ///
    /// # Errors
    /// Propagates validation, upload and cancellation errors without rolling back prior successes.
    pub async fn externalize_async(
        &self,
        message: &mut impl PayloadFields,
        instance: Option<&str>,
    ) -> Result<(), PayloadError> {
        for field in self.plan(message, false)? {
            let store = self.store.ok_or(PayloadError::Unsupported)?;
            let location = store.upload_async(field.as_bytes(), instance).await?;
            *field = self.replacement(field.as_bytes(), location)?;
        }
        Ok(())
    }

    /// Resolve each reference in order and validate the downloaded bytes before replacement.
    ///
    /// # Errors
    /// Returns the first reference, size, integrity, UTF-8, storage or cancellation error.
    pub async fn hydrate_async(
        &self,
        message: &mut impl PayloadFields,
    ) -> Result<(), PayloadError> {
        self.hydrate_until_error(message)
            .await
            .map_err(|(_, error)| error)
    }

    /// Return the position of the failed field with its error. The fields before it are loaded.
    pub(crate) async fn hydrate_until_error(
        &self,
        message: &mut impl PayloadFields,
    ) -> Result<(), (usize, PayloadError)> {
        for (position, field) in self.fields(message).into_iter().enumerate() {
            self.load(field).await.map_err(|error| (position, error))?;
        }
        Ok(())
    }

    async fn load(&self, field: &mut String) -> Result<(), PayloadError> {
        if let Some(target) = self.target(field)? {
            let store = self.store.ok_or(PayloadError::Unsupported)?;
            let bytes = store
                .download_async(target.location(), self.maximum)
                .await?;
            *field = target.decode(bytes, self.maximum)?;
        }
        Ok(())
    }
}

/// Present application payload fields in a wire message. Leave control fields untouched.
pub trait PayloadFields {
    /// Append distinct fields in Go transformation order.
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>);

    /// Append fields in protobuf order for Python uploads.
    fn python_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        self.payload_fields(out);
    }
}

impl PayloadFields for Option<String> {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        out.extend(self.iter_mut());
    }
}

macro_rules! string_fields {
    ($($message:ident => $($field:ident),+;)+) => {
        $(
            impl PayloadFields for wire::$message {
                fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
                    $(self.$field.payload_fields(out);)+
                }
            }
        )+
    };
}

string_fields! {
    CreateInstanceRequest => input;
    RaiseEventRequest => input;
    TerminateRequest => output;
    SignalEntityRequest => input;
    ActivityRequest => input;
    ActivityResponse => result;
    OrchestrationState => input, output, custom_status;
    EntityMetadata => serialized_state;
    OperationRequest => input;
}

macro_rules! nested_fields {
    ($($message:ident => $($field:ident),+;)+) => {
        $(
            impl PayloadFields for wire::$message {
                fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
                    $(
                        for item in self.$field.iter_mut() {
                            item.payload_fields(out);
                        }
                    )+
                }
            }
        )+
    };
}

nested_fields! {
    GetInstanceResponse => orchestration_state;
    QueryInstancesResponse => orchestration_state;
    GetEntityResponse => entity;
    QueryEntitiesResponse => entities;
    OrchestratorRequest => past_events, new_events;
    RewindOrchestrationAction => new_history;
}

impl PayloadFields for wire::HistoryEvent {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        let Some(kind) = &mut self.event_type else {
            return;
        };
        let field = match kind {
            Event::ExecutionStarted(event) => &mut event.input,
            Event::ExecutionCompleted(event) => &mut event.result,
            Event::ExecutionTerminated(event) => &mut event.input,
            Event::TaskScheduled(event) => &mut event.input,
            Event::TaskCompleted(event) => &mut event.result,
            Event::SubOrchestrationInstanceCreated(event) => &mut event.input,
            Event::SubOrchestrationInstanceCompleted(event) => &mut event.result,
            Event::EventSent(event) => &mut event.input,
            Event::EventRaised(event) => &mut event.input,
            Event::GenericEvent(event) => &mut event.data,
            Event::ContinueAsNew(event) => &mut event.input,
            Event::ExecutionSuspended(event) => &mut event.input,
            Event::ExecutionResumed(event) => &mut event.input,
            Event::ExecutionRewound(event) => &mut event.input,
            Event::EntityOperationSignaled(event) => &mut event.input,
            Event::EntityOperationCalled(event) => &mut event.input,
            Event::EntityOperationCompleted(event) => &mut event.output,
            Event::HistoryState(event) => {
                if let Some(state) = &mut event.orchestration_state {
                    state.payload_fields(out);
                }
                return;
            }
            _ => return,
        };
        field.payload_fields(out);
    }
}

impl PayloadFields for wire::OrchestratorAction {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        let Some(action) = &mut self.orchestrator_action_type else {
            return;
        };
        match action {
            Action::ScheduleTask(task) => task.input.payload_fields(out),
            Action::CreateSubOrchestration(child) => child.input.payload_fields(out),
            Action::SendEvent(event) => event.data.payload_fields(out),
            Action::CompleteOrchestration(done) => {
                done.result.payload_fields(out);
                for event in &mut done.carryover_events {
                    event.payload_fields(out);
                }
            }
            Action::TerminateOrchestration(end) => end.reason.payload_fields(out),
            Action::SendEntityMessage(message) => match &mut message.entity_message_type {
                Some(EntityMessage::EntityOperationCalled(call)) => call.input.payload_fields(out),
                Some(EntityMessage::EntityOperationSignaled(signal)) => {
                    signal.input.payload_fields(out)
                }
                _ => {}
            },
            Action::RewindOrchestration(rewind) => rewind.payload_fields(out),
            Action::CreateTimer(_) => {}
        }
    }
}

impl PayloadFields for wire::OrchestratorResponse {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        self.custom_status.payload_fields(out);
        for action in &mut self.actions {
            action.payload_fields(out);
        }
    }

    fn python_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        for action in &mut self.actions {
            action.payload_fields(out);
        }
        self.custom_status.payload_fields(out);
    }
}

impl PayloadFields for wire::EntityBatchRequest {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        self.entity_state.payload_fields(out);
        for operation in &mut self.operations {
            operation.payload_fields(out);
        }
    }
}

fn entity_outputs<'a>(
    results: &'a mut [wire::OperationResult],
    actions: &'a mut [wire::OperationAction],
    out: &mut Vec<&'a mut String>,
) {
    for result in results {
        if let Some(ResultType::Success(success)) = &mut result.result_type {
            success.result.payload_fields(out);
        }
    }
    for action in actions {
        match &mut action.operation_action_type {
            Some(Op::SendSignal(signal)) => signal.input.payload_fields(out),
            Some(Op::StartNewOrchestration(start)) => start.input.payload_fields(out),
            None => {}
        }
    }
}

impl PayloadFields for wire::EntityBatchResult {
    fn payload_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        self.entity_state.payload_fields(out);
        entity_outputs(&mut self.results, &mut self.actions, out);
    }

    fn python_fields<'a>(&'a mut self, out: &mut Vec<&'a mut String>) {
        entity_outputs(&mut self.results, &mut self.actions, out);
        self.entity_state.payload_fields(out);
    }
}
