// Microsoft durabletask-go/api/entity.go and durabletask-python/entities/entity_instance_id.py.
use crate::{
    Client, failure_details::InvalidArgument, payload::Payload, scheduled_models::ScheduleTime,
    wire::*,
};
use anyhow::{Context as _, Result, anyhow, ensure};
use prost_types::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, str::FromStr, time::SystemTime};
use uuid::Uuid;

/// An entity name and a case-sensitive key.
#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EntityId {
    name: String,
    key: String,
}

/// Normalize entity names using invariant casing.
pub fn lower_invariant(name: &str) -> String {
    // Match .NET invariant casing, including LATIN CAPITAL I WITH DOT.
    name.chars()
        .map(|c| {
            if c == 'İ' {
                c
            } else {
                c.to_lowercase().next().unwrap_or(c)
            }
        })
        .collect()
}

impl EntityId {
    /// Construct a Go-compatible ID, preserving separators in the key.
    ///
    /// # Errors
    /// Rejects empty names and names containing an at sign.
    pub fn new(name: &str, key: &str) -> Result<Self> {
        ensure!(
            !name.is_empty() && !name.contains('@'),
            "invalid entity name"
        );
        Ok(Self {
            name: lower_invariant(name),
            key: key.into(),
        })
    }
    /// Construct a Python-compatible entity ID.
    ///
    /// # Errors
    /// Rejects empty components and embedded at signs.
    pub fn python(name: &str, key: &str) -> Result<Self> {
        ensure!(
            !key.is_empty() && !key.contains('@'),
            "invalid Python entity key"
        );
        ensure!(
            !name.is_empty() && !name.contains('@'),
            "invalid entity name"
        );
        Ok(Self {
            name: name.to_lowercase(),
            key: key.into(),
        })
    }
    /// Parse a Python-compatible compact ID.
    ///
    /// # Errors
    /// Rejects malformed IDs and invalid names or keys.
    pub fn parse_python(s: &str) -> Result<Self> {
        let (name, key) = split(s)?;
        Self::python(name, key)
    }
    /// Normalized entity name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Original entity key.
    pub fn key(&self) -> &str {
        &self.key
    }
}

fn split(s: &str) -> Result<(&str, &str)> {
    s.strip_prefix('@')
        .and_then(|v| v.split_once('@'))
        .context("invalid entity identifier")
}
impl FromStr for EntityId {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        let (name, key) = split(s)?;
        Self::new(name, key)
    }
}
impl TryFrom<String> for EntityId {
    type Error = anyhow::Error;
    fn try_from(s: String) -> Result<Self> {
        s.parse()
    }
}
impl fmt::Display for EntityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "@{}@{}", self.name, self.key)
    }
}
impl From<EntityId> for String {
    fn from(id: EntityId) -> String {
        id.to_string()
    }
}

/// State visibility in an entity response.
#[derive(Debug, PartialEq)]
pub enum EntityState {
    /// The query omitted state.
    Excluded,
    /// The query requested state but no value was present.
    Absent,
    /// The entity has a JSON state value.
    Value(Value),
}

impl EntityMetadata {
    /// Decode state while distinguishing omitted and absent state.
    ///
    /// # Errors
    /// Returns a JSON error for an invalid payload.
    pub fn read_state(&self, included: bool) -> Result<EntityState> {
        if !included {
            return Ok(EntityState::Excluded);
        }
        Ok(match &self.serialized_state {
            Some(raw) => EntityState::Value(serde_json::from_str(raw)?),
            None => EntityState::Absent,
        })
    }
}

/// Options for one immediate or scheduled entity signal.
///
/// Default options generate a fresh request ID and omit input, delivery time
/// and trace context. Use an explicit request ID when the caller owns it.
///
/// # Examples
///
/// ```no_run
/// # use durabletask::{Client, EntityId, SignalEntityOptions};
/// # async fn example(client: &mut Client) -> anyhow::Result<()> {
/// let id = EntityId::new("counter", "key")?;
/// let options = SignalEntityOptions {
///     scheduled_time: Some("2030-01-01T12:00:00Z".parse()?),
///     ..Default::default()
/// }
/// .with_input(Some(5))?;
/// client.signal_entity_with_options(&id, "add", options).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SignalEntityOptions {
    /// A nonempty caller-supplied ID. Omit it to generate a UUID v4 per request.
    pub request_id: Option<String>,
    /// Serialized input passed through verbatim, including an empty string.
    /// Use [Self::with_input] to encode a typed value.
    pub input: Option<String>,
    /// Deliver at this instant. A time without an offset is interpreted as UTC.
    /// Parsing a [ScheduleTime] string retains microsecond precision.
    pub scheduled_time: Option<ScheduleTime>,
    /// Explicit trace context to forward with this signal.
    pub parent_trace_context: Option<TraceContext>,
}

impl SignalEntityOptions {
    /// Encode input with the SDK JSON converter. `None` clears any previous
    /// input and `Some(Value::Null)` sends a present JSON null.
    ///
    /// # Errors
    /// Returns the converter error if the value cannot be serialized.
    pub fn with_input<T: Serialize>(mut self, input: Option<T>) -> Result<Self> {
        Payload::from(input).write_json(&mut self.input)?;
        Ok(self)
    }

    /// Build a signal with the current request time and optional delivery time.
    ///
    /// # Errors
    /// Returns [InvalidArgument] for an empty operation or explicit request ID,
    /// a leap second or an instant outside the protobuf UTC year range 1–9999.
    pub fn into_request(self, id: &EntityId, operation: &str) -> Result<SignalEntityRequest> {
        if operation.is_empty() || self.request_id.as_deref() == Some("") {
            return Err(InvalidArgument::from(anyhow!("operation and request ID required")).into());
        }
        let scheduled_time = self
            .scheduled_time
            .map(signal_timestamp)
            .transpose()
            .map_err(InvalidArgument::from)?;
        Ok(SignalEntityRequest {
            instance_id: id.to_string(),
            name: operation.into(),
            request_id: self
                .request_id
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
            input: self.input,
            scheduled_time,
            parent_trace_context: self.parent_trace_context,
            request_time: Some(SystemTime::now().into()),
        })
    }
}

// durabletask-python/internal/client_helpers.py treats naive datetimes as UTC.
// Validate the converted instant since an offset can cross a year boundary.
pub(crate) fn signal_timestamp(time: ScheduleTime) -> Result<Timestamp> {
    let utc = match time {
        ScheduleTime::Naive(time) => time.and_utc(),
        ScheduleTime::Aware(time) => time.to_utc(),
    };
    let seconds = utc.timestamp();
    let nanos = i32::try_from(utc.timestamp_subsec_nanos())?;
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&seconds) && nanos < 1_000_000_000,
        "invalid entity signal time"
    );
    Ok(Timestamp { seconds, nanos })
}

impl Client {
    /// Send an immediate operation with a caller-supplied request ID.
    ///
    /// # Errors
    /// Rejects empty operation and request IDs and propagates scheduler errors.
    pub async fn signal_entity(
        &mut self,
        id: &EntityId,
        operation: &str,
        request_id: &str,
        input: Option<Value>,
    ) -> Result<()> {
        // Preserve the original serde_json representation for existing callers.
        let options = SignalEntityOptions {
            request_id: Some(request_id.into()),
            input: input.map(|value| value.to_string()),
            ..Default::default()
        };
        self.signal_entity_with_options(id, operation, options)
            .await
    }

    /// Enqueue an entity operation for immediate or scheduled delivery.
    ///
    /// Success confirms scheduler acceptance. Execution can occur later.
    /// The client does not retry an ambiguous acknowledgement.
    ///
    /// # Errors
    /// Propagates [SignalEntityOptions::into_request] validation errors,
    /// authentication failures and scheduler RPC errors.
    pub async fn signal_entity_with_options(
        &mut self,
        id: &EntityId,
        operation: &str,
        options: SignalEntityOptions,
    ) -> Result<()> {
        let body = options.into_request(id, operation)?;
        let req = self.request(body).await?;
        let result = self.rpc.signal_entity(req).await;
        self.finish("/TaskHubSidecarService/SignalEntity", result)?;
        Ok(())
    }

    /// Read an entity with optional state. Missing entities return None.
    ///
    /// # Errors
    /// Returns authentication, service and malformed response errors.
    pub async fn get_entity(
        &mut self,
        id: &EntityId,
        include_state: bool,
    ) -> Result<Option<EntityMetadata>> {
        let req = self
            .request(GetEntityRequest {
                instance_id: id.to_string(),
                include_state,
            })
            .await?;
        let result = self.rpc.get_entity(req).await;
        let res = self.finish("/TaskHubSidecarService/GetEntity", result)?;
        if !res.exists {
            return Ok(None);
        }
        Ok(Some(res.entity.context("missing entity metadata")?))
    }
}
