// Bounded client reads adapted from durabletask-go/api/history.go.
use crate::{
    Client,
    wire::{HistoryChunk, HistoryEvent, StreamInstanceHistoryRequest, history_event::EventType},
};
use prost::Message;

/// History query and execution selection errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryError {
    /// The instance ID or a configured limit is invalid.
    InvalidArgument,
    /// The snapshot would exceed a configured limit.
    LimitExceeded,
    /// Execution identity is missing or inconsistent.
    ExecutionMismatch,
}

impl std::fmt::Display for HistoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidArgument => "invalid history query",
            Self::LimitExceeded => "history exceeds configured limits",
            Self::ExecutionMismatch => "history does not match the requested execution",
        })
    }
}
impl std::error::Error for HistoryError {}

/// A complete history in service order.
#[derive(Default, Debug, Clone, PartialEq)]
pub struct HistorySnapshot {
    /// The ID observed in execution start events.
    pub execution_id: Option<String>,
    /// Events across all chunks.
    pub events: Vec<HistoryEvent>,
}

#[derive(Debug, Default)]
struct Buffer {
    snapshot: HistorySnapshot,
    bytes: usize,
}

/// A bounded history request with an optional execution ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryQuery {
    execution_id: Option<String>,
    max_events: usize,
    max_bytes: usize,
}

impl HistoryQuery {
    /// Zero selects the default. Bytes count the encoded protobuf events.
    ///
    /// # Errors
    /// Returns [`HistoryError::InvalidArgument`] for negative limits or
    /// limits above one million events or one GiB.
    pub fn new(execution_id: &str, events: i64, bytes: i64) -> Result<Self, HistoryError> {
        if !(0..=1_000_000).contains(&events) || !(0..=1_073_741_824).contains(&bytes) {
            return Err(HistoryError::InvalidArgument);
        }
        Ok(Self {
            execution_id: (!execution_id.is_empty()).then(|| execution_id.into()),
            max_events: if events == 0 {
                100_000
            } else {
                events as usize
            },
            max_bytes: if bytes == 0 {
                64 * 1024 * 1024
            } else {
                bytes as usize
            },
        })
    }
    /// Maximum number of buffered events.
    pub fn max_events(&self) -> usize {
        self.max_events
    }
    /// Maximum total encoded event length.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }
    /// Build a client history request.
    ///
    /// # Errors
    /// Returns [`HistoryError::InvalidArgument`] for an empty instance ID.
    pub fn request(&self, id: &str) -> Result<StreamInstanceHistoryRequest, HistoryError> {
        if id.is_empty() {
            return Err(HistoryError::InvalidArgument);
        }
        Ok(StreamInstanceHistoryRequest {
            instance_id: id.into(),
            execution_id: self.execution_id.clone(),
            for_work_item_processing: false,
        })
    }
    /// Collect an existing sequence of chunks under these limits.
    ///
    /// # Errors
    /// Returns [`HistoryError::LimitExceeded`] when the snapshot is too large
    /// or [`HistoryError::ExecutionMismatch`] for missing or conflicting IDs.
    pub fn collect(
        &self,
        chunks: impl IntoIterator<Item = HistoryChunk>,
    ) -> Result<HistorySnapshot, HistoryError> {
        let mut buffer = Buffer::default();
        for chunk in chunks {
            self.extend(&mut buffer, chunk)?;
        }
        self.finish(buffer)
    }
    fn extend(&self, buffer: &mut Buffer, chunk: HistoryChunk) -> Result<(), HistoryError> {
        self.extend_sized(buffer, chunk, Message::encoded_len)
    }

    fn extend_sized(
        &self,
        buffer: &mut Buffer,
        chunk: HistoryChunk,
        size: impl Fn(&HistoryEvent) -> usize,
    ) -> Result<(), HistoryError> {
        for event in chunk.events {
            buffer.bytes = buffer.bytes.saturating_add(size(&event));
            let snapshot = &mut buffer.snapshot;
            if snapshot.events.len() >= self.max_events || buffer.bytes > self.max_bytes {
                return Err(HistoryError::LimitExceeded);
            }
            if let Some(EventType::ExecutionStarted(start)) = &event.event_type {
                let id = start
                    .orchestration_instance
                    .as_ref()
                    .and_then(|v| v.execution_id.as_deref())
                    .filter(|id| !id.is_empty())
                    .ok_or(HistoryError::ExecutionMismatch)?;
                if self
                    .execution_id
                    .as_deref()
                    .or(snapshot.execution_id.as_deref())
                    .is_some_and(|expected| expected != id)
                {
                    return Err(HistoryError::ExecutionMismatch);
                }
                snapshot.execution_id.get_or_insert_with(|| id.to_owned());
            }
            snapshot.events.push(event);
        }
        Ok(())
    }
    fn finish(&self, buffer: Buffer) -> Result<HistorySnapshot, HistoryError> {
        if self.execution_id.is_some() && buffer.snapshot.execution_id.is_none() {
            return Err(HistoryError::ExecutionMismatch);
        }
        Ok(buffer.snapshot)
    }

    /// Read raw history with the Go retained-content budget. This includes
    /// decoded event overhead, nested failure details and state metadata.
    ///
    /// # Errors
    /// A stream failure, identity mismatch or exceeded budget discards the snapshot.
    pub async fn read_retained_with<S: crate::streamed_history::HistoryStream>(
        &self,
        id: &str,
        open: impl AsyncFnOnce(StreamInstanceHistoryRequest) -> anyhow::Result<S>,
    ) -> anyhow::Result<HistorySnapshot> {
        let mut stream = open(self.request(id)?).await?;
        let mut buffer = Buffer::default();
        while let Some(chunk) = stream.next_chunk().await? {
            self.extend_sized(
                &mut buffer,
                chunk,
                crate::retained_history::approximate_event_size,
            )?;
        }
        Ok(self.finish(buffer)?)
    }
}

impl Client {
    /// Fetch a complete raw history using the Go retained-content budget.
    ///
    /// # Errors
    /// Propagates authentication, RPC and [HistoryQuery::read_retained_with] errors.
    pub async fn retained_history(
        &mut self,
        id: &str,
        query: &HistoryQuery,
    ) -> anyhow::Result<HistorySnapshot> {
        query
            .read_retained_with(id, async |body| {
                let request = self.request(body).await?;
                Ok(self
                    .rpc
                    .stream_instance_history(request)
                    .await?
                    .into_inner())
            })
            .await
    }

    /// Return a snapshot only after validating every chunk and the final stream status.
    ///
    /// # Errors
    /// Propagates [`HistoryError`] for invalid requests or history, as well as
    /// authentication, transport and service errors.
    pub async fn history(
        &mut self,
        id: &str,
        query: &HistoryQuery,
    ) -> anyhow::Result<HistorySnapshot> {
        let req = self.request(query.request(id)?).await?;
        let mut stream = self.rpc.stream_instance_history(req).await?.into_inner();
        let mut buffer = Buffer::default();
        while let Some(chunk) = stream.message().await? {
            query.extend(&mut buffer, chunk)?;
        }
        Ok(query.finish(buffer)?)
    }
}
