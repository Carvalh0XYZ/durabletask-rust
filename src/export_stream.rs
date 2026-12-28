//! Bounded Go history archive production and transactional delivery.
//! Adapted from Microsoft durabletask-go/exporthistory/activities.go. See licenses/go.txt.
use crate::{
    HistoryError, HistoryQuery,
    export_client::storage::{ExportUpload, GZIP_HEADER, Gzip, encode_event},
    export_models::ExportFormatKind as Kind,
    history_readers::HistoryReader,
    streamed_history::HistoryStream,
    wire::{HistoryChunk, HistoryEvent, history_event::EventType as Event},
};
use anyhow::{Context as _, Result};
use prost::Message;
use tokio::sync::{mpsc, oneshot};

/// Reply after each operation finishes. Discard staged bytes on disconnect before commit.
pub enum UploadPart {
    /// Stage these bytes in order, then acknowledge or report a storage error.
    Write(Vec<u8>, oneshot::Sender<Result<()>>),
    /// Publish the entire archive atomically, then report its final status.
    Commit(oneshot::Sender<Result<()>>),
}

/// Bridge an asynchronous storage actor to an SDK upload with one outstanding request.
pub struct ChannelUpload(mpsc::Sender<UploadPart>);
impl ChannelUpload {
    /// Create a private channel for one attempt. Drive the receiver concurrently.
    #[must_use]
    pub fn channel() -> (Self, mpsc::Receiver<UploadPart>) {
        let (tx, rx) = mpsc::channel(1);
        (Self(tx), rx)
    }
    async fn send(
        &self,
        part: impl FnOnce(oneshot::Sender<Result<()>>) -> UploadPart,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(part(tx))
            .await
            .map_err(|_| anyhow::anyhow!("archive receiver closed"))?;
        rx.await.context("archive acknowledgement missing")?
    }
}
impl ExportUpload for ChannelUpload {
    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.send(|ack| UploadPart::Write(bytes.to_vec(), ack))
            .await
    }
    async fn commit(self) -> Result<()> {
        self.send(UploadPart::Commit).await
    }
}

enum Frame {
    Data(Vec<u8>),
    Trailer([u8; 13]),
}
pub(crate) struct Pipe(mpsc::Sender<Frame>);
impl Pipe {
    pub(crate) async fn write(&self, bytes: &[u8]) -> Result<()> {
        self.0
            .reserve()
            .await
            .context("archive staging stopped")?
            .send(Frame::Data(bytes.to_vec()));
        Ok(())
    }
}

/// Stream ordered chunks into an unpublished upload. Only a clean Ok(None)
/// terminates the source. Supply the metadata instance and execution IDs for
/// a live read. An unpinned archive may be empty.
/// Dropping the future drops both sides without spawning background tasks.
///
/// # Errors
/// Propagates source, budget, identity, encoding, staging and publication failures.
pub async fn write_archive(
    next: impl AsyncFnMut() -> Result<Option<HistoryChunk>>,
    upload: impl ExportUpload,
    kind: Kind,
    limits: &HistoryQuery,
    pin: Option<(&str, &str)>,
) -> Result<usize> {
    drive(next, read_callback, upload, kind, limits, pin).await
}

async fn read_callback<N: AsyncFnMut() -> Result<Option<HistoryChunk>>>(
    mut next: N,
) -> Result<(N, Option<HistoryChunk>)> {
    let chunk = next().await?;
    Ok((next, chunk))
}

async fn read_stream<S: HistoryStream>(mut stream: S) -> Result<(S, Option<HistoryChunk>)> {
    let chunk = stream.next_chunk().await?;
    Ok((stream, chunk))
}

// Keep the live activity's Send guarantee independent of lending async callbacks.
pub(crate) fn write_stream(
    stream: impl HistoryStream,
    upload: impl ExportUpload,
    kind: Kind,
    limits: &HistoryQuery,
    pin: (&str, &str),
) -> impl Future<Output = Result<usize>> + Send {
    drive(stream, read_stream, upload, kind, limits, Some(pin))
}

// Each read owns the source until it returns the source and the next chunk together.
async fn drive<S, F: Future<Output = Result<(S, Option<HistoryChunk>)>>>(
    mut source: S,
    read: impl Fn(S) -> F,
    mut upload: impl ExportUpload,
    kind: Kind,
    limits: &HistoryQuery,
    pin: Option<(&str, &str)>,
) -> Result<usize> {
    let (tx, mut rx) = mpsc::channel(1);
    let produce = async move {
        let pipe = Pipe(tx);
        let mut current = String::new();
        let mut count = 0;
        let mut remaining = limits.max_bytes();
        let mut observed = false;
        let mut reader = HistoryReader::default();
        let mut gzip = Gzip::default();
        let mut record = Vec::new();
        match kind {
            Kind::Json => pipe.write(b"[").await?,
            Kind::JsonlGzip => pipe.write(&GZIP_HEADER).await?,
        }
        loop {
            let (returned, chunk) = read(source).await?;
            let Some(chunk) = chunk else { break };
            source = returned;
            for mut event in chunk.events {
                if count >= limits.max_events() {
                    return Err(HistoryError::LimitExceeded.into());
                }
                remaining = remaining
                    .checked_sub(event.encoded_len())
                    .ok_or(HistoryError::LimitExceeded)?;
                if let Some(Event::ExecutionStarted(start)) = &event.event_type {
                    let identity = start
                        .orchestration_instance
                        .as_ref()
                        .ok_or(HistoryError::ExecutionMismatch)?;
                    if let Some((instance_id, execution)) = pin {
                        if execution.is_empty()
                            || identity.execution_id.as_deref() != Some(execution)
                            || (!identity.instance_id.is_empty()
                                && identity.instance_id != instance_id)
                        {
                            return Err(HistoryError::ExecutionMismatch.into());
                        }
                        current = instance_id.to_owned();
                    } else {
                        current.clone_from(&identity.instance_id);
                    }
                    observed = true;
                }
                reader.resolve_parents(&mut event);
                record.clear();
                if kind == Kind::Json && count != 0 {
                    record.push(b',');
                }
                encode_event(&event, &current, &mut record)?;
                escape_html(&mut record)?;
                match kind {
                    Kind::Json => pipe.write(&record).await?,
                    Kind::JsonlGzip => {
                        record.push(b'\n');
                        gzip.stage(&pipe, &record).await?;
                    }
                }
                count += 1;
            }
        }
        if pin.is_some() && !observed {
            return Err(HistoryError::ExecutionMismatch.into());
        }
        match kind {
            Kind::Json => pipe.write(b"]").await?,
            Kind::JsonlGzip => pipe
                .0
                .reserve()
                .await
                .context("archive staging stopped")?
                .send(Frame::Trailer(gzip.trailer())),
        }
        Ok::<_, anyhow::Error>(count)
    };
    let drain = async {
        while let Some(frame) = rx.recv().await {
            match frame {
                Frame::Data(bytes) => upload.write(&bytes).await?,
                Frame::Trailer(bytes) => upload
                    .write(&bytes)
                    .await
                    .context("finish export compression")?,
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let (count, ()) = tokio::try_join!(biased;produce,drain)?;
    upload.commit().await?;
    Ok(count)
}

#[derive(Default)]
struct Buffer(Vec<u8>);
impl ExportUpload for &mut Buffer {
    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.0.extend_from_slice(bytes);
        Ok(())
    }
    async fn commit(self) -> Result<()> {
        Ok(())
    }
}

/// Collect an archive from nullable events supplied by a converter.
/// Use [write_archive] for delivery without retaining the full result.
///
/// # Errors
/// Rejects absent events and propagates encoding and budget failures.
pub async fn serialize_history(
    events: impl IntoIterator<Item = Option<HistoryEvent>>,
    kind: Kind,
    limits: &HistoryQuery,
) -> Result<Vec<u8>> {
    let mut events = events.into_iter();
    let mut buffer = Buffer::default();
    write_archive(
        async || {
            let Some(event) = events.next() else {
                return Ok(None);
            };
            let event = event.context("history event must not be nil")?;
            Ok(Some(HistoryChunk {
                events: vec![event],
            }))
        },
        &mut buffer,
        kind,
        limits,
        None,
    )
    .await?;
    Ok(buffer.0)
}

// Go's encoding/json escapes HTML and JavaScript separators even inside payload strings.
fn escape_html(record: &mut Vec<u8>) -> Result<()> {
    let text = std::str::from_utf8(record)?;
    let mut escaped = String::new();
    let mut start = 0;
    for (position, ch) in text.char_indices() {
        let replacement = match ch {
            '<' => r"\u003c",
            '>' => r"\u003e",
            '&' => r"\u0026",
            '\u{2028}' => r"\u2028",
            '\u{2029}' => r"\u2029",
            _ => continue,
        };
        escaped.push_str(&text[start..position]);
        escaped.push_str(replacement);
        start = position + ch.len_utf8();
    }
    if start != 0 {
        escaped.push_str(&text[start..]);
        *record = escaped.into_bytes();
    }
    Ok(())
}

// serde_json::Value sorts map keys. Preserve the declaration order of Go's start event.
pub(crate) struct StartDetail<'a>(pub(crate) &'a serde_json::Value);
impl serde::Serialize for StartDetail<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        for key in [
            "name",
            "version",
            "instanceId",
            "executionId",
            "serializedInput",
            "scheduledStartAt",
            "parent",
            "parentTraceContext",
            "orchestrationSpanId",
            "tags",
            "contextFields",
        ] {
            if let Some(value) = self.0.get(key) {
                map.serialize_entry(key, value)?;
            }
        }
        map.end()
    }
}
