//! Keep the opening attempt's affinity scope through the terminal frame.
use super::affinity::Attempt;
use std::{
    future::Future,
    pin::{Pin, pin},
    task::{Context, Poll, ready},
};
use tonic::{
    Response, Status, Streaming,
    codegen::tokio_stream::{Stream, StreamExt},
    metadata::MetadataMap,
};

/// A scheduler stream that applies route updates as the caller consumes it.
pub struct ManagedStream<T> {
    inner: Option<Streaming<T>>,
    attempt: Option<Attempt>,
    trailers: Option<MetadataMap>,
}

impl<T> std::fmt::Debug for ManagedStream<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedStream").finish_non_exhaustive()
    }
}

impl<T> ManagedStream<T> {
    pub(super) fn new(response: Response<Streaming<T>>) -> Self {
        let (_, stream, mut extensions) = response.into_parts();
        Self {
            inner: Some(stream),
            attempt: extensions.remove(),
            trailers: None,
        }
    }

    /// Receive one message, or None when the stream ends.
    ///
    /// # Errors
    /// Returns a transport or scheduler error once, with its original metadata.
    pub async fn message(&mut self) -> Result<Option<T>, Status> {
        self.next().await.transpose()
    }

    /// Consume any remaining messages and return the terminal metadata once.
    ///
    /// # Errors
    /// Returns the terminal status if the stream fails while draining.
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, Status> {
        while self.message().await?.is_some() {}
        Ok(self.trailers.take())
    }
}

impl<T> Stream for ManagedStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(stream) = &mut this.inner else {
            return Poll::Ready(None);
        };
        let end = match ready!(Pin::new(&mut *stream).poll_next(cx)) {
            Some(Ok(message)) => return Poll::Ready(Some(Ok(message))),
            Some(Err(status)) => Err(status),
            // Tonic caches successful trailers at EOF. Do not ask for them
            // earlier, since trailers() drains any unread messages.
            None => ready!(pin!(stream.trailers()).poll(cx)),
        };
        this.inner = None;
        if let Some(attempt) = this.attempt.take() {
            match &end {
                Ok(Some(metadata)) => attempt.observe(metadata),
                Err(status) => attempt.observe(status.metadata()),
                Ok(None) => {}
            }
        }
        match end {
            Ok(metadata) => {
                this.trailers = metadata;
                Poll::Ready(None)
            }
            Err(status) => Poll::Ready(Some(Err(status))),
        }
    }
}

impl crate::streamed_history::HistoryStream for ManagedStream<crate::wire::HistoryChunk> {
    async fn next_chunk(&mut self) -> Result<Option<crate::wire::HistoryChunk>, Status> {
        self.message().await
    }
}
