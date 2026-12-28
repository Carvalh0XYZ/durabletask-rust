//! Python orchestration delivery and typed reads for shared entity state.
//!
//! The entity context owns the checkpoint. Decoders see the latest serialized
//! value, including pending writes, and never replace it just by reading it.

use crate::entity_dispatch::EntityContext;
use anyhow::{Context as _, Result};
use serde::{Deserialize, de::DeserializeOwned};
use std::str::FromStr;

/// A type-directed decoder for an entity's original serialized state.
///
/// An implementation can select a codec or apply a schema migration before
/// reconstructing the requested type. Only an explicit state write persists it.
pub trait EntityStateDecoder {
    /// Read a present payload as the caller's requested type.
    ///
    /// # Errors
    /// Return an error if the payload cannot be reconstructed as `T`.
    fn decode<T: DeserializeOwned>(&self, raw: &str) -> Result<T>;
}

impl EntityContext<'_> {
    /// Decode the latest state or return the supplied default for absent state.
    ///
    /// # Errors
    /// Propagates [Self::state] errors, including a present JSON null when the
    /// requested type cannot represent it.
    pub fn state_or<T: DeserializeOwned>(&self, default: T) -> Result<T> {
        Ok(self.state()?.unwrap_or(default))
    }

    /// Pass the unmodified state and target type directly to a custom decoder.
    /// Missing or deleted state skips the decoder.
    ///
    /// # Errors
    /// Propagates the decoder error with context for the failed read.
    pub fn state_with<T: DeserializeOwned>(
        &self,
        decoder: &impl EntityStateDecoder,
    ) -> Result<Option<T>> {
        self.checked_state()?
            .map(|raw| decoder.decode::<T>(raw))
            .transpose()
            .context("failed to decode entity state")
    }

    /// Read a native JSON value or parse a string using the target's [FromStr].
    ///
    /// Use this opt-in conversion for scalar states such as a counter stored
    /// as either `5` or `"5"`. Other reads retain strict JSON semantics.
    ///
    /// # Errors
    /// Returns an error for malformed JSON, incompatible values or a rejected
    /// string. Missing or deleted state returns `None`.
    pub fn parsed_state<T>(&self) -> Result<Option<T>>
    where
        T: DeserializeOwned + FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Stored<T> {
            Native(T),
            Text(String),
        }

        match self.state::<Stored<T>>()? {
            None => Ok(None),
            Some(Stored::Native(value)) => Ok(Some(value)),
            Some(Stored::Text(text)) => text
                .parse::<T>()
                .map(Some)
                .context("failed to parse entity state"),
        }
    }
}

impl crate::Client {
    /// Replay and settle one inline orchestration from a Python-compatible stream.
    ///
    /// Pass the received work item unchanged. The generator close hook runs after
    /// replay. Use `|| Ok(())` for workflows without a generator. Return callback
    /// exceptions as [crate::dispatch_recovery::Exception] to retain their identity.
    /// The reset hook must stop the owning stream on an uncertain acknowledgement.
    /// Await this call through settlement before taking another delivery.
    ///
    /// # Errors
    /// Returns [crate::dispatch_recovery::dispatch] errors after recovery. Ordinary
    /// RPC errors go to the diagnostic callback and trigger stream reset.
    pub async fn dispatch_python_orchestration(
        &mut self,
        item: crate::wire::WorkItem,
        workflow: &impl crate::Workflow,
        close: impl FnOnce() -> Result<()>,
        reset: impl FnOnce() -> Result<()>,
        log: impl FnMut(&str, &anyhow::Error),
    ) -> Result<()> {
        use crate::dispatch_recovery::{dispatch, replay};
        dispatch(
            self,
            item,
            |request, log| replay(workflow, request, close, log).map(Some),
            reset,
            log,
        )
        .await
    }
}
