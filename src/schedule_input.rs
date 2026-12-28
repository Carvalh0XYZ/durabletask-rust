//! Read serialized Go schedule input before applying a data converter.
//! Adapted from Microsoft durabletask-go/durabletaskscheduler/scheduled_tasks.go.
//!
//! Unlike the dashboard model, this view retains JSON quotes, escapes and
//! whitespace. An omitted or empty input has no value. The text `null` does.
//!
//! # Examples
//!
//! ```
//! # use durabletask::wire::EntityMetadata;
//! # fn main() -> anyhow::Result<()> {
//! let row = EntityMetadata {
//!     instance_id: "@schedule@daily".into(),
//!     serialized_state: Some(r#"{"ScheduleConfiguration":{"ScheduleId":"daily","OrchestrationInput":"123"}}"#.into()),
//!     ..Default::default()
//! };
//! let input = row.schedule_input()?.unwrap();
//! let number: u32 = input.decode_with(serde_json::from_str)?;
//! assert_eq!(number, 123);
//! # Ok(()) }
//! ```

use crate::{EntityId, wire::EntityMetadata};
use anyhow::{Context as _, Result, ensure};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Checkpoint {
    schedule_configuration: Option<Configuration>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Configuration {
    schedule_id: String,
    orchestration_input: Option<String>,
}

/// A nonempty serialized payload paired with the verified schedule key.
pub struct ScheduleInput {
    key: String,
    raw: String,
}

impl ScheduleInput {
    /// Return the original case-sensitive entity key.
    #[must_use]
    pub fn schedule_id(&self) -> &str {
        &self.key
    }

    /// Borrow the serialized orchestration input without decoding it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Apply the schedule's converter once. The result may borrow the input.
    ///
    /// # Errors
    /// Returns the converter's original error without a JSON fallback.
    pub fn decode_with<'a, T, E>(
        &'a self,
        decode: impl FnOnce(&'a str) -> Result<T, E>,
    ) -> Result<T, E> {
        decode(&self.raw)
    }
}

impl EntityMetadata {
    /// Extract raw input from a Go schedule entity fetched with state included.
    /// Returns `None` for absent state, configuration or input.
    ///
    /// # Errors
    /// Rejects foreign entity types, empty or mismatched keys, malformed
    /// checkpoints and non-string orchestration inputs.
    pub fn schedule_input(&self) -> Result<Option<ScheduleInput>> {
        let id: EntityId = self
            .instance_id
            .parse()
            .context("invalid schedule entity ID")?;
        ensure!(
            id.name() == "schedule" && !id.key().is_empty(),
            "expected a schedule entity"
        );
        let Some(raw) = self.serialized_state.as_deref().filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let checkpoint: Checkpoint =
            serde_json::from_str(raw).context("invalid schedule checkpoint")?;
        let Some(config) = checkpoint.schedule_configuration else {
            return Ok(None);
        };
        ensure!(config.schedule_id == id.key(), "schedule key mismatch");
        Ok(config
            .orchestration_input
            .filter(|s| !s.is_empty())
            .map(|raw| ScheduleInput {
                key: config.schedule_id,
                raw,
            }))
    }
}
