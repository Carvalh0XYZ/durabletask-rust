// Microsoft durabletask-go/api/orchestration.go and internal/tagcodec.
use crate::wire::CreateInstanceRequest;
use anyhow::{Result, ensure};
use std::collections::HashMap;

type Tags = HashMap<String, String>;
const CONTEXT: &str = "__durabletask.context.";
const FIELD: &str = "__durabletask.context.field.";
const MARKER: &str = "__durabletask.context.encoding";
const USER: &str = "__durabletask.tags.";

pub(crate) fn reserved(key: &str) -> bool {
    key.starts_with(CONTEXT) || key.starts_with(USER)
}

impl CreateInstanceRequest {
    /// Merge public tags without changing the context namespace.
    ///
    /// # Errors
    /// Rejects empty and reserved tag names before applying any updates.
    pub fn add_tags(&mut self, tags: &Tags) -> Result<()> {
        self.merge_tags(tags, "")
    }

    /// Add caller fields under the Go SDK's context namespace.
    ///
    /// # Errors
    /// Rejects reserved field names before applying any updates.
    pub fn add_context_fields(&mut self, fields: &Tags) -> Result<()> {
        self.merge_tags(fields, FIELD)
    }

    fn merge_tags(&mut self, values: &Tags, prefix: &str) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        ensure!(
            values
                .keys()
                .all(|k| !(reserved(k) || (prefix.is_empty() && k.is_empty()))),
            "invalid or reserved metadata key"
        );
        self.tags.insert(MARKER.into(), "1".into());
        self.tags.extend(
            values
                .iter()
                .map(|(k, v)| (format!("{prefix}{k}"), v.clone())),
        );
        Ok(())
    }
}

/// Decode earlier unmarked context fields and current namespaced fields.
pub fn context_fields(tags: &Tags) -> Tags {
    let legacy = tags.get(MARKER).is_none_or(|v| v != "1");
    let mut fields = Tags::new();
    if legacy {
        fields.extend(
            tags.iter()
                .filter(|(k, _)| !reserved(k))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
    }
    for (k, v) in tags {
        if let Some(name) = k.strip_prefix(FIELD) {
            fields.insert(name.into(), v.clone());
        }
    }
    fields
}

/// Strip context metadata and decode legacy namespaced user tags.
pub fn user_tags(tags: &Tags) -> Tags {
    let mut result = Tags::new();
    for (key, value) in tags {
        if let Some(name) = key.strip_prefix(USER) {
            result
                .entry(name.to_owned())
                .or_insert_with(|| value.clone());
        } else if !key.starts_with(CONTEXT) {
            result.insert(key.clone(), value.clone());
        }
    }
    result
}
