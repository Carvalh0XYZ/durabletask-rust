// Filter projection from durabletask-python/durabletask/worker.py.
use crate::wire::{ActivityFilter, EntityFilter, OrchestrationFilter, WorkItemFilters};
use anyhow::{Result, ensure};

/// Version policy used when projecting a registry into scheduler filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionMatch {
    /// Leave version selection unrestricted.
    Any,
    /// The worker checks the upper bound after delivery.
    CurrentOrOlder,
    /// Request only the supplied version, if present.
    Strict,
}

impl OrchestrationFilter {
    /// Select an orchestration by name. An empty version list matches all versions.
    pub fn new(name: &str, versions: &[&str]) -> Self {
        Self {
            name: name.into(),
            versions: versions.iter().map(|s| (*s).into()).collect(),
        }
    }
}

impl ActivityFilter {
    /// Select an activity by name. An empty version list matches all versions.
    pub fn new(name: &str, versions: &[&str]) -> Self {
        Self {
            name: name.into(),
            versions: versions.iter().map(|s| (*s).into()).collect(),
        }
    }
}

impl EntityFilter {
    /// Use the Python worker's lowercase registration name.
    ///
    /// # Errors
    /// Returns an error for an empty name or an embedded entity separator.
    pub fn new(name: &str) -> Result<Self> {
        ensure!(
            !name.is_empty() && !name.contains('@'),
            "invalid entity name"
        );
        Ok(Self {
            name: name.to_lowercase(),
        })
    }
}

impl WorkItemFilters {
    /// Project registry names to Python-compatible work-item filters.
    ///
    /// Empty kinds are unrestricted on the wire. The SDK's strict workflow
    /// worker separately denies every unregistered kind before subscribing.
    ///
    /// # Errors
    /// Returns an error if an entity name is invalid.
    pub fn from_registry(
        orchestrations: &[&str],
        activities: &[&str],
        entities: &[&str],
        version: Option<(VersionMatch, Option<&str>)>,
    ) -> Result<Self> {
        let strict = match version {
            Some((VersionMatch::Strict, value)) => value.filter(|s| !s.is_empty()),
            Some((VersionMatch::Any | VersionMatch::CurrentOrOlder, _)) | None => None,
        };
        let versions = strict.as_slice();
        Ok(Self {
            orchestrations: orchestrations
                .iter()
                .map(|name| OrchestrationFilter::new(name, versions))
                .collect(),
            activities: activities
                .iter()
                .map(|name| ActivityFilter::new(name, versions))
                .collect(),
            entities: entities
                .iter()
                .map(|name| EntityFilter::new(name))
                .collect::<Result<_>>()?,
        })
    }
}
