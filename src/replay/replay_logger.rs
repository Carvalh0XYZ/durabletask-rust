//! Logging callbacks observe the replay flag at emission time.
use super::Context;
use std::sync::{Arc, atomic::Ordering};

/// Python logging severities in increasing order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ReplayLogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

/// A replay filter around a log sink and its live level predicate.
#[must_use]
pub struct ReplaySafeLogger<R, F, S> {
    replaying: R,
    enabled: F,
    sink: S,
}

impl<R: Fn() -> bool, F: Fn(ReplayLogLevel) -> bool, S: Fn(ReplayLogLevel, &str)>
    ReplaySafeLogger<R, F, S>
{
    /// Wrap a replay predicate, a level filter and a message sink.
    pub fn new(replaying: R, enabled: F, sink: S) -> Self {
        Self {
            replaying,
            enabled,
            sink,
        }
    }

    /// Check both replay state and the current sink filter.
    #[must_use]
    pub fn is_enabled_for(&self, level: ReplayLogLevel) -> bool {
        !(self.replaying)() && (self.enabled)(level)
    }

    /// Forward a live, enabled record.
    pub fn log(&self, level: ReplayLogLevel, message: &str) {
        if self.is_enabled_for(level) {
            (self.sink)(level, message);
        }
    }

    pub(crate) fn log_with(&self, level: ReplayLogLevel, message: impl FnOnce() -> String) {
        if self.is_enabled_for(level) {
            (self.sink)(level, &message());
        }
    }

    /// Forward a debug message during live delivery.
    pub fn debug(&self, message: &str) {
        self.log(ReplayLogLevel::Debug, message);
    }
    /// Forward an info message during live delivery.
    pub fn info(&self, message: &str) {
        self.log(ReplayLogLevel::Info, message);
    }
    /// Forward a warning message during live delivery.
    pub fn warning(&self, message: &str) {
        self.log(ReplayLogLevel::Warning, message);
    }
    /// Forward an error message during live delivery.
    pub fn error(&self, message: &str) {
        self.log(ReplayLogLevel::Error, message);
    }
    /// Forward a critical message during live delivery.
    pub fn critical(&self, message: &str) {
        self.log(ReplayLogLevel::Critical, message);
    }
}

impl Context<'_> {
    /// Keep a logger across durable calls without borrowing the workflow context.
    pub fn replay_safe_logger<F, S>(
        &self,
        enabled: F,
        sink: S,
    ) -> ReplaySafeLogger<impl Fn() -> bool + use<F, S>, F, S>
    where
        F: Fn(ReplayLogLevel) -> bool,
        S: Fn(ReplayLogLevel, &str),
    {
        let flag = Arc::clone(&self.replaying);
        ReplaySafeLogger::new(move || flag.load(Ordering::Relaxed), enabled, sink)
    }
}
