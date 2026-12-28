//! Live external event subscriptions for Python replay.

use super::{Context, Settles};
use crate::{rollover::RolloverProtocol, wire::EventRaisedEvent};
use anyhow::{Result, bail, ensure};
use serde_json::Value;
use std::{
    collections::VecDeque,
    fmt,
    sync::{Arc, OnceLock},
    time::Duration,
};

/// A cancelled external wait has no payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WaitCancelled;

impl fmt::Display for WaitCancelled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("external event wait cancelled")
    }
}

impl std::error::Error for WaitCancelled {}

#[derive(Debug)]
enum Outcome {
    Cancelled,
    Delivered(Option<String>),
}

/// A single delivery registered by [Context::register_event].
///
/// Clones observe the same delivery. Dropping a handle leaves its registration live.
#[derive(Clone, Debug)]
#[must_use]
pub struct EventWait {
    turn: Arc<()>,
    outcome: Arc<OnceLock<Outcome>>,
}

impl EventWait {
    /// Cancel a pending delivery. Returns false if it already finished.
    pub fn cancel(&self) -> bool {
        self.outcome.set(Outcome::Cancelled).is_ok()
    }

    /// Return whether delivery or cancellation has occurred.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.outcome.get().is_some()
    }

    /// Return whether cancellation prevented delivery.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        matches!(self.outcome.get(), Some(Outcome::Cancelled))
    }

    /// Read the delivered JSON value without advancing replay.
    ///
    /// # Errors
    /// Returns [WaitCancelled] on cancellation, or an error for pending or malformed data.
    pub fn result(&self) -> Result<Value> {
        match self.outcome.get() {
            Some(Outcome::Delivered(raw)) => {
                Ok(serde_json::from_str(super::json_payload(raw.as_deref()))?)
            }
            Some(Outcome::Cancelled) => Err(WaitCancelled.into()),
            None => bail!("external event wait still pending"),
        }
    }
}

impl Settles for EventWait {
    fn is_settled(&self) -> bool {
        self.is_complete()
    }
}

#[derive(Default)]
pub(super) struct Subscriptions {
    turn: Option<Arc<()>>,
    pending: VecDeque<(String, EventWait)>,
}

impl Subscriptions {
    pub(super) fn close(&mut self) {
        self.pending.clear();
    }

    // A concurrent cancellation must not lose the message or change its FIFO position.
    pub(super) fn deliver(&mut self, raised: &mut EventRaisedEvent) -> bool {
        while let Some(at) = self
            .pending
            .iter()
            .position(|(name, _)| RolloverProtocol::Python.event_matches(name, &raised.name))
        {
            let Some((_, wait)) = self.pending.remove(at) else {
                break;
            };
            match wait.outcome.set(Outcome::Delivered(raised.input.take())) {
                Ok(()) => return true,
                Err(Outcome::Delivered(input)) => raised.input = input,
                Err(Outcome::Cancelled) => unreachable!("set returns the supplied delivery"),
            }
        }
        false
    }
}

impl Context<'_> {
    /// Register a FIFO wait without suspending the current Python workflow.
    ///
    /// # Examples
    /// ```
    /// # fn workflow(ctx: &mut durabletask::Context<'_>) -> anyhow::Result<serde_json::Value> {
    /// let approval = ctx.register_event("approval")?;
    /// ctx.timer(std::time::Duration::from_secs(1))?;
    /// ctx.await_event(&approval)
    /// # }
    /// ```
    ///
    /// # Errors
    /// Rejects empty names, other protocols, suspension and terminal decisions.
    pub fn register_event(&mut self, name: &str) -> Result<EventWait> {
        ensure!(
            self.protocol == RolloverProtocol::Python
                && !self.waiting
                && !self.rollover_is_terminal()
                && !name.is_empty(),
            "cannot register external event"
        );
        let buffered = self
            .buffered
            .iter()
            .position(|e| self.protocol.event_matches(&e.raised.name, name))
            .and_then(|at| self.buffered.remove(at));
        let wait = EventWait {
            turn: Arc::clone(self.subscriptions.turn.get_or_insert_with(|| Arc::new(()))),
            outcome: Arc::new(match buffered {
                Some(event) => OnceLock::from(Outcome::Delivered(event.raised.input)),
                None => OnceLock::new(),
            }),
        };
        if !wait.is_complete() {
            self.subscriptions
                .pending
                .push_back((name.to_owned(), wait.clone()));
        }
        Ok(wait)
    }

    fn validate_wait(&self, wait: &EventWait) -> Result<()> {
        ensure!(
            !self.waiting
                && !self.rollover_is_terminal()
                && self
                    .subscriptions
                    .turn
                    .as_ref()
                    .is_some_and(|turn| Arc::ptr_eq(turn, &wait.turn)),
            "inactive external event wait"
        );
        Ok(())
    }

    /// Advance history until this registered wait completes.
    ///
    /// # Errors
    /// Propagate suspension, cancellation, stale handles, invalid JSON and history errors with `?`.
    pub fn await_event(&mut self, wait: &EventWait) -> Result<Value> {
        self.validate_wait(wait)?;
        if !wait.is_complete()
            && let Some((id, event)) = self.next_event_until(&[], Some(wait))?
        {
            let message = "unexpected history while awaiting external event".into();
            return self.changed(id, &event, message);
        }
        if !wait.is_complete() {
            self.waiting = true;
            bail!("waiting for external event")
        }
        wait.result()
    }

    /// Race a registered wait against a durable timeout. A timeout leaves the wait live.
    ///
    /// # Errors
    /// Propagate suspension, cancellation, stale handles, timer, JSON and history errors with `?`.
    pub fn race_event(&mut self, wait: &EventWait, timeout: Duration) -> Result<Option<Value>> {
        self.validate_wait(wait)?;
        if wait.is_complete() {
            return wait.result().map(Some);
        }
        Ok(self
            .race_events(&[], timeout, Some(wait), None)?
            .map(|(_, value)| value))
    }
}
